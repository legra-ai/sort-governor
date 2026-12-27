//! Many sorts that are open at once share memory and file descriptors.

use std::sync::Arc;

use futures_util::StreamExt;
use sort_governor::{
    SortOutput,
    SortPlan,
    SortSession,
    SortSpec,
    SorterConfig,
    SorterHandle,
    StaticPressure,
    WorkStats,
};

/// Sorts that are open at the same time.
const SORTS: usize = 10;
/// The least that a merge reads at once, if the file has that much left.
const LEAST_READ_BYTES: u64 = 16 << 10;

/// Pseudo-random numbers.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 8) % limit
    }
}

/// [`SORTS`] sorts of equal size under one governor.
#[derive(Clone, Copy)]
struct OpenSorts {
    memory_bytes: u64,
    descriptors: u32,
    rows: u64,
    row_bytes: usize,
}

impl OpenSorts {
    fn sorter(&self, root: &tempfile::TempDir) -> SorterHandle {
        SorterHandle::spawn(
            SorterConfig::default(),
            self.descriptors,
            Arc::new(StaticPressure::new(self.memory_bytes, 0)),
            root.path().to_owned(),
        )
    }

    /// Fill all sorts row by row and start every final merge before the first
    /// one is read to its end.
    async fn outputs(&self, sorter: &SorterHandle) -> Vec<SortOutput<String>> {
        let mut sessions = Vec::new();
        for _ in 0..SORTS {
            let lease = sorter.submit(SortSpec::new(0, 0)).await.expect("lease");
            sessions.push(lease.into_session::<u64, String>(false));
        }
        for row in 0..self.rows {
            let key = row * 7919 % self.rows;
            let mut value = format!("{key:08}");
            value.push_str(&"x".repeat(self.row_bytes - 128));
            for session in &mut sessions {
                let pushed = session.push_with_size(key, value.clone(), self.row_bytes);
                pushed.await.expect("push");
            }
        }
        let mut outputs = Vec::new();
        for mut session in sessions {
            outputs.push(session.finish().await.expect("finish"));
        }
        outputs
    }

    async fn drain(self, mut output: SortOutput<String>) -> WorkStats {
        for key in 0..self.rows {
            let value = output.next().await.expect("a row").expect("a row");
            assert_eq!(value[..8].parse::<u64>().expect("key"), key);
        }
        assert!(output.next().await.is_none());
        output.close().await.expect("close");
        output.work_stats()
    }

    /// Sort, and check that the memory was enough and no read was tiny.
    async fn run(&self) -> Vec<WorkStats> {
        let root = tempfile::tempdir().expect("temp root");
        let sorter = self.sorter(&root);
        let mut all = Vec::new();
        for output in self.outputs(&sorter).await {
            let stats = self.drain(output).await;
            // The last read of a file, and the one of its length, are short.
            let files = stats.runs_spilled + stats.merge_groups + stats.carry_merges;
            assert!(
                stats.reads <= stats.bytes_read / LEAST_READ_BYTES + 2 * files,
                "{stats:?}"
            );
            // Half of the memory holds the longest row and a read for each.
            let source = self.row_bytes as u64 + LEAST_READ_BYTES;
            let most = (self.memory_bytes / 2 / source).max(2);
            assert!(stats.max_open_merge_readers <= most, "{stats:?}");
            all.push(stats);
        }
        let peak = sorter.stats().await.expect("stats").memory_bytes_peak;
        assert!(peak <= self.memory_bytes, "{peak} of {}", self.memory_bytes);
        all
    }
}

/// The files that all sorts spilled.
fn files(all: &[WorkStats]) -> u64 {
    all.iter().map(|stats| stats.runs_spilled).sum()
}

#[tokio::test]
async fn long_rows_in_many_files_stay_within_the_memory() {
    for (memory_mib, row_bytes, rows) in [(16, 64 << 10, 320), (32, 256 << 10, 128)] {
        let sorts = OpenSorts {
            memory_bytes: memory_mib << 20,
            descriptors: 8,
            rows,
            row_bytes,
        };
        let all = sorts.run().await;
        assert!(files(&all) > 150, "{all:?}");
    }
}

#[tokio::test]
async fn wide_merges_of_short_rows_do_not_read_in_tiny_parts() {
    let sorts = OpenSorts {
        memory_bytes: 32 << 20,
        descriptors: 8,
        rows: 24 << 10,
        row_bytes: 1 << 10,
    };
    let all = sorts.run().await;
    assert!(files(&all) > 150, "{all:?}");
    assert!(all.iter().all(|stats| stats.merge_groups == 0), "{all:?}");
}

/// Rows with equal keys keep the order in which they were pushed, however
/// many files a merge reads, and `dedup` keeps the first.
#[tokio::test]
async fn equal_rows_keep_their_order_at_random_widths() {
    let mut random = Random(0x9e37_79b9_7f4a_7c15);
    for case in 0..150 {
        let root = tempfile::tempdir().expect("temp root");
        let plan = SortPlan::External {
            run_buffer_bytes: usize::try_from(1 + random.below(16)).expect("small") << 10,
            max_fan_in: u32::try_from(2 + random.below(63)).expect("small"),
        };
        let dedup = random.below(2) == 0;
        let mut session = SortSession::<u64, (u64, u64)>::with_temp_dir(plan, root.path(), dedup)
            .with_memory_limit_bytes((1 + random.below(8)) << 20);
        let keys = 1 + random.below(200);
        let mut expected = Vec::new();
        for place in 0..random.below(1500) {
            let key = random.below(keys);
            let bytes = usize::try_from(100 + random.below(900)).expect("small");
            session
                .push_with_size(key, (key, place), bytes)
                .await
                .expect("push");
            expected.push((key, place));
        }
        // A stable sort, as the merge has to be.
        expected.sort_by_key(|(key, _)| *key);
        if dedup {
            expected.dedup_by_key(|(key, _)| *key);
        }
        let mut output = session.finish().await.expect("finish");
        let mut found = Vec::new();
        while let Some(row) = output.next().await {
            found.push(row.expect("a row"));
        }
        assert_eq!(found, expected, "case {case}: {plan:?}, dedup {dedup}");
        output.close().await.expect("close");
    }
}

/// Runs in a process that may have few files open.
#[cfg(unix)]
mod few_files {
    use sort_governor::SortSpec;

    use super::{
        OpenSorts,
        SORTS,
    };

    /// The files that the process may have open, with the few that the
    /// runtime and the test itself need.
    const LIMIT: &str = "32";
    /// Rows of each sort of fixed-width rows.
    const ROWS: u64 = 400_000;
    const INSIDE: &str = "SORT_GOVERNOR_FEW_FILES";

    /// Start the test again in a process with the limit. Returns whether this
    /// is that process.
    fn is_limited(test: &str) -> bool {
        if std::env::var_os(INSIDE).is_some() {
            return true;
        }
        let script = format!("ulimit -n {LIMIT} && exec \"$0\" --exact {test} --nocapture");
        let status = std::process::Command::new("sh")
            .args(["-c", &script])
            .arg(std::env::current_exe().expect("this program"))
            .env(INSIDE, "1")
            .status()
            .expect("sh starts");
        assert!(status.success(), "{test} with {LIMIT} files: {status}");
        false
    }

    /// Ten final merges of 24 files and more, all read at the same time.
    #[test]
    fn ten_final_merges_at_once() {
        if !is_limited("few_files::ten_final_merges_at_once") {
            return;
        }
        let sorts = OpenSorts {
            memory_bytes: 32 << 20,
            descriptors: 6,
            rows: 24 << 10,
            row_bytes: 1 << 10,
        };
        runtime().block_on(async {
            let root = tempfile::tempdir().expect("temp root");
            let outputs = sorts.outputs(&sorts.sorter(&root)).await;
            let readers: Vec<_> = outputs
                .into_iter()
                .map(|output| tokio::spawn(sorts.drain(output)))
                .collect();
            let mut files = 0;
            for reader in readers {
                files += reader.await.expect("reader").max_open_merge_readers;
            }
            assert!(files >= 200, "only {files} files were merged at once");
        });
    }

    /// The same for the runs of fixed-width rows, on several tasks each.
    #[test]
    fn ten_column_sorts_at_once() {
        if !is_limited("few_files::ten_column_sorts_at_once") {
            return;
        }
        runtime().block_on(async {
            let sorts = OpenSorts {
                memory_bytes: 128 << 20,
                descriptors: 6,
                rows: 0,
                row_bytes: 0,
            };
            let root = tempfile::tempdir().expect("temp root");
            let sorter = sorts.sorter(&root);
            let mut tasks = Vec::new();
            for _ in 0..SORTS {
                let lease = sorter.submit(SortSpec::new(0, 0)).await.expect("lease");
                let mut session = lease.into_column_session::<[u64; 2], 2>().with_workers(3);
                tasks.push(tokio::spawn(async move {
                    for start in (0..ROWS).step_by(1000) {
                        let rows: Vec<_> = (start..start + 1000)
                            .map(|row| [row * 7919 % ROWS, row])
                            .collect();
                        session.extend(&rows).await.expect("extend");
                    }
                    let run = session.finish().await.expect("finish");
                    let (mut cursor, mut count) = (run.cursor(), 0);
                    while let Some(rows) = cursor.next().await.expect("rows") {
                        for row in rows {
                            assert_eq!(row[0], count);
                            count += 1;
                        }
                    }
                    assert_eq!(count, ROWS);
                }));
            }
            for task in tasks {
                task.await.expect("sort");
            }
        });
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("runtime")
    }
}
