//! Spilled files are merged into larger ones only when there are more of them
//! than the final merge may open, and a wide merge stays within the budget.

use std::sync::Arc;

use futures_util::StreamExt;
use sort_governor::{
    SortPlan,
    SortSession,
    SortSpec,
    SorterConfig,
    SorterError,
    SorterHandle,
    StaticPressure,
    WorkStats,
};

/// Bytes a frame has beyond its payload: header, key and `MessagePack` framing.
const FRAME_OVERHEAD_BYTES: usize = 64;

/// Equal-sized rows sorted through an exact number of spilled files.
struct SpilledSort {
    files: usize,
    rows_per_file: usize,
    payload_bytes: usize,
    max_fan_in: u32,
    memory_bytes: u64,
}

impl SpilledSort {
    /// `files` files of 32 rows of 1 KiB, under a roomy budget.
    fn of_files(files: usize, max_fan_in: u32) -> Self {
        Self {
            files,
            rows_per_file: 32,
            payload_bytes: 1024,
            max_fan_in,
            memory_bytes: 64 << 20,
        }
    }

    fn retained_bytes(&self) -> usize {
        self.payload_bytes + 128
    }

    fn rows(&self) -> usize {
        self.files * self.rows_per_file
    }

    /// Sort with four rows to each key, and check that keys ascend and equal
    /// keys keep the order in which they were pushed.
    async fn run(&self) -> Result<WorkStats, SorterError> {
        let root = tempfile::tempdir().expect("temp root");
        let plan = SortPlan::External {
            run_buffer_bytes: self.rows_per_file * self.retained_bytes(),
            max_fan_in: self.max_fan_in,
        };
        let mut session = SortSession::<u64, String>::with_temp_dir(plan, root.path(), false)
            .with_memory_limit_bytes(self.memory_bytes);
        let keys = (self.rows() / 4).max(1);
        for row in 0..self.rows() {
            let key = (row * 7919) % keys;
            let mut payload = format!("{key:08}-{row:08}");
            payload.push_str(&"x".repeat(self.payload_bytes - payload.len()));
            session
                .push_with_size(key as u64, payload, self.retained_bytes())
                .await?;
        }
        let mut output = session.finish().await?;
        let mut previous = String::new();
        let mut count = 0;
        while let Some(value) = output.next().await {
            let place = value?[..17].to_owned();
            assert!(previous < place, "{place} came after {previous}");
            previous = place;
            count += 1;
        }
        assert_eq!(count, self.rows());
        output.close().await?;
        let stats = output.work_stats();
        assert_eq!(stats.runs_spilled, self.files as u64, "{stats:?}");
        assert!(
            stats.max_open_merge_readers <= u64::from(self.max_fan_in),
            "{stats:?}"
        );
        Ok(stats)
    }

    /// Whole files' worth of bytes written, rounded up.
    fn files_written(&self, stats: &WorkStats) -> u64 {
        let frame = (self.payload_bytes + FRAME_OVERHEAD_BYTES) as u64;
        stats
            .bytes_written
            .div_ceil(frame * self.rows_per_file as u64)
    }
}

#[tokio::test]
async fn files_that_the_final_merge_can_open_are_written_once() {
    for (files, max_fan_in) in [
        (1, 32),
        (8, 32),
        (16, 32),
        (17, 32),
        (32, 32),
        (16, 16),
        (64, 64),
    ] {
        let sort = SpilledSort::of_files(files, max_fan_in);
        let stats = sort.run().await.expect("sort");
        assert_eq!(stats.carry_merges, 0, "{files} files: {stats:?}");
        assert_eq!(stats.merge_groups, 0, "{files} files: {stats:?}");
        assert!(
            sort.files_written(&stats) <= files as u64,
            "{files} files: {stats:?}"
        );
    }
}

#[tokio::test]
async fn one_file_too_many_merges_only_two() {
    for (files, max_fan_in) in [(33, 32), (17, 16), (9, 8)] {
        let sort = SpilledSort::of_files(files, max_fan_in);
        let stats = sort.run().await.expect("sort");
        assert_eq!(stats.carry_merges, 0, "{files} files: {stats:?}");
        assert_eq!(stats.merge_groups, 1, "{files} files: {stats:?}");
        assert!(
            sort.files_written(&stats) <= files as u64 + 2,
            "{files} files: {stats:?}"
        );
    }
}

#[tokio::test]
async fn many_files_keep_their_order_at_every_fan_in() {
    for max_fan_in in [2, 3, 7, 16, 32, 64] {
        for files in [63, 64, 65, 66, 200] {
            let sort = SpilledSort {
                rows_per_file: 4,
                ..SpilledSort::of_files(files, max_fan_in)
            };
            sort.run()
                .await
                .unwrap_or_else(|error| panic!("{files} files, {max_fan_in} open: {error}"));
        }
    }
}

/// A read buffer is a share of what is free when it is allocated. Without a
/// limit for each file, the first files of a wide merge take what the heads
/// of the last ones need.
#[tokio::test]
async fn read_buffers_of_a_wide_merge_leave_room_for_every_head() {
    for payload_bytes in [512, 2048, 6 * 1024, 8 * 1024, 12 * 1024, 32 * 1024] {
        for memory_bytes in [1 << 20, 2 << 20, 8 << 20] {
            let mut sort = SpilledSort {
                files: 64,
                rows_per_file: 2,
                payload_bytes,
                max_fan_in: 64,
                memory_bytes,
            };
            // A run buffer is at most an eighth of the budget.
            if sort.rows_per_file * sort.retained_bytes()
                > usize::try_from(memory_bytes / 8).unwrap()
            {
                sort.rows_per_file = 1;
            }
            sort.run().await.unwrap_or_else(|error| {
                panic!("rows of {payload_bytes} in {memory_bytes} bytes: {error}")
            });
        }
    }
}

/// A merge holds no file open between two reads. So it can read all files of a
/// sort, even if one file may be open at a time and other sorts are waiting.
#[tokio::test]
async fn few_descriptors_and_waiting_sorts_cause_no_extra_merge() {
    const FILES: u64 = 40;
    for descriptors in [1, 6, 32] {
        let root = tempfile::tempdir().expect("temp root");
        let sorter = SorterHandle::spawn(
            SorterConfig::default(),
            descriptors,
            Arc::new(StaticPressure::new(8 << 20, 0)),
            root.path().to_owned(),
        );
        let mut waiting = Vec::new();
        for _ in 0..7 {
            let lease = sorter.submit(SortSpec::new(0, 0)).await.expect("lease");
            waiting.push(lease.into_session::<u64, u64>(false));
        }
        let lease = sorter.submit(SortSpec::new(0, 0)).await.expect("lease");
        let mut session = lease.into_session::<u64, u64>(false);
        // A file has the smallest run buffer, 1 MiB.
        let rows = FILES * 16;
        for row in 0..rows {
            let key = (row * 7919) % rows;
            let bytes = 64 << 10;
            session.push_with_size(key, key, bytes).await.expect("push");
        }
        let mut output = session.finish().await.expect("finish");
        for key in 0..rows {
            assert_eq!(output.next().await.expect("a row").expect("a row"), key);
        }
        assert!(output.next().await.is_none());
        let stats = output.work_stats();
        assert_eq!(stats.runs_spilled, FILES, "{stats:?}");
        assert_eq!(stats.merge_groups, 0, "{descriptors} files: {stats:?}");
        drop(waiting);
    }
}
