//! One very long row must not slow down the merge of the short rows.
//!
//! A merge reserves a head for the longest row of the sort in each of its
//! sources. When that used up the share a source may read ahead, each short
//! row cost two reads of its file, one for the length and one for the row,
//! and every read opens the file. These tests count the operations on files,
//! so they do not depend on the speed of the machine.

use futures_util::StreamExt;
use sort_governor::{
    SortPlan,
    SortSession,
    WorkStats,
};

/// Payload of a short row, like the key of a short statement.
const SHORT_BYTES: usize = 40;
/// Short rows that one operation on a file must serve on average.
const ROWS_PER_OP: usize = 50;
/// Operations of a sort beyond its chunks: directory, setup and cleanup.
const FIXED_OPS: usize = 16;
/// Operations of one file beyond its chunks: create, finish and open.
const OPS_PER_FILE: usize = 8;

/// Short rows in reverse order with long rows spread evenly among them.
struct MixedSort {
    short_rows: usize,
    long_rows: usize,
    long_bytes: usize,
    run_buffer_bytes: usize,
    max_fan_in: u32,
    memory_bytes: u64,
}

impl MixedSort {
    /// Whether the row at `key` is long.
    fn is_long(&self, key: usize) -> bool {
        self.long_rows > 0 && {
            let every = self.rows() / self.long_rows;
            key % every == every / 2 && key / every < self.long_rows
        }
    }

    fn rows(&self) -> usize {
        self.short_rows + self.long_rows
    }

    fn payload_bytes(&self, key: usize) -> usize {
        if self.is_long(key) {
            self.long_bytes
        } else {
            SHORT_BYTES
        }
    }

    /// Sort, check order and content, and return the recorded work.
    async fn run(&self) -> WorkStats {
        let root = tempfile::tempdir().expect("temp root");
        let plan = SortPlan::External {
            run_buffer_bytes: self.run_buffer_bytes,
            max_fan_in: self.max_fan_in,
        };
        let mut session = SortSession::<u64, String>::with_temp_dir(plan, root.path(), false)
            .with_memory_limit_bytes(self.memory_bytes);
        for key in (0..self.rows()).rev() {
            let bytes = self.payload_bytes(key);
            let mut payload = format!("{key:08}");
            payload.push_str(&"x".repeat(bytes - payload.len()));
            session
                .push_with_size(key as u64, payload, bytes + 32)
                .await
                .expect("push");
        }
        let mut output = session.finish().await.expect("finish");
        let mut count = 0;
        while let Some(value) = output.next().await {
            let value = value.expect("row");
            assert_eq!(value[..8].parse::<usize>().expect("key"), count);
            assert_eq!(value.len(), self.payload_bytes(count));
            count += 1;
        }
        assert_eq!(count, self.rows());
        output.close().await.expect("close");
        let stats = output.work_stats();
        println!("{stats:?}");
        stats
    }

    /// Operations allowed for `stats`: a share of the short rows for each
    /// time the merges wrote them, a few for each long row, and a few for
    /// each file.
    fn most_ops(&self, stats: &WorkStats) -> usize {
        let count = |number: u64| usize::try_from(number).expect("count");
        let files = count(stats.runs_spilled + stats.merge_groups + stats.carry_merges);
        let input = self.short_rows * SHORT_BYTES + self.long_rows * self.long_bytes;
        let levels = count(stats.bytes_written).div_ceil(input) + 1;
        levels * (self.short_rows / ROWS_PER_OP + 4 * self.long_rows)
            + files * OPS_PER_FILE
            + FIXED_OPS
    }

    async fn assert_ops_follow_bytes(&self) {
        let stats = self.run().await;
        assert!(stats.runs_spilled > 1, "{stats:?} must merge");
        let most = self.most_ops(&stats);
        assert!(stats.perform_ops <= most as u64, "{stats:?}, bound {most}");
    }
}

#[tokio::test]
async fn one_long_row_does_not_make_short_rows_cost_a_read_each() {
    MixedSort {
        short_rows: 40_000,
        long_rows: 1,
        long_bytes: 8 << 20,
        run_buffer_bytes: 8 << 20,
        max_fan_in: 2,
        memory_bytes: 256 << 20,
    }
    .assert_ops_follow_bytes()
    .await;
}

#[tokio::test]
async fn long_rows_in_every_file_do_not_make_short_rows_cost_a_read_each() {
    MixedSort {
        short_rows: 40_000,
        long_rows: 12,
        long_bytes: 8 << 20,
        run_buffer_bytes: 8 << 20,
        max_fan_in: 64,
        memory_bytes: 256 << 20,
    }
    .assert_ops_follow_bytes()
    .await;
}

/// The share of one file is smaller when a merge opens many, so there a much
/// shorter row is enough to use it up.
#[tokio::test]
async fn a_merge_of_many_files_reads_ahead_beside_a_long_row() {
    MixedSort {
        short_rows: 60_000,
        long_rows: 1,
        long_bytes: 512 << 10,
        run_buffer_bytes: 80 << 10,
        max_fan_in: 64,
        memory_bytes: 256 << 20,
    }
    .assert_ops_follow_bytes()
    .await;
}

/// More files than a merge may open, and carries while rows arrive.
#[tokio::test]
async fn folded_files_read_ahead_beside_long_rows() {
    MixedSort {
        short_rows: 60_000,
        long_rows: 8,
        long_bytes: 2 << 20,
        run_buffer_bytes: 32 << 10,
        max_fan_in: 64,
        memory_bytes: 64 << 20,
    }
    .assert_ops_follow_bytes()
    .await;
}
