//! Sorts whose readers have stopped keep their read buffers in the shared
//! pool. A merge of many files must not hold more of it than one of a few.

use std::sync::Arc;

use futures_util::StreamExt;
use sort_governor::{
    SortSpec,
    SorterConfig,
    SorterError,
    SorterHandle,
    StaticPressure,
};

/// More than enough for the 256 MiB that all sorts of a process share.
const FREE_BYTES: u64 = 4 << 30;
/// The run buffer that [`spec`] leads to.
const RUN_BUFFER_BYTES: u64 = 2 << 20;
/// What each row counts for.
const ROW_BYTES: usize = 1024;
/// Files of each sort, all open in its final merge.
const FILES: u64 = 60;
/// Sorts that wait for their readers at the same time.
const PAUSED_SORTS: usize = 6;
/// What the read buffers and heads of one merge may hold.
const MERGE_BYTES: u64 = 17 << 20;

/// An estimate for which a fan-in of 64 asks for the smallest buffers.
fn spec() -> SortSpec {
    SortSpec::new(1, RUN_BUFFER_BYTES * 64 * 64)
}

#[tokio::test]
async fn paused_merges_of_many_files_leave_the_pool_to_other_sorts() -> Result<(), SorterError> {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let sorter = SorterHandle::spawn(
        SorterConfig::from_fd_limit(4096),
        4000,
        Arc::new(StaticPressure::new(FREE_BYTES, 0)),
        scratch.path().to_path_buf(),
    );
    // bounded: `PAUSED_SORTS` outputs.
    let mut paused = Vec::new();
    for sort in 1..=PAUSED_SORTS {
        let mut session = sorter.submit(spec()).await?.into_session(false);
        for row in 0..FILES * RUN_BUFFER_BYTES / ROW_BYTES as u64 {
            let key = row.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            session
                .push_with_size(key, "v".repeat(ROW_BYTES - 128), ROW_BYTES)
                .await?;
        }
        let mut output = session.finish().await?;
        output.next().await.expect("a first row")?;
        paused.push(output);
        let used = sorter.stats().await?.memory_bytes_used;
        assert!(
            used <= sort as u64 * MERGE_BYTES,
            "{sort} paused sorts hold {used} bytes"
        );
    }
    for output in &mut paused {
        output.close().await?;
    }
    Ok(())
}
