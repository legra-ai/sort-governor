//! Seeks, ranges and the work that they take.

use std::ops::{
    Bound,
    RangeBounds,
};
use std::sync::atomic::Ordering;

use super::faulty::Faulty;
use super::{
    MEMORY,
    Row,
    external,
    random,
    rows,
};
use crate::SortPlan;
use crate::columns::{
    ColumnCursor,
    ColumnRun,
    ColumnSession,
    ColumnStorage,
};

async fn read<S: ColumnStorage>(cursor: &mut ColumnCursor<Row, 3, S>) -> Vec<Row> {
    let mut all = Vec::new();
    while let Some(rows) = cursor.next().await.unwrap() {
        all.extend_from_slice(rows);
    }
    all
}
fn row(state: &mut u64) -> Row {
    [random(state, 8), random(state, 92), random(state, 5002)]
}
fn range(state: &mut u64) -> (Bound<Row>, Bound<Row>) {
    let bound = |state: &mut u64| match random(state, 5) {
        0 => Bound::Unbounded,
        1 | 2 => Bound::Included(row(state)),
        _ => Bound::Excluded(row(state)),
    };
    let start = bound(state);
    // Some ranges are short, and some are empty.
    let end = match (random(state, 3), start) {
        (0, Bound::Included([a, b, c]) | Bound::Excluded([a, b, c])) => {
            Bound::Included([a, b, c + random(state, 400)])
        }
        _ => bound(state),
    };
    (start, end)
}

async fn runs(distinct: bool) -> (Vec<Row>, Vec<ColumnRun<Row, 3>>, tempfile::TempDir) {
    let scratch = tempfile::tempdir().unwrap();
    let mut input = rows(60_000, 9);
    // More equal rows than a block has.
    input.extend(std::iter::repeat_n([3, 3, 3], 9000));
    let mut expected = input.clone();
    expected.sort_unstable();
    if distinct {
        expected.dedup();
    }
    let mut runs = Vec::new();
    for plan in [SortPlan::InMemory, external(1 << 20, 4)] {
        let mut session = ColumnSession::with_temp_dir(plan, scratch.path(), MEMORY);
        if distinct {
            session = session.distinct();
        }
        session.extend(&input).await.unwrap();
        runs.push(session.finish().await.unwrap());
    }
    (expected, runs, scratch)
}

#[tokio::test]
async fn a_range_has_the_same_rows_as_the_sorted_input() {
    for distinct in [false, true] {
        let (all, runs, _scratch) = runs(distinct).await;
        for run in runs {
            let mut state = 77;
            let mut reused = run.cursor();
            for _ in 0..400 {
                let range = range(&mut state);
                let expected: Vec<_> = all.iter().filter(|r| range.contains(*r)).copied().collect();
                assert!(read(&mut run.range(range)).await == expected, "{range:?}");
                reused.restart(range);
                if random(&mut state, 3) == 0 {
                    // Leave a range before its end.
                    let first = reused.fill().await.unwrap().map(|rows| rows[0]);
                    assert_eq!(first.as_ref(), expected.first());
                } else {
                    assert!(read(&mut reused).await == expected, "{range:?}");
                }
                let estimate = run.estimate(range);
                assert!(estimate >= expected.len() as u64);
                assert!(estimate <= expected.len() as u64 + 2 * 4096);
                let parts = run.split(range, 9000);
                let mut together = Vec::new();
                for part in parts {
                    together.extend(read(&mut run.range(part)).await);
                }
                assert!(together == expected, "{range:?}");
            }
        }
    }
}

#[tokio::test]
async fn seeks_move_forward_within_a_range() {
    let (all, runs, _scratch) = runs(true).await;
    for run in runs {
        let mut state = 5;
        for _ in 0..300 {
            let range = range(&mut state);
            let inside: Vec<_> = all.iter().filter(|r| range.contains(*r)).copied().collect();
            let mut cursor = run.range(range);
            let mut wanted: Vec<_> = (0..random(&mut state, 12))
                .map(|_| row(&mut state))
                .collect();
            wanted.sort_unstable();
            let mut passed = 0;
            for wanted in wanted {
                passed = passed.max(inside.partition_point(|row| *row < wanted));
                let found = cursor.seek(&wanted).await.unwrap().map(|rows| rows[0]);
                assert_eq!(found.as_ref(), inside.get(passed), "{range:?} {wanted:?}");
                if found.is_some() && random(&mut state, 2) == 0 {
                    cursor.consume(1);
                    passed += 1;
                }
            }
            assert!(read(&mut cursor).await == inside[passed..]);
        }
    }
}

#[tokio::test]
async fn a_probe_reads_one_block_and_a_scan_reads_each_once() {
    let storage = Faulty::with_room(usize::MAX);
    let mut session = ColumnSession::<Row, 3, Faulty>::with_storage(external(1 << 24, 16), storage);
    let input = rows(200_000, 4);
    session.extend(&input).await.unwrap();
    let run = session.finish().await.unwrap();
    let storage = std::sync::Arc::clone(&run.0.storage);
    let blocks = run.0.blocks.len();
    let largest = run.0.blocks.iter().map(|b| b.bytes).max().unwrap() as usize;
    let count = || {
        let reads = storage.reads.swap(0, Ordering::SeqCst);
        (reads, storage.read_bytes.swap(0, Ordering::SeqCst))
    };
    count();
    for wanted in &input[..100] {
        let found = run.range(wanted..=wanted).next().await.unwrap().unwrap()[0];
        assert_eq!(found, *wanted);
        let (reads, bytes) = count();
        // Two blocks if the row could also end the one before.
        assert!(
            reads <= 2 && bytes <= 2 * largest,
            "{reads} reads of {bytes}"
        );
    }
    assert_eq!(read(&mut run.cursor()).await.len(), input.len());
    let (reads, bytes) = count();
    assert_eq!(bytes as u64, run.encoded_bytes());
    assert!(reads < blocks, "{reads} reads of {blocks} blocks");
}

#[tokio::test]
async fn an_empty_run_has_no_rows_anywhere() {
    let scratch = tempfile::tempdir().unwrap();
    let plan = external(1 << 20, 4);
    let session = ColumnSession::<Row, 3>::with_temp_dir(plan, scratch.path(), MEMORY);
    let run = session.finish().await.unwrap();
    assert!(run.is_empty() && run.rows() == 0 && run.estimate(..) == 0);
    assert!(read(&mut run.cursor()).await.is_empty());
    let mut cursor = run.cursor();
    assert!(cursor.seek(&[0; 3]).await.unwrap().is_none());
    cursor.restart([1, 1, 1]..);
    assert!(cursor.seek(&[2; 3]).await.unwrap().is_none());
}
