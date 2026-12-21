//! What happens when the storage fails, or the caller goes away.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::faulty::{
    Faulty,
    FaultyError,
};
use super::{
    Row,
    external,
    rows,
};
use crate::SorterError;
use crate::columns::{
    ColumnRun,
    ColumnSession,
};

fn open(storage: &Arc<Faulty>, workers: usize) -> ColumnSession<Row, 3, Faulty> {
    ColumnSession::with_storage(external(64 * 1024, 4), Arc::clone(storage)).with_workers(workers)
}
async fn sorted(storage: &Arc<Faulty>) -> ColumnRun<Row, 3, Faulty> {
    let mut session = open(storage, 1);
    session.extend(&rows(50_000, 3)).await.unwrap();
    session.finish().await.unwrap()
}
/// Wait until nothing of a sort is left.
async fn is_released(storage: &Arc<Faulty>) {
    for _ in 0..500 {
        let left = Arc::strong_count(storage)
            + storage.kept.load(Ordering::SeqCst)
            + storage.charged.load(Ordering::SeqCst);
        if left == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("something of the sort is left: {storage:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_storage_ends_the_sort_with_its_own_error() {
    for workers in [1, 4] {
        for room in [0, 1, 7, 30] {
            let storage = Faulty::with_room(room);
            let mut session = open(&storage, workers);
            let input = rows(100_000, 5);
            let mut failed = None;
            for part in input.chunks(5000) {
                if let Err(error) = session.extend(part).await {
                    failed = Some(error);
                    break;
                }
            }
            if failed.is_some() {
                let again = session.extend(&input[..1]).await;
                assert!(matches!(
                    again,
                    Err(FaultyError::Sorter(SorterError::SessionFailed))
                ));
                drop(session);
            } else {
                failed = session.finish().await.err();
            }
            assert!(matches!(failed, Some(FaultyError::Full(n)) if n >= room));
            is_released(&storage).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreadable_and_short_segments_are_errors_wherever_they_are_read() {
    let storage = Faulty::with_room(usize::MAX);
    let run = sorted(&storage).await;
    let mut started = run.cursor();
    started.fill().await.unwrap();
    for (flag, malformed) in [(&storage.unreadable, false), (&storage.short, true)] {
        flag.store(true, Ordering::SeqCst);
        let is_expected = |error: FaultyError| match error {
            FaultyError::Unreadable => !malformed,
            FaultyError::Sorter(SorterError::Decode(_)) => malformed,
            _ => false,
        };
        assert!(is_expected(run.cursor().next().await.unwrap_err()));
        assert!(is_expected(
            run.cursor().seek(&[3, 0, 0]).await.unwrap_err()
        ));
        let mut merged = open(&storage, 4);
        merged.push_run(run.clone());
        merged.push_run(run.clone());
        assert!(is_expected(merged.finish().await.unwrap_err()));
        let mut without = open(&storage, 1).without(run.clone());
        without.extend(&rows(10, 3)).await.unwrap();
        assert!(is_expected(without.finish().await.unwrap_err()));
        flag.store(false, Ordering::SeqCst);
    }
    // A cursor that failed goes on where it was.
    let mut count = 0;
    storage.unreadable.store(true, Ordering::SeqCst);
    loop {
        match started.next().await {
            Ok(Some(rows)) => count += rows.len() as u64,
            Ok(None) => break,
            Err(_) => storage.unreadable.store(false, Ordering::SeqCst),
        }
    }
    assert_eq!(count, run.rows());
    drop((run, started));
    is_released(&storage).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_sort_stops_its_tasks_and_frees_everything() {
    for workers in [1, 4] {
        let storage = Faulty::with_room(usize::MAX);
        let run = sorted(&storage).await;
        storage.stuck.store(true, Ordering::SeqCst);
        let mut session = open(&storage, workers).without(run.clone());
        let input = rows(200_000, 8);
        let waiting = tokio::time::timeout(Duration::from_millis(30), session.extend(&input));
        assert!(waiting.await.is_err(), "the sort waits for the storage");
        let again = session.extend(&input).await;
        assert!(matches!(
            again,
            Err(FaultyError::Sorter(SorterError::SessionFailed))
        ));
        drop(session);

        let mut merged = open(&storage, workers);
        merged.push_run(run.clone());
        merged.push_run(run.clone());
        let waiting = tokio::time::timeout(Duration::from_millis(30), merged.finish());
        assert!(waiting.await.is_err(), "the merge waits for the storage");

        let mut cursor = run.cursor();
        let waiting = tokio::time::timeout(Duration::from_millis(5), cursor.next());
        assert!(waiting.await.is_err());
        // The storage never answers these tasks, so only an abort ends them.
        drop((run, cursor));
        is_released(&storage).await;
    }
}

#[tokio::test]
async fn a_cancelled_read_loses_no_rows() {
    let storage = Faulty::with_room(usize::MAX);
    let run = sorted(&storage).await;
    let mut cursor = run.cursor();
    let mut all = Vec::new();
    let mut cancelled = 0;
    loop {
        // Polls once: a read that has to wait is dropped, and asked for again.
        tokio::select! {
            biased;
            rows = cursor.next() => match rows.unwrap() {
                Some(rows) => all.extend_from_slice(rows),
                None => break,
            },
            () = async { for _ in 0..cancelled % 5 { tokio::task::yield_now().await } } => {
                cancelled += 1;
            }
        }
    }
    assert!(cancelled > 0);
    let mut expected = rows(50_000, 3);
    expected.sort_unstable();
    assert!(all == expected);
}
