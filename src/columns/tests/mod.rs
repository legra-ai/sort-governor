mod changed;
mod cursors;
mod failures;
mod faulty;

use std::collections::BTreeSet;

use super::*;
use crate::{
    SortPlan,
    SortSpec,
    SorterConfig,
    SorterError,
    SorterHandle,
    StaticPressure,
};

type Row = [u64; 3];
const MEMORY: u64 = 64 << 20;

fn random(state: &mut u64, limit: u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state % limit
}
fn rows(count: usize, mut state: u64) -> Vec<Row> {
    let mut next = |limit| random(&mut state, limit);
    (0..count)
        .map(|_| [next(7), next(90), next(5000)])
        .collect()
}
fn external(bytes: usize, fan_in: u32) -> SortPlan {
    SortPlan::External {
        run_buffer_bytes: bytes,
        max_fan_in: fan_in,
    }
}
async fn read(run: &ColumnRun<Row, 3>) -> Vec<Row> {
    let mut all = Vec::new();
    let mut cursor = run.cursor();
    while let Some(rows) = cursor.next().await.unwrap() {
        all.extend_from_slice(rows);
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_plan_and_worker_count_gives_the_same_run() {
    let scratch = tempfile::tempdir().unwrap();
    let input = rows(300_000, 5);
    let mut sorted = input.clone();
    sorted.sort_unstable();
    let distinct: Vec<_> = sorted
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    for plan in [
        SortPlan::InMemory,
        external(256 * 1024, 3),
        external(4 << 20, 16),
    ] {
        for workers in [1, 4] {
            let open = || {
                ColumnSession::<Row, 3>::with_temp_dir(plan, scratch.path(), MEMORY)
                    .with_workers(workers)
            };
            for (mut session, expected) in [(open(), &sorted), (open().distinct(), &distinct)] {
                for part in input.chunks(7001) {
                    session.extend(part).await.unwrap();
                }
                let run = session.finish().await.unwrap();
                assert_eq!(run.rows(), expected.len() as u64);
                assert_eq!(run.is_in_memory(), plan.is_in_memory());
                assert!(read(&run).await == *expected, "{plan:?} {workers}");
                assert!(read(&run).await == *expected, "a run is read again");
            }
        }
    }
}

#[tokio::test]
async fn runs_are_merged_and_subtracted_without_sorting_again() {
    let scratch = tempfile::tempdir().unwrap();
    for plan in [SortPlan::InMemory, external(1 << 20, 4)] {
        let open = || ColumnSession::with_temp_dir(plan, scratch.path(), MEMORY).distinct();
        let mut runs = Vec::new();
        for seed in 1..5 {
            let mut session = open();
            session.extend(&rows(40_000, seed)).await.unwrap();
            runs.push(session.finish().await.unwrap());
        }
        let known: BTreeSet<_> = read(&runs[0]).await.into_iter().collect();
        let mut expected = BTreeSet::new();
        let mut session = open().without(runs[0].clone());
        for run in &runs[1..] {
            expected.extend(
                read(run)
                    .await
                    .into_iter()
                    .filter(|row| !known.contains(row)),
            );
            session.push_run(run.clone());
        }
        let run = session.finish().await.unwrap();
        assert!(read(&run).await.into_iter().eq(expected));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forks_find_the_rows_of_one_sort_together() {
    let scratch = tempfile::tempdir().unwrap();
    let open = || ColumnSession::with_temp_dir(external(1 << 20, 4), scratch.path(), MEMORY);
    let mut known = open();
    known.extend(&rows(30_000, 1)).await.unwrap();
    let known = known.finish().await.unwrap();
    let mut session = open().distinct().without(known.clone());
    let mut tasks = Vec::new();
    for seed in 1..6 {
        let mut fork = session.fork();
        tasks.push(tokio::spawn(async move {
            fork.extend(&rows(40_000, seed)).await?;
            fork.flush().await?;
            Ok::<_, SorterError>(fork)
        }));
    }
    for task in tasks {
        session.join(task.await.unwrap().unwrap()).await.unwrap();
    }
    let known: BTreeSet<_> = read(&known).await.into_iter().collect();
    let all: BTreeSet<_> = (1..6).flat_map(|seed| rows(40_000, seed)).collect();
    let run = session.finish().await.unwrap();
    assert!(
        read(&run)
            .await
            .into_iter()
            .eq(all.difference(&known).copied())
    );
}

#[tokio::test]
async fn a_run_with_equal_rows_becomes_distinct_when_it_is_pushed_alone() {
    let scratch = tempfile::tempdir().unwrap();
    let open = || ColumnSession::with_temp_dir(SortPlan::InMemory, scratch.path(), MEMORY);
    let mut session = open();
    session.extend(&vec![[1, 1, 1]; 5000]).await.unwrap();
    let run = session.finish().await.unwrap();
    assert_eq!(run.rows(), 5000);
    let mut session = open().distinct();
    session.push_run(run);
    assert_eq!(read(&session.finish().await.unwrap()).await, [[1, 1, 1]]);
}

#[tokio::test]
async fn rows_over_the_memory_budget_are_an_error() {
    let scratch = tempfile::tempdir().unwrap();
    let mut session = ColumnSession::with_temp_dir(SortPlan::InMemory, scratch.path(), 100_000);
    let result = session.extend(&rows(100_000, 3)).await;
    assert!(matches!(result, Err(SorterError::MemoryBudget { .. })));
}

#[tokio::test]
async fn a_lease_and_the_scratch_directory_live_as_long_as_the_run() {
    let scratch = tempfile::tempdir().unwrap();
    let pressure = std::sync::Arc::new(StaticPressure::new(1 << 30, 0));
    let config = SorterConfig::from_fd_limit(256);
    let sorter = SorterHandle::spawn(config, 64, pressure, scratch.path().to_owned());
    let lease = sorter
        .submit(SortSpec::new(1 << 30, 1 << 36))
        .await
        .unwrap();
    assert!(lease.plan().is_external());
    let directory = lease.scratch_dir().to_owned();
    let mut session = lease.into_column_session::<Row, 3>();
    session.extend(&rows(50_000, 2)).await.unwrap();
    let run = session.finish().await.unwrap();
    assert!(directory.exists());
    assert_eq!(read(&run).await.len(), 50_000);
    drop(run);
    for _ in 0..200 {
        if !directory.exists() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the scratch directory was not removed");
}
