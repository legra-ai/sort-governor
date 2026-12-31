//! Temporary files leave the room on the disk that the program asked for.

use std::sync::Arc;

use sort_governor::{
    ColumnSession,
    DiskReserve,
    ReplayWriter,
    SortPlan,
    SortSession,
    SortSpec,
    SorterConfig,
    SorterError,
    SorterHandle,
    StaticPressure,
};

/// More than any disk has free.
const EVERYTHING: DiskReserve = DiskReserve::new(u64::MAX, 0);
/// So little that a machine that runs this test has more.
const LITTLE: DiskReserve = DiskReserve::new(4096, 0);

fn sorter(reserve: DiskReserve, scratch: &tempfile::TempDir) -> SorterHandle {
    SorterHandle::spawn(
        SorterConfig::default().with_disk_reserve(reserve),
        4,
        Arc::new(StaticPressure::new(4 << 20, 0)),
        scratch.path().to_path_buf(),
    )
}

/// Push rows until the sort writes, and return its first error.
async fn sort(sorter: &SorterHandle) -> Result<(), SorterError> {
    let mut session = sorter
        .submit(SortSpec::new(0, 0))
        .await?
        .into_session::<u64, [u64; 16]>(false);
    for key in 0..60_000 {
        if let Err(error) = session.push(key, [key; 16]).await {
            session.abort().await.expect("the scratch can be removed");
            return Err(error);
        }
    }
    session.finish().await?.close().await
}

fn assert_refused(result: &Result<(), SorterError>) {
    assert!(
        matches!(
            result,
            Err(SorterError::DiskReserve {
                reserve: u64::MAX,
                ..
            })
        ),
        "{result:?}"
    );
}

fn assert_empty(scratch: &tempfile::TempDir) {
    let mut files = std::fs::read_dir(scratch.path()).expect("scratch directory");
    assert!(files.next().is_none(), "nothing stays behind");
}

#[tokio::test]
async fn a_sort_stops_before_it_uses_the_reserve() {
    let scratch = tempfile::tempdir().unwrap();
    assert_refused(&sort(&sorter(EVERYTHING, &scratch)).await);
    assert_empty(&scratch);
}

#[tokio::test]
async fn a_sort_writes_while_there_is_more_than_the_reserve() {
    let scratch = tempfile::tempdir().unwrap();
    sort(&sorter(LITTLE, &scratch)).await.unwrap();
    assert_empty(&scratch);
}

#[tokio::test]
async fn a_replay_stops_before_it_uses_the_reserve() {
    let scratch = tempfile::tempdir().unwrap();
    let mut writer = sorter(EVERYTHING, &scratch)
        .replay_writer::<u64>()
        .await
        .unwrap();
    assert_refused(&writer.append_with_size(1, 8).await);
    writer.abort().await.unwrap();
    assert_empty(&scratch);
}

#[tokio::test]
async fn a_column_sort_stops_before_it_uses_the_reserve() {
    let scratch = tempfile::tempdir().unwrap();
    let rows: Vec<[u64; 3]> = (0..100_000).map(|row| [row % 7, row, row]).collect();
    for (reserve, refused) in [(EVERYTHING, true), (LITTLE, false)] {
        let lease = sorter(reserve, &scratch)
            .submit(SortSpec::new(0, 0))
            .await
            .unwrap();
        let mut session = lease.into_column_session::<[u64; 3], 3>();
        let result = match session.extend(&rows).await {
            Ok(()) => session.finish().await.map(drop),
            Err(error) => Err(error),
        };
        if refused {
            assert_refused(&result);
        } else {
            result.unwrap();
        }
    }
}

#[tokio::test]
async fn a_caller_can_ask_before_the_sort() {
    let scratch = tempfile::tempdir().unwrap();
    let sorter = |reserve| {
        SorterHandle::spawn(
            SorterConfig::default().with_disk_reserve(reserve),
            4,
            Arc::new(StaticPressure::new(4 << 20, 0)),
            scratch.path().join("not").join("created"),
        )
    };
    sorter(LITTLE).check_disk_room(4096).await.unwrap();
    assert_refused(&sorter(EVERYTHING).check_disk_room(0).await);
    sorter(DiskReserve::NONE)
        .check_disk_room(u64::MAX)
        .await
        .unwrap();
    assert_empty(&scratch);
}

#[tokio::test]
async fn a_program_can_ask_before_it_writes_files_of_its_own() {
    let scratch = tempfile::tempdir().unwrap();
    LITTLE.check(scratch.path(), 4096).await.unwrap();
    DiskReserve::NONE
        .check(&scratch.path().join("missing"), u64::MAX)
        .await
        .unwrap();
    assert_refused(&EVERYTHING.check(scratch.path(), 1).await);
    let refused = LITTLE.check(scratch.path(), u64::MAX).await;
    assert!(matches!(
        refused,
        Err(SorterError::DiskReserve {
            requested: u64::MAX,
            reserve: 4096,
            ..
        })
    ));
}

/// Spills after a few rows, and merges two files at a time.
const SMALL: SortPlan = SortPlan::External {
    run_buffer_bytes: 4096,
    max_fan_in: 2,
};

/// Whether each kind of sort that has no governor was refused with `reserve`.
async fn without_a_governor(
    reserve: DiskReserve,
    scratch: &tempfile::TempDir,
) -> [Result<(), SorterError>; 3] {
    let mut session = SortSession::<u64, [u64; 16]>::with_temp_dir(SMALL, scratch.path(), false)
        .with_memory_limit_bytes(4 << 20)
        .with_disk_reserve(reserve);
    let mut rows = Ok(());
    for key in 0..1_000 {
        rows = session.push(key, [key; 16]).await;
        if rows.is_err() {
            break;
        }
    }
    if rows.is_ok() {
        rows = match session.finish().await {
            Ok(mut output) => output.close().await,
            Err(error) => Err(error),
        };
    }
    session.abort().await.unwrap();

    let mut writer =
        ReplayWriter::<u64>::with_temp_dir(scratch.path(), 1 << 20).with_disk_reserve(reserve);
    let replay = writer.append_with_size(1, 8).await;
    writer.abort().await.unwrap();

    let mut session = ColumnSession::<[u64; 3], 3>::with_temp_dir(SMALL, scratch.path(), 64 << 20)
        .with_disk_reserve(reserve);
    let table: Vec<[u64; 3]> = (0..100_000).map(|row| [row % 7, row, row]).collect();
    let columns = match session.extend(&table).await {
        Ok(()) => session.finish().await.map(drop),
        Err(error) => Err(error),
    };
    [rows, replay, columns]
}

#[tokio::test]
async fn sorts_without_a_governor_have_a_reserve_of_their_own() {
    let scratch = tempfile::tempdir().unwrap();
    for result in without_a_governor(EVERYTHING, &scratch).await {
        assert_refused(&result);
    }
    for reserve in [LITTLE, DiskReserve::NONE] {
        for result in without_a_governor(reserve, &scratch).await {
            result.unwrap();
        }
    }
}

#[tokio::test]
#[should_panic(expected = "keeps the disk reserve of its governor")]
async fn a_governed_sort_keeps_the_reserve_of_its_governor() {
    let scratch = tempfile::tempdir().unwrap();
    let lease = sorter(EVERYTHING, &scratch)
        .submit(SortSpec::new(0, 0))
        .await
        .unwrap();
    let _ = lease
        .into_session::<u64, u64>(false)
        .with_disk_reserve(DiskReserve::NONE);
}

#[tokio::test]
#[should_panic(expected = "before the first row or cursor")]
async fn a_replay_that_is_being_read_keeps_its_reserve() {
    let scratch = tempfile::tempdir().unwrap();
    let writer = ReplayWriter::<u64>::with_temp_dir(scratch.path(), 1 << 20);
    let _cursor = writer.prefix_cursor().unwrap();
    let _ = writer.with_disk_reserve(LITTLE);
}
