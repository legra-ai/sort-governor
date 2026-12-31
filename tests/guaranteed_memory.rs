//! A sort with guaranteed memory finishes however little the others leave.

use std::sync::Arc;
use std::sync::atomic::{
    AtomicU64,
    Ordering,
};

use futures_util::StreamExt;
use sort_governor::{
    MemoryPressure,
    SortSpec,
    SorterConfig,
    SorterError,
    SorterHandle,
};

const TARGET_BYTES: u64 = 64 << 20;
const GUARANTEED_BYTES: u64 = 2 << 20;
/// Rows of about 100 bytes: many times the guaranteed memory together.
const ROWS: u64 = 120_000;
/// Rows between two changes of what the rest of the process holds.
const TURN: u64 = 7_000;

/// What the rest of the process holds, as the test wants it.
struct Others(AtomicU64);

impl MemoryPressure for Others {
    fn effective_target_bytes(&self) -> u64 {
        TARGET_BYTES
    }
    fn resident_bytes(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }
}

impl Others {
    fn take_everything(&self) {
        self.0.store(TARGET_BYTES, Ordering::Release);
    }
    fn take_nothing(&self) {
        self.0.store(0, Ordering::Release);
    }
    /// Take everything in every second turn.
    fn at_row(&self, row: u64) {
        if row % TURN == 0 {
            if (row / TURN) % 2 == 0 {
                self.take_nothing();
            } else {
                self.take_everything();
            }
        }
    }
}

struct Fixture {
    others: Arc<Others>,
    sorter: SorterHandle,
    scratch: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let others = Arc::new(Others(AtomicU64::new(0)));
        let scratch = tempfile::tempdir().expect("scratch directory");
        let sorter = SorterHandle::spawn(
            SorterConfig::default(),
            8,
            Arc::clone(&others) as Arc<dyn MemoryPressure>,
            scratch.path().to_path_buf(),
        );
        Self {
            others,
            sorter,
            scratch,
        }
    }

    /// Sort [`ROWS`] rows, each key twice, while `others` change what they
    /// hold at every row. The two rows of a key have to keep their order.
    async fn sort(&self, spec: SortSpec, others: impl Fn(&Others, u64)) -> Result<(), SorterError> {
        let mut session = self
            .sorter
            .submit(spec)
            .await?
            .into_session::<u64, (u64, [u64; 6])>(false);
        for row in 0..ROWS {
            others(&self.others, row);
            let key = row.wrapping_mul(7_919) % (ROWS / 2);
            session.push(key, (row, [key; 6])).await?;
        }
        let mut output = session.finish().await?;
        let mut before = None;
        for read in 0..ROWS {
            others(&self.others, read);
            let (row, filler) = output.next().await.expect("every row comes back")?;
            assert_eq!(filler[0], read / 2);
            assert!(before.is_none_or(|before| before < (filler[0], row)));
            before = Some((filler[0], row));
        }
        assert!(output.next().await.is_none());
        Ok(())
    }
}

fn guaranteed() -> SortSpec {
    SortSpec::new(0, 0).with_guaranteed_memory(GUARANTEED_BYTES)
}

#[tokio::test]
async fn a_guaranteed_sort_finishes_when_the_others_take_everything() {
    let fixture = Fixture::new();
    fixture
        .sort(guaranteed(), |others, row| {
            if row == 0 {
                others.take_everything();
            }
        })
        .await
        .expect("the guaranteed part is enough");
}

#[tokio::test]
async fn a_guaranteed_sort_finishes_while_the_free_memory_comes_and_goes() {
    let fixture = Fixture::new();
    fixture
        .sort(guaranteed(), Others::at_row)
        .await
        .expect("what it borrowed is no condition for the rest");
    assert_eq!(
        fixture.sorter.stats().await.unwrap().memory_bytes_used,
        0,
        "both parts are given back"
    );
}

#[tokio::test]
async fn a_sort_without_a_guarantee_is_refused_when_nothing_is_left() {
    let fixture = Fixture::new();
    let refused = fixture.sort(SortSpec::new(0, 0), Others::at_row).await;
    assert!(
        matches!(refused, Err(SorterError::MemoryBudget { .. })),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_guarantee_that_cannot_be_given_is_refused_before_any_work() {
    let fixture = Fixture::new();
    fixture.others.take_everything();
    let refused = fixture.sorter.submit(guaranteed()).await;
    assert!(matches!(
        refused,
        Err(SorterError::MemoryBudget {
            requested: GUARANTEED_BYTES,
            available: 0,
        })
    ));
    assert_eq!(
        std::fs::read_dir(fixture.scratch.path()).unwrap().count(),
        0
    );
    fixture.others.take_nothing();
    fixture
        .sorter
        .submit(guaranteed())
        .await
        .expect("later there is room");
}

/// Every sort holds its part, so no two of them can count on the same memory.
#[tokio::test]
async fn guarantees_together_never_exceed_the_pool() {
    let fixture = Fixture::new();
    let mut leases = Vec::new();
    while let Ok(lease) = fixture.sorter.submit(guaranteed()).await {
        leases.push(lease);
        assert!(leases.len() <= 32, "64 MiB hold 32 parts of 2 MiB");
    }
    assert_eq!(leases.len(), 32);
    leases.pop();
    assert!(fixture.sorter.submit(guaranteed()).await.is_ok());
}

#[tokio::test]
async fn a_largest_run_buffer_limits_the_plan() {
    let fixture = Fixture::new();
    let lease = fixture
        .sorter
        .submit(guaranteed().with_largest_run_buffer(3 << 20))
        .await
        .unwrap();
    let sort_governor::SortPlan::External {
        run_buffer_bytes, ..
    } = lease.plan()
    else {
        panic!("a sort of unknown size is external");
    };
    assert_eq!(run_buffer_bytes, 3 << 20);
}

/// The guarantee is for rows of a few KiB too, and for sorts that keep one row
/// of several equal ones.
#[tokio::test]
async fn long_rows_and_equal_rows_need_no_more_than_the_guaranteed_part() {
    const LONG_ROWS: u32 = 6_000;
    for bytes in [1_024_usize, 4_096, 8_192] {
        for dedup in [false, true] {
            let fixture = Fixture::new();
            let lease = fixture.sorter.submit(guaranteed()).await.unwrap();
            fixture.others.take_everything();
            let mut session = lease.into_session::<u32, String>(dedup);
            for row in 0..LONG_ROWS {
                let key = row.wrapping_mul(7_919) % (LONG_ROWS / 2);
                let value = "x".repeat(bytes);
                session
                    .push_with_size(key, value, bytes + 64)
                    .await
                    .unwrap_or_else(|error| panic!("{bytes} bytes, dedup {dedup}: {error}"));
            }
            let mut output = session.finish().await.unwrap();
            let mut rows = 0;
            while let Some(value) = output.next().await {
                assert_eq!(value.unwrap().len(), bytes);
                rows += 1;
            }
            assert_eq!(rows, if dedup { LONG_ROWS / 2 } else { LONG_ROWS });
        }
    }
}
