//! A sort that waits takes no memory from the others for its next run.

use std::sync::Arc;

use futures_util::StreamExt;
use sort_governor::{
    SortSession,
    SortSpec,
    SorterConfig,
    SorterError,
    SorterHandle,
    StaticPressure,
};

/// Bytes of each long row.
const LONG_ROW_BYTES: usize = 64 << 10;

/// Sorts of short rows that spill a run while there is room and then wait,
/// and sorts of long rows that take the rest of the budget after that.
#[derive(Clone, Copy, Debug)]
struct SharedBudget {
    memory_bytes: u64,
    waiting: usize,
    busy: usize,
    long_rows: u64,
}

impl SharedBudget {
    async fn run(self) -> Result<(), SorterError> {
        let root = tempfile::tempdir().expect("temp root");
        let sorter = SorterHandle::spawn(
            SorterConfig::default(),
            8,
            Arc::new(StaticPressure::new(self.memory_bytes, 0)),
            root.path().to_owned(),
        );
        let mut waiting = Vec::new();
        for _ in 0..self.waiting {
            let lease = sorter.submit(SortSpec::new(0, 0)).await?;
            waiting.push(Self::spilled_once(lease.into_session(false)).await?);
        }
        let mut busy = Vec::new();
        for _ in 0..self.busy {
            let lease = sorter.submit(SortSpec::new(0, 0)).await?;
            busy.push(lease.into_session::<u64, String>(false));
        }
        for row in 0..self.long_rows {
            let key = row * 7919 % self.long_rows;
            for session in &mut busy {
                let mut value = format!("{key:08}");
                value.push_str(&"x".repeat(LONG_ROW_BYTES - 128));
                session.push_with_size(key, value, LONG_ROW_BYTES).await?;
            }
        }
        let mut outputs = Vec::new();
        for mut session in busy {
            outputs.push(session.finish().await?);
        }
        for mut output in outputs {
            for key in 0..self.long_rows {
                let value = output.next().await.expect("a row")?;
                assert_eq!(value[..8].parse::<u64>().expect("key"), key);
            }
            assert!(output.work_stats().runs_spilled > 1);
            output.close().await?;
        }
        for (mut session, rows) in waiting {
            let mut output = session.finish().await?;
            for key in 0..rows {
                assert_eq!(output.next().await.expect("a row")?, key);
            }
            output.close().await?;
        }
        Ok(())
    }

    /// Push rows until the first run is on disk, and one more.
    async fn spilled_once(
        mut session: SortSession<u64, u64>,
    ) -> Result<(SortSession<u64, u64>, u64), SorterError> {
        let mut rows = 0;
        while !session.scratch_dir().exists() {
            session.push(rows, rows).await?;
            rows += 1;
        }
        session.push(rows, rows).await?;
        Ok((session, rows + 1))
    }
}

/// Each budget is the smallest whole number of MiB from 4 on that was enough
/// when a session gave up its buffer after every run. A version that kept the
/// buffer for the next run needed 7 MiB and 20 MiB.
#[tokio::test]
async fn waiting_sorts_leave_the_budget_to_the_others() {
    for (memory_mib, busy) in [(4, 6), (13, 12)] {
        let sorts = SharedBudget {
            memory_bytes: memory_mib << 20,
            waiting: 4,
            busy,
            long_rows: 160,
        };
        sorts
            .run()
            .await
            .unwrap_or_else(|error| panic!("{sorts:?}: {error}"));
    }
}
