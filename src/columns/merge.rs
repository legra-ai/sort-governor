//! Merging runs.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Bound;
use std::sync::Arc;

use crate::columns::block::BLOCK_ROWS;
use crate::columns::builder::RunBuilder;
use crate::columns::cursor::ColumnCursor;
use crate::columns::difference::ColumnDifference;
use crate::columns::row::ColumnRow;
use crate::columns::run::{
    Bounds,
    ColumnRun,
    Parts,
};
use crate::columns::storage::ColumnStorage;
use crate::columns::tasks::Tasks;

/// Rows that make another task worth its start.
const TASK_ROWS: u64 = 256 * 1024;

/// One merge of sorted runs.
pub(super) struct Merge<R, const N: usize, S: ColumnStorage> {
    pub(super) storage: Arc<S>,
    // bounded: at most the fan-in of the sort.
    pub(super) runs: Arc<[ColumnRun<R, N, S>]>,
    /// Runs whose rows are left out.
    pub(super) excluded: Arc<[ColumnRun<R, N, S>]>,
    /// Whether to keep one row of several equal ones.
    pub(super) distinct: bool,
}
impl<R, const N: usize, S: ColumnStorage> Clone for Merge<R, N, S> {
    fn clone(&self) -> Self {
        Self {
            storage: Arc::clone(&self.storage),
            runs: Arc::clone(&self.runs),
            excluded: Arc::clone(&self.excluded),
            distinct: self.distinct,
        }
    }
}
impl<R: ColumnRow<N>, const N: usize, S: ColumnStorage> Merge<R, N, S> {
    /// Bytes that one cursor of a merge takes: the rows, the encoded block and,
    /// for a run that is not in memory, a read and the one after it.
    pub(super) fn cursor_bytes(storage: &S) -> usize {
        ColumnCursor::<R, N, S>::BYTES + 4 * storage.read_bytes()
    }

    /// Merge on at most `workers` tasks. Each writes a part of the run.
    pub(super) async fn run(self, workers: usize) -> Result<ColumnRun<R, N, S>, S::Error> {
        let rows: u64 = self.runs.iter().map(ColumnRun::rows).sum();
        let cursors = self.runs.len() + self.excluded.len();
        let affordable = self.storage.cursors(Self::cursor_bytes(&self.storage));
        let workers = workers.min(affordable / cursors.max(1));
        let parts = usize::try_from(rows / TASK_ROWS + 1).unwrap_or(usize::MAX);
        let parts = parts.min(workers).max(1);
        if parts == 1 {
            let part = self.part((Bound::Unbounded, Bound::Unbounded)).await?;
            return Ok(ColumnRun(Arc::new(part)));
        }
        let mut tasks = Tasks::new();
        for part in self.split(parts) {
            tasks.start(self.clone().part(part));
        }
        let mut all = Parts::new(Arc::clone(&self.storage));
        while let Some(part) = tasks.next().await? {
            all.append(part?);
        }
        Ok(ColumnRun(Arc::new(all)))
    }

    /// Ranges with about equal numbers of blocks.
    fn split(&self, parts: usize) -> Vec<Bounds<R>> {
        // bounded: 64 rows for each run and part.
        let samples = self.runs.iter().flat_map(|run| run.sample(64 * parts));
        let mut sample: Vec<R> = samples.collect();
        sample.sort_unstable();
        let ends = (1..parts).filter_map(|part| sample.get(sample.len() * part / parts).copied());
        let mut ends: Vec<_> = ends.collect();
        ends.dedup();
        let starts = ends.iter().copied().map(Bound::Included);
        let starts = std::iter::once(Bound::Unbounded).chain(starts);
        let ends = ends.iter().copied().map(Bound::Excluded);
        starts
            .zip(ends.chain(std::iter::once(Bound::Unbounded)))
            .collect()
    }

    async fn part(self, range: Bounds<R>) -> Result<Parts<R, S>, S::Error> {
        let mut builder = RunBuilder::new(&self.storage);
        let mut excluded = ColumnDifference::new(&self.excluded, range);
        let mut cursors = Vec::with_capacity(self.runs.len());
        let mut heads = BinaryHeap::with_capacity(self.runs.len());
        for run in &*self.runs {
            let mut cursor = run.range(range);
            if let Some(rows) = cursor.fill().await? {
                heads.push(Reverse((rows[0], cursors.len())));
                cursors.push(cursor);
            }
        }
        let mut output: Vec<R> = Vec::with_capacity(2 * BLOCK_ROWS);
        while let Some(Reverse((_, index))) = heads.pop() {
            let cursor = &mut cursors[index];
            // All rows of this run up to the next head of another.
            let rest = cursor.rest();
            let count = heads.peek().map_or(rest.len(), |Reverse((next, _))| {
                let near = rest.iter().take(8).position(|row| row > next);
                near.unwrap_or_else(|| rest.partition_point(|row| row <= next))
            });
            output.extend_from_slice(&rest[..count]);
            cursor.consume(count);
            if let Some(rows) = cursor.fill().await? {
                heads.push(Reverse((rows[0], index)));
            }
            if output.len() >= BLOCK_ROWS {
                // The last row stays, to compare it with the ones to come.
                let last = output.pop();
                self.settle(&mut output, last, &mut excluded, &mut builder)
                    .await?;
                output.extend(last);
            }
        }
        self.settle(&mut output, None, &mut excluded, &mut builder)
            .await?;
        builder.finish().await
    }

    /// Hand the rows over, which `next` follows.
    async fn settle(
        &self,
        rows: &mut Vec<R>,
        next: Option<R>,
        excluded: &mut ColumnDifference<R, N, S>,
        builder: &mut RunBuilder<R, N, S>,
    ) -> Result<(), S::Error> {
        if self.distinct {
            rows.dedup();
            if next.is_some() && rows.last() == next.as_ref() {
                rows.pop();
            }
        }
        excluded.retain_others(rows).await?;
        builder.extend(rows).await?;
        rows.clear();
        Ok(())
    }
}
