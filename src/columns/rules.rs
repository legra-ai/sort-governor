//! Sorting one buffer of rows by the rules of its session.

use std::sync::Arc;

use crate::columns::builder::RunBuilder;
use crate::columns::difference::ColumnDifference;
use crate::columns::row::ColumnRow;
use crate::columns::run::ColumnRun;
use crate::columns::storage::ColumnStorage;

/// How the rows of a sort are treated, wherever they are sorted.
pub(super) struct Rules<R, const N: usize, S: ColumnStorage> {
    pub(super) storage: Arc<S>,
    pub(super) distinct: bool,
    // bounded: the runs that the caller names.
    pub(super) excluded: Arc<[ColumnRun<R, N, S>]>,
}
impl<R, const N: usize, S: ColumnStorage> Clone for Rules<R, N, S> {
    fn clone(&self) -> Self {
        Self {
            storage: Arc::clone(&self.storage),
            distinct: self.distinct,
            excluded: Arc::clone(&self.excluded),
        }
    }
}
impl<R: ColumnRow<N>, const N: usize, S: ColumnStorage> Rules<R, N, S> {
    /// Known rows that are read to remove them from `rows` sorted ones early.
    const fn few(rows: usize) -> u64 {
        4 * rows as u64 + 64 * 1024
    }

    /// Sort rows, and remove those that a run or an equal row makes useless.
    /// Reading the excluded runs for every buffer costs more than it saves if
    /// they are much larger; the last merge then removes their rows. Returns
    /// whether that is still to be done.
    pub(super) async fn sort(&self, rows: &mut Vec<R>) -> Result<bool, S::Error> {
        rows.sort_unstable();
        if self.distinct {
            rows.dedup();
        }
        let (Some(first), Some(last)) = (rows.first().copied(), rows.last().copied()) else {
            return Ok(false);
        };
        let known = self.excluded.iter().map(|run| run.estimate(first..=last));
        if known.sum::<u64>() > Self::few(rows.len()) {
            return Ok(true);
        }
        let mut excluded = ColumnDifference::new(&self.excluded, first..=last);
        excluded.retain_others(rows).await?;
        Ok(false)
    }

    pub(super) async fn write(&self, rows: &[R]) -> Result<ColumnRun<R, N, S>, S::Error> {
        let mut builder = RunBuilder::new(&self.storage);
        builder.extend(rows).await?;
        Ok(ColumnRun(Arc::new(builder.finish().await?)))
    }

    /// Sort rows into a run of their own.
    pub(super) async fn run(self, mut rows: Buffer<R, S>) -> Result<Sorted<R, N, S>, S::Error> {
        let has_excluded = self.sort(&mut rows.rows).await?;
        let run = self.write(&rows.rows).await?;
        Ok(Sorted {
            run,
            has_excluded,
            has_equal: !self.distinct,
        })
    }
}

/// Rows that are not sorted yet, and the memory that they take.
pub(super) struct Buffer<R, S: ColumnStorage> {
    pub(super) rows: Vec<R>,
    pub(super) charge: Option<S::Charge>,
}
impl<R, S: ColumnStorage> Buffer<R, S> {
    pub(super) const EMPTY: Self = Self {
        rows: Vec::new(),
        charge: None,
    };

    /// Make room for some more rows, up to `limit` in all.
    pub(super) fn grow(
        &mut self,
        rows: usize,
        limit: usize,
        storage: &Arc<S>,
    ) -> Result<(), S::Error> {
        let wanted = self.rows.len() + rows;
        if wanted <= self.rows.capacity() {
            return Ok(());
        }
        let capacity = wanted.max(2 * self.rows.capacity()).min(limit);
        // Both allocations exist while the rows move.
        let charge = storage.charge(capacity * size_of::<R>())?;
        self.rows.reserve_exact(capacity - self.rows.len());
        self.charge = Some(charge);
        Ok(())
    }
}

/// A run of the sort, and what the last merge has to do with it.
pub(super) struct Sorted<R, const N: usize, S: ColumnStorage> {
    pub(super) run: ColumnRun<R, N, S>,
    pub(super) has_excluded: bool,
    pub(super) has_equal: bool,
}
