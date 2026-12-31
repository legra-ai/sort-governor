//! One sort of fixed-width rows.

use std::path::Path;
use std::sync::Arc;

use crate::columns::merge::Merge;
use crate::columns::row::ColumnRow;
use crate::columns::rules::{
    Buffer,
    Rules,
    Sorted,
};
use crate::columns::run::ColumnRun;
use crate::columns::scratch::{
    ColumnScratch,
    Hold,
};
use crate::columns::storage::ColumnStorage;
use crate::columns::tasks::Tasks;
use crate::disk::{
    Disk,
    DiskReserve,
};
use crate::engine::budget::MemoryBudget;
use crate::error::SorterError;
use crate::plan::SortPlan;

/// Fan-in when the plan did not expect the sort to need one.
const DEFAULT_FAN_IN: usize = 16;
/// Files that sessions without a governor open at once.
const LOCAL_FILES: usize = 64;

/// Sorts fixed-width rows into a compressed run that can be read many times.
///
/// Unlike [`crate::SortSession`], which streams any type of value once, the
/// result is a [`ColumnRun`]. Full buffers are sorted on tasks of the runtime
/// while more rows arrive, and so are parts of the last merge.
///
/// An [`SortPlan::InMemory`] sort keeps its encoded rows in memory, within the
/// memory budget. An external one writes them to its scratch directory. Another
/// [`ColumnStorage`] decides that itself.
///
/// The set of rows in the result depends only on the input, and not on the plan
/// or the number of workers.
pub struct ColumnSession<R: ColumnRow<N>, const N: usize, S: ColumnStorage = ColumnScratch> {
    rules: Rules<R, N, S>,
    plan: SortPlan,
    workers: usize,
    // bounded: a part of the run buffer of the plan.
    buffer: Buffer<R, S>,
    // bounded: one for each worker, with a full buffer each.
    sorting: Tasks<Result<Sorted<R, N, S>, S::Error>>,
    // bounded: `reduce` merges them when they exceed the fan-in.
    runs: Vec<Sorted<R, N, S>>,
    failed: bool,
}
impl<R: ColumnRow<N>, const N: usize, S: ColumnStorage> std::fmt::Debug for ColumnSession<R, N, S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ColumnSession")
            .field("plan", &self.plan)
            .field("workers", &self.workers)
            .field("runs", &self.runs.len())
            .finish_non_exhaustive()
    }
}
impl<R: ColumnRow<N>, const N: usize> ColumnSession<R, N> {
    /// Open a session without a governor, with a new directory under `root` for
    /// an external plan. It uses at most `memory` bytes for rows and buffers.
    #[must_use]
    pub fn with_temp_dir(plan: SortPlan, root: &Path, memory: u64) -> Self {
        let directory = root.join(format!("sort-{}", uuid::Uuid::new_v4()));
        let fds = Disk::new(LOCAL_FILES, DiskReserve::NONE);
        Self::governed(
            plan,
            &directory,
            fds,
            MemoryBudget::new(memory),
            Hold::new(()),
        )
    }

    /// Leave room on the disk that the sort writes to, as
    /// [`crate::SorterConfig::with_disk_reserve`] does for the sorts of a
    /// governor. The default is [`DiskReserve::NONE`].
    ///
    /// # Panics
    /// Panics for a process-governed session, which keeps the reserve of its
    /// governor, or if the session has rows or was forked already.
    #[must_use]
    pub fn with_disk_reserve(mut self, reserve: DiskReserve) -> Self {
        self.assert_empty();
        Arc::get_mut(&mut self.rules.storage)
            .expect("the disk reserve is configured before the session is forked")
            .set_disk_reserve(reserve);
        self
    }

    pub(crate) fn governed(
        plan: SortPlan,
        directory: &Path,
        fds: Arc<Disk>,
        memory: Arc<MemoryBudget>,
        hold: Hold,
    ) -> Self {
        let directory = plan.is_external().then(|| directory.to_owned());
        let scratch = ColumnScratch::new(directory, fds, memory, hold);
        Self::with_storage(plan, Arc::new(scratch))
    }
}
impl<R: ColumnRow<N>, const N: usize, S: ColumnStorage> ColumnSession<R, N, S> {
    /// Run buffer of a sort that was planned to stay in memory.
    const MEMORY_BUFFER_BYTES: usize = 32 * 1024 * 1024;
    /// Rows of the smallest buffer that is sorted on its own.
    const LEAST_ROWS: usize = 1024;

    /// Open a session that keeps its runs in `storage`. The plan only says how
    /// many rows are sorted together, and how many runs are merged at once.
    #[must_use]
    pub fn with_storage(plan: SortPlan, storage: Arc<S>) -> Self {
        Self {
            rules: Rules {
                storage,
                distinct: false,
                excluded: Arc::new([]),
            },
            plan,
            workers: 1,
            buffer: Buffer::EMPTY,
            sorting: Tasks::new(),
            runs: Vec::new(),
            failed: false,
        }
    }

    /// Keep one row of several equal ones.
    ///
    /// # Panics
    /// Panics if the session has rows already.
    #[must_use]
    pub fn distinct(mut self) -> Self {
        self.assert_empty();
        self.rules.distinct = true;
        self
    }

    /// Leave out every row that `run` has. Can be repeated for more runs.
    ///
    /// # Panics
    /// Panics if the session has rows already.
    #[must_use]
    pub fn without(mut self, run: ColumnRun<R, N, S>) -> Self {
        self.assert_empty();
        let excluded = self.rules.excluded.iter().cloned();
        self.rules.excluded = excluded.chain(std::iter::once(run)).collect();
        self
    }

    /// Use up to this many tasks at once. The result does not depend on it.
    #[must_use]
    pub fn with_workers(mut self, workers: usize) -> Self {
        self.workers = workers.max(1);
        self
    }

    fn assert_empty(&self) {
        let empty = self.buffer.rows.is_empty() && self.sorting.len() == 0 && self.runs.is_empty();
        assert!(empty, "the rules of a sort are set before its first row");
    }

    /// An empty session with the same rules, for a task that finds a part of
    /// the rows. [`Self::join`] brings them back together.
    #[must_use]
    pub fn fork(&self) -> Self {
        Self {
            rules: self.rules.clone(),
            plan: self.plan,
            workers: self.workers,
            buffer: Buffer::EMPTY,
            sorting: Tasks::new(),
            runs: Vec::new(),
            failed: false,
        }
    }

    /// Add the rows of a [`Self::fork`] of this session. Its last task should
    /// call [`Self::flush`] first, so that they are sorted there.
    ///
    /// # Errors
    /// Returns an error if either session failed.
    ///
    /// # Panics
    /// Panics if `other` has other rules.
    pub async fn join(&mut self, mut other: Self) -> Result<(), S::Error> {
        let same = Arc::ptr_eq(&self.rules.excluded, &other.rules.excluded)
            && self.rules.distinct == other.rules.distinct;
        assert!(same, "only a fork of a session joins it");
        self.check()?;
        other.flush().await?;
        self.runs.append(&mut other.runs);
        Ok(())
    }

    /// Add rows that are already a run, without sorting them again.
    pub fn push_run(&mut self, run: ColumnRun<R, N, S>) {
        if !run.is_empty() {
            self.runs.push(Sorted {
                run,
                has_excluded: !self.rules.excluded.is_empty(),
                has_equal: true,
            });
        }
    }

    /// Add rows in any order.
    ///
    /// # Errors
    /// Returns an error if rows cannot be put away, now or by an earlier call.
    /// The session can then not continue, nor after a cancelled call.
    pub async fn extend(&mut self, mut rows: &[R]) -> Result<(), S::Error> {
        self.check()?;
        let limit = self.buffer_rows();
        while !rows.is_empty() {
            let count = rows.len().min(limit - self.buffer.rows.len());
            self.buffer.grow(count, limit, &self.rules.storage)?;
            self.buffer.rows.extend_from_slice(&rows[..count]);
            rows = &rows[count..];
            if self.buffer.rows.len() >= limit {
                self.put_away(limit).await?;
            }
        }
        Ok(())
    }

    /// Sort the rows so far into runs, and wait for that.
    ///
    /// # Errors
    /// As for [`Self::extend`].
    pub async fn flush(&mut self) -> Result<(), S::Error> {
        self.check()?;
        self.put_away(0).await?;
        self.failed = true;
        while let Some(sorted) = self.sorting.next().await? {
            self.keep(sorted?);
        }
        self.reduce().await?;
        self.failed = false;
        Ok(())
    }

    /// Sort the rest and merge everything into one run.
    ///
    /// # Errors
    /// Returns an error if rows cannot be read or written, or do not fit the
    /// memory budget.
    pub async fn finish(mut self) -> Result<ColumnRun<R, N, S>, S::Error> {
        self.flush().await?;
        let has_excluded = self.runs.iter().any(|sorted| sorted.has_excluded);
        if let [sorted] = &*self.runs {
            let has_equal = self.rules.distinct && sorted.has_equal;
            if !has_equal && !has_excluded {
                return Ok(sorted.run.clone());
            }
        }
        let runs = std::mem::take(&mut self.runs);
        self.merge(runs, has_excluded).await
    }

    fn check(&self) -> Result<(), S::Error> {
        if self.failed {
            return Err(SorterError::SessionFailed.into());
        }
        Ok(())
    }

    /// Rows that are sorted together. All buffers together, with one that is
    /// filled while every worker sorts another, are the run buffer of the plan.
    fn buffer_rows(&self) -> usize {
        let bytes = match self.plan {
            SortPlan::InMemory => Self::MEMORY_BUFFER_BYTES,
            SortPlan::External {
                run_buffer_bytes, ..
            } => run_buffer_bytes,
        };
        let buffers = if self.workers == 1 {
            1
        } else {
            self.workers + 1
        };
        (bytes / size_of::<R>().max(1) / buffers).max(Self::LEAST_ROWS)
    }

    fn fan_in(&self) -> usize {
        let planned = match self.plan {
            SortPlan::InMemory => DEFAULT_FAN_IN,
            SortPlan::External { max_fan_in, .. } => {
                usize::try_from(max_fan_in).unwrap_or(usize::MAX)
            }
        };
        let storage = &self.rules.storage;
        let affordable = storage.cursors(Merge::<R, N, S>::cursor_bytes(storage));
        planned.min(affordable).max(2)
    }

    /// Sort the buffer, here or on another task. If the result has less than
    /// half of `limit` rows, they can stay as the start of the next buffer.
    async fn put_away(&mut self, limit: usize) -> Result<(), S::Error> {
        if self.buffer.rows.is_empty() {
            return Ok(());
        }
        // An error or a cancelled call leaves rows behind.
        self.failed = true;
        if self.workers > 1 {
            while self.sorting.len() >= self.workers {
                if let Some(sorted) = self.sorting.next().await? {
                    self.keep(sorted?);
                    self.reduce().await?;
                }
            }
            let rows = std::mem::replace(&mut self.buffer, Buffer::EMPTY);
            self.sorting.start(self.rules.clone().run(rows));
        } else {
            let has_excluded = self.rules.sort(&mut self.buffer.rows).await?;
            if self.buffer.rows.len() >= limit / 2 {
                let sorted = Sorted {
                    run: self.rules.write(&self.buffer.rows).await?,
                    has_excluded,
                    has_equal: !self.rules.distinct,
                };
                self.buffer.rows.clear();
                self.keep(sorted);
                self.reduce().await?;
            }
        }
        self.failed = false;
        Ok(())
    }

    fn keep(&mut self, sorted: Sorted<R, N, S>) {
        if !sorted.run.is_empty() {
            self.runs.push(sorted);
        }
    }

    /// Merge the smallest runs while there are more than can be read at once.
    async fn reduce(&mut self) -> Result<(), S::Error> {
        let fan_in = self.fan_in();
        while self.runs.len() > fan_in {
            // Runs of about the same size, so that rows are not merged often.
            self.runs.sort_by_key(|s| std::cmp::Reverse(s.run.rows()));
            let group = self.runs.split_off(self.runs.len() - fan_in);
            let has_excluded = group.iter().any(|sorted| sorted.has_excluded);
            let run = self.merge(group, false).await?;
            self.keep(Sorted {
                run,
                has_excluded,
                has_equal: !self.rules.distinct,
            });
        }
        Ok(())
    }

    async fn merge(
        &self,
        runs: Vec<Sorted<R, N, S>>,
        exclude: bool,
    ) -> Result<ColumnRun<R, N, S>, S::Error> {
        let merge = Merge {
            storage: Arc::clone(&self.rules.storage),
            runs: runs.into_iter().map(|sorted| sorted.run).collect(),
            excluded: if exclude {
                Arc::clone(&self.rules.excluded)
            } else {
                Arc::new([])
            },
            distinct: self.rules.distinct,
        };
        merge.run(self.workers).await
    }
}
