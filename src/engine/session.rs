//! A single sort in flight: rows pushed in, sorted values streamed out. The
//! [`SortPlan`] chosen by the planner decides whether pushes stay in memory
//! or spill; the caller pushes and finishes without knowing which.

use std::path::{
    Path,
    PathBuf,
};
use std::pin::Pin;
use std::sync::Arc;

use frontier::SpillFrontier;
use futures_util::stream;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::disk::{
    Disk,
    DiskReserve,
};
use crate::engine::budget::{
    MemoryBudget,
    MemoryCharge,
    RunResources,
};
use crate::engine::cleanup::AsyncCleanupGuard;
use crate::engine::merge::{
    HeadBound,
    cascade_and_stream,
    merge_carry_to_file,
};
use crate::engine::output::SortOutput;
use crate::engine::row::RunRow;
use crate::engine::run::RunWriter;
use crate::engine::seal::{
    FileKind,
    ensure_private_dir,
};
use crate::error::SorterError;
use crate::plan::SortPlan;

mod buffer;
mod frontier;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod abort_tests;

/// An in-progress sort. Generic over the ordering key `K` and payload `V`.
pub struct SortSession<K, V> {
    plan: SortPlan,
    fds: Arc<Disk>,
    budget: Arc<MemoryBudget>,
    buffer_charge: Option<MemoryCharge>,
    metadata_reserved: bool,
    next_row: u64,
    dir: PathBuf,
    dedup: bool,
    buffer: Vec<RunRow<K, V>>,
    buffer_bytes: usize,
    spills: SpillFrontier,
    /// Largest admitted row and frame, bounding what each merge source holds.
    heads: HeadBound,
    next_run: u64,
    failed: bool,
    hold: Option<Box<dyn Send>>,
    /// Armed on the first spill; removes the scratch directory when the
    /// session is dropped before [`SortSession::finish`], and is handed to
    /// the output stream at `finish` so cleanup then follows the results.
    cleanup: AsyncCleanupGuard,
}

impl<K, V> SortSession<K, V>
where
    K: Ord + Clone + Serialize + DeserializeOwned + Send + 'static,
    V: Serialize + DeserializeOwned + Send + 'static,
{
    /// Open a session for `plan`, spilling (if it spills at all) under the
    /// unique scratch directory `dir`. The directory is created lazily on
    /// the first spill, so a purely in-memory sort never touches disk.
    #[must_use]
    pub fn new(plan: SortPlan, dir: PathBuf, dedup: bool) -> Self {
        let fds = Disk::new(
            match plan {
                SortPlan::InMemory => 2,
                SortPlan::External { max_fan_in, .. } => max_fan_in.max(2) as usize,
            },
            DiskReserve::NONE,
        );
        let mut cleanup = AsyncCleanupGuard::disarmed();
        cleanup.set_fd_budget(Arc::clone(&fds));
        Self {
            plan,
            budget: MemoryBudget::new(256 * 1024 * 1024),
            buffer_charge: None,
            metadata_reserved: false,
            next_row: 0,
            fds,
            dir,
            dedup,
            buffer: Vec::new(),
            buffer_bytes: 0,
            spills: SpillFrontier::new(plan),
            heads: HeadBound::default(),
            next_run: 0,
            failed: false,
            hold: None,
            cleanup,
        }
    }

    /// Open an ungoverned session under a freshly-minted unique directory
    /// beneath `temp_root`. For tests and callers that run without a
    /// governor; the engine stays bounded and async regardless.
    #[must_use]
    pub fn with_temp_dir(plan: SortPlan, temp_root: &Path, dedup: bool) -> Self {
        let dir = temp_root.join(format!("sort-{}", uuid::Uuid::new_v4()));
        Self::new(plan, dir, dedup)
    }

    /// Attach an opaque resource (typically the admission lease) to be held
    /// alive for as long as this sort's output stream. File permits are
    /// acquired separately for actual I/O and are never retained while idle.
    #[must_use]
    pub fn hold_resource(mut self, resource: Box<dyn Send>) -> Self {
        self.hold = Some(resource);
        self
    }

    pub(crate) fn with_fd_budget(mut self, fds: Arc<Disk>) -> Self {
        self.cleanup.set_fd_budget(Arc::clone(&fds));
        self.fds = fds;
        self
    }

    pub(crate) fn with_memory_budget(mut self, budget: Arc<MemoryBudget>) -> Self {
        self.budget = budget;
        self
    }

    /// Set an explicit local byte cap before pushing rows. Process-governed
    /// sessions already share a cap and should keep their injected budget.
    ///
    /// # Panics
    /// Panics for a process-governed session or after any row/metadata
    /// admission.
    #[must_use]
    pub fn with_memory_limit_bytes(mut self, bytes: u64) -> Self {
        assert!(
            !self.budget.is_governed(),
            "cannot replace the process-governed memory budget"
        );
        assert!(
            self.next_row == 0 && !self.metadata_reserved,
            "memory cap is configured before ingestion"
        );
        self.budget = MemoryBudget::new(bytes);
        self
    }

    /// Leave room on the disk that the sort spills to, as
    /// [`crate::SorterConfig::with_disk_reserve`] does for the sorts of a
    /// governor. A write that would use it gives
    /// [`SorterError::DiskReserve`]. The default is [`DiskReserve::NONE`].
    ///
    /// # Panics
    /// Panics for a process-governed session, which keeps the reserve of its
    /// governor, or after any row/metadata admission.
    #[must_use]
    pub fn with_disk_reserve(self, reserve: DiskReserve) -> Self {
        assert!(
            !self.budget.is_governed(),
            "a process-governed sort keeps the disk reserve of its governor"
        );
        assert!(
            self.next_row == 0 && !self.metadata_reserved,
            "the disk reserve is configured before ingestion"
        );
        let disk = self.fds.with_reserve(reserve);
        self.with_fd_budget(disk)
    }

    /// The unique scratch directory this sort spills into (created lazily on
    /// the first spill, removed when the output stream is dropped).
    #[must_use]
    pub fn scratch_dir(&self) -> &Path {
        &self.dir
    }

    /// Push one row with its retained key/value bytes, including owned heap
    /// data. Spills the current run first when adding this row would
    /// overflow the plan's run buffer.
    ///
    /// # Errors
    ///
    /// Returns [`SorterError`] if spilling the current run fails. A failed
    /// or cancelled spill invalidates the session; subsequent pushes and
    /// [`Self::finish`] fail instead of yielding incomplete results.
    pub async fn push_with_size(
        &mut self,
        key: K,
        value: V,
        estimated_bytes: usize,
    ) -> Result<(), SorterError> {
        self.ensure_usable()?;
        self.reserve_metadata()?;
        let bytes = estimated_bytes.max(std::mem::size_of::<RunRow<K, V>>());
        // Spill before admitting the incoming row, so the run being written
        // and the row that does not fit beside it are never charged at once.
        if !self.buffer.is_empty()
            && self
                .buffer_bytes
                .checked_add(bytes)
                .is_none_or(|sum| sum > self.buffer_limit())
        {
            self.spill().await?;
        }
        // Other sorts can take the memory that this buffer hoped for. A full
        // buffer then goes to a file, and only a row that finds no room beside
        // an empty one is refused.
        let mut charge = self.budget.reserve(bytes);
        if charge.is_err() && !self.buffer.is_empty() {
            self.spill().await?;
            charge = self.budget.reserve(bytes);
        }
        let charge = charge?;
        self.heads.observe_row(bytes);
        if let Err(error) = self.grow_buffer() {
            if self.buffer.is_empty() {
                return Err(error);
            }
            self.spill().await?;
            self.grow_buffer()?;
        }
        let mut row = RunRow::new(key, value);
        row.ordinal = self.next_row;
        self.next_row = self.next_row.checked_add(1).ok_or(SorterError::RunLimit)?;
        row.retained_bytes = bytes;
        row.charge = Some(charge);
        self.buffer.push(row);
        self.buffer_bytes = self
            .buffer_bytes
            .checked_add(bytes)
            .ok_or(SorterError::RunLimit)?;
        if self.buffer_bytes >= self.buffer_limit() {
            self.spill().await?;
        }
        Ok(())
    }

    /// Push one row whose key and value contain no owned heap allocations.
    /// Heap-owning rows must use [`Self::push_with_size`] with their retained
    /// size.
    ///
    /// # Errors
    ///
    /// Returns [`SorterError`] if spilling the current run fails.
    pub async fn push(&mut self, key: K, value: V) -> Result<(), SorterError> {
        let estimate = std::mem::size_of::<(K, V)>().max(1);
        self.push_with_size(key, value, estimate).await
    }

    /// Finish the sort, returning a stream of values in key order.
    /// A failed or cancelled finish retains ownership for [`Self::abort`].
    /// Successful publication invalidates the session.
    ///
    /// # Errors
    ///
    /// Returns [`SorterError`] if a final spill or the merge setup fails.
    pub async fn finish(&mut self) -> Result<SortOutput<V>, SorterError> {
        self.ensure_usable()?;
        self.buffer.sort_unstable_by(|left, right| {
            left.key
                .cmp(&right.key)
                .then(left.ordinal.cmp(&right.ordinal))
        });
        let fan_in = match self.plan {
            SortPlan::InMemory if self.next_run == 0 => return Ok(self.in_memory_stream()),
            SortPlan::InMemory => 2,
            SortPlan::External { .. } if self.next_run == 0 => {
                return Ok(self.in_memory_stream());
            }
            SortPlan::External { max_fan_in, .. } => max_fan_in as usize,
        };
        if !self.buffer.is_empty() {
            self.spill().await?;
        }
        self.failed = true;
        // bounded: at most 64 frontier entries, oldest first, so equal keys
        // keep chronological order, including the first row among them.
        let spills = std::mem::replace(&mut self.spills, SpillFrontier::new(self.plan)).into_runs();
        let dir = self.dir.clone();
        let io = self.cleanup.scope();
        // On the heap, as the work of a spill: sorts in memory do not need it.
        let stream = Box::pin(cascade_and_stream::<K, V>(
            spills,
            fan_in.max(2),
            dir,
            self.dedup,
            RunResources::new(
                Arc::clone(&self.fds),
                Arc::clone(&self.budget),
                io,
                self.heads,
            ),
        ))
        .await?;
        Ok(SortOutput::new(
            stream,
            std::mem::take(&mut self.cleanup),
            self.hold.take(),
        ))
    }

    /// Invalidate this session and await all original I/O and scratch cleanup.
    /// Cancellation retains the owner; call again to finish cleanup.
    ///
    /// # Errors
    /// Returns a filesystem error if scratch removal fails; cleanup can be
    /// retried.
    pub async fn abort(&mut self) -> Result<(), SorterError> {
        self.failed = true;
        self.buffer = Vec::new();
        self.buffer_charge = None;
        self.spills = SpillFrontier::new(self.plan);
        self.cleanup.cleanup().await?;
        self.hold = None;
        Ok(())
    }

    /// Stream the sorted in-memory buffer, collapsing equal keys when
    /// `dedup`. Used when nothing spilled — the buffer is bounded by the
    /// plan, so materializing its values here is safe. The resource hold
    /// rides the stream so its lease releases only when the stream ends.
    fn in_memory_stream(&mut self) -> SortOutput<V> {
        self.failed = true;
        let rows = std::mem::take(&mut self.buffer).into_iter();
        let allocation = self.buffer_charge.take();
        let dedup = self.dedup;
        let stream = Box::pin(stream::unfold(
            (rows, None, allocation),
            move |(mut rows, mut last, allocation)| async move {
                for row in rows.by_ref() {
                    if dedup && last.as_ref().is_some_and(|(key, _)| key == &row.key) {
                        continue;
                    }
                    if dedup {
                        last = Some((row.key, row.charge));
                    }
                    return Some((Ok(row.value), (rows, last, allocation)));
                }
                None
            },
        ));
        SortOutput::new(stream, std::mem::take(&mut self.cleanup), self.hold.take())
    }

    /// Sort and write the current buffer to a new run file.
    ///
    /// The future is large, and almost no row needs it. It is on the heap, so
    /// that the futures of the callers, and the frames that poll them, stay
    /// small: one allocation for each run, none for each row.
    #[inline(never)]
    fn spill(&mut self) -> Pin<Box<impl Future<Output = Result<(), SorterError>>>> {
        Box::pin(self.write_run())
    }

    async fn write_run(&mut self) -> Result<(), SorterError> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        // Leave this set on errors and when the caller cancels this future:
        // a partially merged frontier cannot be used again.
        self.failed = true;
        let ordinal = self.next_run;
        self.next_run = ordinal.checked_add(1).ok_or(SorterError::RunLimit)?;
        self.buffer.sort_unstable_by(|left, right| {
            left.key
                .cmp(&right.key)
                .then(left.ordinal.cmp(&right.ordinal))
        });
        self.cleanup.arm(self.dir.clone());
        let directory = self.dir.clone();
        crate::engine::operation::perform(
            Arc::clone(&self.fds),
            self.cleanup.scope(),
            Arc::clone(&self.budget),
            directory.capacity(),
            async move {
                ensure_private_dir(&directory).await?;
                Ok(())
            },
        )
        .await?;
        let path = self.dir.join(format!("run-{ordinal:020}.rows"));
        let mut writer = RunWriter::create(
            path,
            FileKind::Run,
            Arc::clone(&self.fds),
            Arc::clone(&self.budget),
            self.cleanup.scope(),
        )
        .await?;
        for row in &self.buffer {
            writer.write_row(row).await?;
        }
        self.heads.observe_frame(writer.heaviest_frame());
        let run = writer.finish().await?;
        self.cleanup.scope().work().run_spilled();
        self.buffer = Vec::new();
        self.buffer_charge = None;
        self.buffer_bytes = 0;
        self.spills.push(run);
        let mut merge = 0u32;
        while let Some(carry) = self.spills.next_carry() {
            let output = self
                .dir
                .join(format!("carry-{ordinal:020}-{merge:02}.rows"));
            merge += 1;
            self.cleanup.scope().work().carry_merge();
            let width = self.heads.merge_width(&self.budget, carry.runs().len());
            let merged = merge_carry_to_file::<K, V>(
                carry.runs(),
                output,
                width,
                &RunResources::new(
                    Arc::clone(&self.fds),
                    Arc::clone(&self.budget),
                    self.cleanup.scope(),
                    self.heads,
                ),
            )
            .await?;
            self.spills.settle(&carry, merged);
        }
        self.failed = false;
        Ok(())
    }

    fn ensure_usable(&self) -> Result<(), SorterError> {
        if self.failed {
            return Err(SorterError::SessionFailed);
        }
        Ok(())
    }
}
