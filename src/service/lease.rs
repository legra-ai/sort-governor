//! An admitted sort sharing the governor's operation-scoped descriptor budget.

use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;
use std::sync::atomic::{
    AtomicU32,
    Ordering,
};

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::Semaphore;

use crate::columns::{
    ColumnRow,
    ColumnSession,
    Hold,
};
use crate::engine::budget::MemoryBudget;
use crate::engine::{
    ReplayWriter,
    SortSession,
};
use crate::plan::SortPlan;

/// Decrements the active-sort counter when its lease is dropped.
#[derive(Debug)]
struct ActiveGuard {
    active: Arc<AtomicU32>,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }
}

/// An admitted sort: a plan, a private scratch path and a shared I/O budget.
///
/// Admission never reserves idle descriptors. Every engine file operation
/// acquires a permit and closes its file before returning. This permits nested
/// sorts to make progress while their parent's input is being produced.
#[derive(Debug)]
pub struct SortLease {
    plan: SortPlan,
    scratch_dir: PathBuf,
    fds: Arc<Semaphore>,
    memory: Arc<MemoryBudget>,
    _active: Option<ActiveGuard>,
}

impl SortLease {
    /// An in-memory lease: no fd permits, no concurrency slot.
    pub(crate) fn in_memory(
        plan: SortPlan,
        scratch_dir: PathBuf,
        fds: Arc<Semaphore>,
        memory: Arc<MemoryBudget>,
    ) -> Self {
        Self {
            plan,
            scratch_dir,
            fds,
            memory,
            _active: None,
        }
    }

    /// An external lease sharing the descriptor budget and tracking activity.
    pub(crate) fn external(
        plan: SortPlan,
        scratch_dir: PathBuf,
        fds: Arc<Semaphore>,
        memory: Arc<MemoryBudget>,
        active: Arc<AtomicU32>,
    ) -> Self {
        Self {
            plan,
            scratch_dir,
            fds,
            memory,
            _active: Some(ActiveGuard { active }),
        }
    }

    pub(crate) fn into_replay_writer<V: Serialize + DeserializeOwned + Send + 'static>(
        self,
    ) -> ReplayWriter<V> {
        ReplayWriter::new(
            self.scratch_dir.clone(),
            Arc::clone(&self.fds),
            Arc::clone(&self.memory),
            Some(self),
        )
    }

    /// The plan chosen for this sort.
    #[must_use]
    pub fn plan(&self) -> SortPlan {
        self.plan
    }

    /// The private scratch directory this sort may spill into.
    #[must_use]
    pub fn scratch_dir(&self) -> &Path {
        &self.scratch_dir
    }

    /// Open the sort session bound to this lease, consuming the lease into
    /// the session so activity and resource accounting follow its output
    /// stream.
    #[must_use]
    pub fn into_session<K, V>(self, dedup: bool) -> SortSession<K, V>
    where
        K: Ord + Clone + Serialize + DeserializeOwned + Send + 'static,
        V: Serialize + DeserializeOwned + Send + 'static,
    {
        let plan = self.plan;
        let dir = self.scratch_dir.clone();
        SortSession::new(plan, dir, dedup)
            .with_fd_budget(Arc::clone(&self.fds))
            .with_memory_budget(Arc::clone(&self.memory))
            .hold_resource(Box::new(self))
    }

    /// Like [`Self::into_session`], for fixed-width rows that become a reusable
    /// compressed run. The lease ends when the last run of the sort is dropped.
    #[must_use]
    pub fn into_column_session<R: ColumnRow<N>, const N: usize>(self) -> ColumnSession<R, N> {
        let directory = self.scratch_dir.clone();
        let (fds, memory) = (Arc::clone(&self.fds), Arc::clone(&self.memory));
        ColumnSession::governed(self.plan, &directory, fds, memory, Hold::new(self))
    }
}
