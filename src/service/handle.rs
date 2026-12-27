//! The cheap, cloneable client side of the Sorter — the only way callers
//! reach the governor.

use std::path::PathBuf;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{
    mpsc,
    oneshot,
};

use crate::config::SorterConfig;
use crate::engine::ReplayWriter;
use crate::error::SorterError;
use crate::service::actor::SorterActor;
use crate::service::command::SorterCommand;
use crate::service::lease::SortLease;
use crate::service::pressure::MemoryPressure;
use crate::service::stats::SorterStats;
use crate::spec::SortSpec;

/// Bounded depth of the admission queue.
const COMMAND_CHANNEL_CAPACITY: usize = 256;

/// A handle to the process Sorter. Clone freely; all clones address the one
/// governor actor.
#[derive(Clone)]
pub struct SorterHandle {
    tx: mpsc::Sender<SorterCommand>,
}

impl SorterHandle {
    /// Spawn the governor and return a handle to it. All sorts together have
    /// at most `fd_budget` files open at the same time; more reads and writes
    /// wait. It does not limit how many files a merge reads, because a merge
    /// opens a file for each read and closes it again. Sorts spill under
    /// unique directories beneath `scratch_root`.
    ///
    /// # Panics
    /// Panics if the descriptor budget is zero.
    #[must_use]
    pub fn spawn(
        config: SorterConfig,
        fd_budget: u32,
        pressure: Arc<dyn MemoryPressure>,
        scratch_root: PathBuf,
    ) -> Self {
        assert!(fd_budget > 0, "sort descriptor budget must be positive");
        let (tx, rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
        let actor = SorterActor::new(config, fd_budget, pressure, scratch_root);
        tokio::spawn(actor.run(rx));
        Self { tx }
    }

    /// Admit a sort: the governor plans it, shares its I/O budget, and
    /// returns a lease. The returned lease must be held until the sort's
    /// value stream is fully consumed.
    ///
    /// # Errors
    ///
    /// Returns [`SorterError::Gone`] if the governor is no longer running.
    pub async fn submit(&self, spec: SortSpec) -> Result<SortLease, SorterError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SorterCommand::Submit { spec, reply })
            .await
            .map_err(|_| SorterError::Gone)?;
        rx.await.map_err(|_| SorterError::Gone)?
    }

    /// Open a sequential replay sink sharing this governor's memory and I/O
    /// budgets. The sink creates its scratch lazily on the first append/seal.
    ///
    /// # Errors
    /// Returns [`SorterError::Gone`] if the governor has stopped.
    pub async fn replay_writer<V: Serialize + DeserializeOwned + Send + 'static>(
        &self,
    ) -> Result<ReplayWriter<V>, SorterError> {
        Ok(self
            .submit(SortSpec::new(0, 0).labelled("replay"))
            .await?
            .into_replay_writer())
    }

    /// Read the governor's current counters.
    ///
    /// # Errors
    ///
    /// Returns [`SorterError::Gone`] if the governor is no longer running.
    pub async fn stats(&self) -> Result<SorterStats, SorterError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SorterCommand::Stats { reply })
            .await
            .map_err(|_| SorterError::Gone)?;
        rx.await.map_err(|_| SorterError::Gone)
    }
}
