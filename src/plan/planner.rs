//! The pure in-memory-vs-external decision. No I/O, no state —
//! given a [`SortSpec`], a [`SorterSnapshot`], and a [`SorterConfig`] it
//! returns a [`SortPlan`]. This is the heart of the Sorter and is the only
//! place the two budgets (memory and file descriptors) are reconciled.

use crate::config::SorterConfig;
use crate::plan::kind::SortPlan;
use crate::snapshot::SorterSnapshot;
use crate::spec::SortSpec;

/// Share of free memory one unknown-size sort's run buffer may plan for.
const UNKNOWN_SIZE_MEMORY_SHARE: u64 = 8;

/// Chooses how a sort runs. Stateless; every input is explicit so the
/// decision is exhaustively unit-testable.
pub struct SortPlanner;

impl SortPlanner {
    /// Decide whether `spec` sorts in memory or spills, and with what run
    /// buffer and fan-in if it spills.
    ///
    /// A sort stays in memory only when it both fits under the configured
    /// ceiling *and* the budget has the headroom to hold it. Otherwise it
    /// spills, with the configured fan-in and a run buffer sized *against*
    /// this sort's share of the file descriptors to keep the merge-pass depth
    /// bounded.
    ///
    /// The fan-in does not depend on the descriptors. A merge opens a file
    /// for each read and closes it again, so the permits limit how many reads
    /// run at the same time and not how many files a merge can have. What a
    /// merge does keep, a row and a read buffer for each file, is limited by
    /// the memory budget when it starts.
    #[must_use]
    pub fn plan(spec: &SortSpec, snap: &SorterSnapshot, cfg: &SorterConfig) -> SortPlan {
        let available = snap.available_memory_bytes();
        if spec.estimated_bytes() != 0
            && spec.estimated_bytes() <= cfg.in_memory_ceiling_bytes()
            && available >= spec.estimated_bytes()
        {
            return SortPlan::InMemory;
        }
        SortPlan::External {
            run_buffer_bytes: Self::size_run_buffer(spec, snap, cfg),
            max_fan_in: cfg.max_fan_in(),
        }
    }

    /// Share the available file descriptors across the sorts in flight,
    /// floored at 2 and capped at the configured fan-in. `fd_headroom` is
    /// already net of the safety margin (the actor carves the margin out
    /// when it sizes the fd semaphore), so the margin is not subtracted
    /// again here.
    fn descriptor_share(snap: &SorterSnapshot, cfg: &SorterConfig) -> u32 {
        let share = snap.fd_headroom() / snap.active_external_sorts().saturating_add(1);
        share.clamp(2, cfg.max_fan_in())
    }

    /// Pick a run buffer so the run count stays within the square of the
    /// descriptor share, without requesting more memory than is available.
    /// Under fd pressure this raises the buffer: fewer runs need fewer opens.
    /// The cascade merge remains correct for any run count.
    fn size_run_buffer(spec: &SortSpec, snap: &SorterSnapshot, cfg: &SorterConfig) -> usize {
        let fan = u64::from(Self::descriptor_share(snap, cfg));
        let target = if spec.estimated_bytes() == 0 {
            Self::unknown_size_target(snap)
        } else {
            spec.estimated_bytes()
                .div_ceil(fan.saturating_mul(fan).max(1))
        };
        let mem_cap = snap
            .available_memory_bytes()
            .max(cfg.min_run_buffer_bytes());
        let buffer = target
            .clamp(cfg.min_run_buffer_bytes(), cfg.max_run_buffer_bytes())
            .min(mem_cap)
            .min(spec.largest_run_buffer_bytes().unwrap_or(u64::MAX));
        usize::try_from(buffer).unwrap_or(usize::MAX)
    }

    /// An unknown-size (streamed) input claims a fair slice of the memory
    /// that is free now, shared with the external sorts in flight, rather
    /// than spilling at the configured minimum while memory sits idle. The
    /// session still caps its live buffer by its own budget at run time, so
    /// a small governed pool keeps spilling before the input ends.
    fn unknown_size_target(snap: &SorterSnapshot) -> u64 {
        let sorts = u64::from(snap.active_external_sorts()).saturating_add(1);
        snap.available_memory_bytes() / sorts.saturating_mul(UNKNOWN_SIZE_MEMORY_SHARE)
    }
}
