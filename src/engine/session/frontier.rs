//! The spill frontier: spilled runs not yet merged, oldest first.
//!
//! The frontier keeps up to [`MAX_FRONTIER_RUNS`] runs, because a run that
//! the final merge can open itself need not be rewritten first. Only a sort
//! that spills more merges runs while rows still arrive, a carry at a time.
//!
//! Each entry covers consecutive original runs and carries its merge level.
//! A carry merges runs of one level into a run one level up, so every byte
//! is rewritten about `log_fan_in(runs)` times. Levels never increase toward
//! the newest entry, and carries only merge adjacent entries oldest first,
//! so equal keys keep their chronological order.

use std::ops::Range;

use crate::engine::run::{
    RowFile,
    SpilledRun,
};
use crate::plan::SortPlan;

/// Most runs the frontier retains; one more forces a carry.
pub(super) const MAX_FRONTIER_RUNS: usize = 64;

/// Widest carry merge: 16 measured fastest, and a carry shares the budget
/// with the rows that the session holds next.
pub(super) const MAX_CARRY_FAN_IN: usize = 16;

/// Narrowest merge that still reduces the run count.
const MIN_CARRY_FAN_IN: usize = 2;

/// One frontier entry: a run and how many carry levels built it.
struct FrontierRun {
    run: SpilledRun,
    level: u32,
}

/// Adjacent frontier runs, oldest first, taken out to merge into one.
pub(super) struct Carry {
    runs: Vec<SpilledRun>,
    level: u32,
    /// Where the merged run belongs in the frontier.
    place: usize,
}

impl Carry {
    /// The runs to merge, oldest first.
    pub(super) fn runs(&self) -> &[SpilledRun] {
        &self.runs
    }
}

/// The bounded, ordered set of spilled runs awaiting the final merge.
pub(super) struct SpillFrontier {
    // bounded: at most `MAX_FRONTIER_RUNS + 1` entries, oldest first.
    runs: Vec<FrontierRun>,
    fan_in: usize,
}

impl SpillFrontier {
    /// An empty frontier carrying `min(plan fan-in, MAX_CARRY_FAN_IN)` runs
    /// at a time.
    pub(super) fn new(plan: SortPlan) -> Self {
        let fan_in = match plan {
            SortPlan::InMemory => MIN_CARRY_FAN_IN,
            SortPlan::External { max_fan_in, .. } => {
                usize::try_from(max_fan_in).unwrap_or(MAX_CARRY_FAN_IN)
            }
        };
        Self {
            runs: Vec::new(),
            fan_in: fan_in.clamp(MIN_CARRY_FAN_IN, MAX_CARRY_FAN_IN),
        }
    }

    /// Runs currently retained.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.runs.len()
    }

    /// The oldest retained run.
    #[cfg(test)]
    pub(super) fn oldest(&self) -> Option<&std::path::Path> {
        self.runs.first().map(|entry| entry.run.path())
    }

    /// Append a freshly spilled run as the newest entry.
    pub(super) fn push(&mut self, file: RowFile) {
        if self.runs.capacity() == 0 {
            self.runs.reserve_exact(MAX_FRONTIER_RUNS + 1);
        }
        self.runs.push(FrontierRun {
            run: SpilledRun::spilled(file),
            level: 0,
        });
    }

    /// Take the next carry to merge once the frontier is over
    /// [`MAX_FRONTIER_RUNS`].
    pub(super) fn next_carry(&mut self) -> Option<Carry> {
        if self.runs.len() <= MAX_FRONTIER_RUNS {
            return None;
        }
        let full = self.full_level();
        let group = full
            .clone()
            .unwrap_or(self.runs.len() - self.fan_in..self.runs.len());
        let place = group.start;
        // Levels never increase toward the end, so the oldest is the highest.
        let level = self.runs[place].level + u32::from(full.is_some());
        // bounded: at most `fan_in` adjacent runs, oldest first.
        let runs = self.runs.drain(group).map(|entry| entry.run).collect();
        Some(Carry { runs, level, place })
    }

    /// The oldest `fan_in` runs of the lowest level that has so many.
    fn full_level(&self) -> Option<Range<usize>> {
        let mut end = self.runs.len();
        while end > 0 {
            let level = self.runs[end - 1].level;
            let start = self.runs.partition_point(|entry| entry.level > level);
            if end - start >= self.fan_in {
                return Some(start..start + self.fan_in);
            }
            end = start;
        }
        None
    }

    /// Record `merged` in the place of `carry`'s runs, which are spent.
    pub(super) fn settle(&mut self, carry: &Carry, merged: SpilledRun) {
        self.runs.insert(
            carry.place,
            FrontierRun {
                run: merged,
                level: carry.level,
            },
        );
    }

    /// Hand every retained run to the final merge, oldest first.
    pub(super) fn into_runs(self) -> Vec<SpilledRun> {
        // bounded: at most `MAX_FRONTIER_RUNS` entries.
        self.runs.into_iter().map(|entry| entry.run).collect()
    }
}

#[cfg(test)]
mod tests;
