//! A finished run file and how much of the input it holds.

use std::path::PathBuf;

/// A run file, with the number of original runs that were merged into it.
/// Original runs are about equally large, so the count tells which merge
/// rewrites the least.
#[derive(Clone, Debug)]
pub(crate) struct SpilledRun {
    path: PathBuf,
    originals: u64,
}

impl SpilledRun {
    /// A run written from the session's buffer.
    pub(crate) fn spilled(path: PathBuf) -> Self {
        Self { path, originals: 1 }
    }

    /// The run at `path` that `group` was merged into.
    pub(crate) fn merged(path: PathBuf, group: &[Self]) -> Self {
        Self {
            path,
            originals: Self::originals(group),
        }
    }

    /// The original runs that a merge of `group` rewrites.
    pub(crate) fn originals(group: &[Self]) -> u64 {
        group.iter().map(|run| run.originals).sum()
    }

    pub(crate) fn path(&self) -> &PathBuf {
        &self.path
    }
}
