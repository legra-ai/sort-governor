//! A finished run file and how much of the input it holds.

use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

use crate::engine::seal::FileSeal;

/// A finished file of rows, with all that is needed to read it. What the file
/// has to contain is only known here, in memory.
#[derive(Clone, Debug)]
pub(crate) struct RowFile {
    pub(super) path: PathBuf,
    pub(super) seal: Arc<FileSeal>,
    pub(super) rows: u64,
    pub(super) records: u64,
}

impl RowFile {
    /// The first `rows` rows and `records` records of a file.
    pub(crate) fn new(path: PathBuf, seal: Arc<FileSeal>, rows: u64, records: u64) -> Self {
        Self {
            path,
            seal,
            rows,
            records,
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// A name without a file, for tests of the merge order.
    #[cfg(test)]
    pub(crate) fn unwritten(path: PathBuf) -> Self {
        let seal = FileSeal::try_new(
            crate::engine::seal::FileKind::Run,
            &crate::engine::budget::MemoryBudget::new(1 << 20),
        )
        .expect("random key");
        Self::new(path, seal, 0, 0)
    }
}

/// A run file, with the number of original runs that were merged into it.
/// Original runs are about equally large, so the count tells which merge
/// rewrites the least.
#[derive(Clone, Debug)]
pub(crate) struct SpilledRun {
    file: RowFile,
    originals: u64,
}

impl SpilledRun {
    /// A run written from the session's buffer.
    pub(crate) fn spilled(file: RowFile) -> Self {
        Self { file, originals: 1 }
    }

    /// The run in `file` that `group` was merged into.
    pub(crate) fn merged(file: RowFile, group: &[Self]) -> Self {
        Self {
            file,
            originals: Self::originals(group),
        }
    }

    /// The original runs that a merge of `group` rewrites.
    pub(crate) fn originals(group: &[Self]) -> u64 {
        group.iter().map(|run| run.originals).sum()
    }

    pub(crate) fn file(&self) -> &RowFile {
        &self.file
    }

    pub(crate) fn path(&self) -> &Path {
        self.file.path()
    }
}
