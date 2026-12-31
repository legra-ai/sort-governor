//! Failures the sort governor and its execution engine can surface.

use std::path::PathBuf;

/// An error raised while admitting, spilling, reading, or merging a sort.
#[derive(Debug, thiserror::Error)]
pub enum SorterError {
    /// A spill file or scratch directory could not be created, written,
    /// read, or removed.
    #[error("sort I/O error: {0}")]
    Io(#[from] async_fs_io::FsError),
    /// A run row could not be encoded for spilling.
    #[error("sort row encode failed: {0}")]
    Encode(String),
    /// A run row could not be decoded from a spill file.
    #[error("sort row decode failed: {0}")]
    Decode(String),
    /// A temporary file no longer holds what the sorter wrote to it.
    #[error("a temporary file of the sort was changed: {0}")]
    FileChanged(PathBuf),
    /// The operating system gave no random key for a temporary file, so the
    /// file was not created.
    #[error("no random key for a temporary file of the sort: {0}")]
    NoRandomKey(String),
    /// The session has exhausted its checked 64-bit spill counter.
    #[error("sort exceeds the maximum number of spill runs")]
    RunLimit,
    /// An earlier spill failed or was cancelled, invalidating this session.
    #[error("sort session cannot continue after a failed or cancelled spill")]
    SessionFailed,
    /// A row or codec allocation cannot fit the remaining governed bytes.
    #[error("sort memory budget exceeded: requested {requested} bytes with {available} available")]
    MemoryBudget {
        /// Bytes needed for this allocation.
        requested: u64,
        /// Unreserved bytes remaining in the shared budget.
        available: u64,
    },
    /// Writing would leave less room on the filesystem than the reserve.
    #[error(
        "too little free disk space for a temporary file: {requested} bytes to write, {available} free, {reserve} to be left free"
    )]
    DiskReserve {
        /// Bytes to write.
        requested: u64,
        /// Bytes that were free on the filesystem.
        available: u64,
        /// Bytes that have to stay free.
        reserve: u64,
    },
    /// A replay publisher failed, was cancelled, or dropped before sealing.
    #[error("replay source failed or was dropped before sealing")]
    ReplaySourceFailed,
    /// Explicit replay cleanup was requested while cursors still own its
    /// storage.
    #[error("cannot close replay while cursors still own its storage")]
    ReplayInUse,
    /// An owned filesystem worker panicked or could not complete.
    #[error("sort filesystem worker failed: {0}")]
    Worker(String),
    /// The governor actor is no longer running (its task ended or every
    /// handle was dropped), so the sort could not be admitted.
    #[error("sort governor is not running")]
    Gone,
}
