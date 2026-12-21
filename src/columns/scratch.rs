//! The storage of sessions that are given no other.

use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::atomic::{
    AtomicU64,
    Ordering,
};
use std::sync::{
    Arc,
    Mutex,
    PoisonError,
};

use async_fs_io::AsyncFile;
use tokio::sync::{
    OnceCell,
    Semaphore,
};

use crate::columns::storage::{
    ColumnSegment,
    ColumnStorage,
    ColumnWriter,
};
use crate::engine::budget::{
    MemoryBudget,
    MemoryCharge,
};
use crate::engine::cleanup::AsyncCleanupGuard;
use crate::engine::operation::{
    IoScope,
    perform,
};
use crate::error::SorterError;

/// Keeps runs in memory, or in a scratch directory that is removed after the
/// last run and cursor of the sort is dropped.
///
/// All memory counts against the budget of the session. Files are removed on
/// the Tokio runtime that drops the last run; like those of a
/// [`crate::SortSession`], they stay behind when the process is killed.
#[derive(Debug)]
pub struct ColumnScratch {
    /// `None` keeps everything in memory.
    directory: Option<PathBuf>,
    fds: Arc<Semaphore>,
    memory: Arc<MemoryBudget>,
    io: Arc<IoScope>,
    files: AtomicU64,
    /// Whether the directory exists.
    created: OnceCell<()>,
    /// Removes the directory after everything that reads from it.
    cleanup: Mutex<AsyncCleanupGuard>,
    #[allow(dead_code, reason = "held for its drop")]
    hold: Hold,
}
/// What has to live as long as the storage, for its drop.
pub(crate) struct Hold(#[allow(dead_code, reason = "held for its drop")] Mutex<Box<dyn Send>>);
impl Hold {
    pub(crate) fn new(resource: impl Send + 'static) -> Self {
        Self(Mutex::new(Box::new(resource)))
    }
}
impl std::fmt::Debug for Hold {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Hold")
    }
}

impl ColumnScratch {
    /// Smallest and largest segment; in between, a small part of the budget.
    const SEGMENT_BYTES: (u64, u64) = (32 * 1024, 512 * 1024);

    pub(crate) fn new(
        directory: Option<PathBuf>,
        fds: Arc<Semaphore>,
        memory: Arc<MemoryBudget>,
        hold: Hold,
    ) -> Self {
        let mut cleanup = AsyncCleanupGuard::disarmed();
        cleanup.set_fd_budget(Arc::clone(&fds));
        Self {
            directory,
            fds,
            memory,
            io: cleanup.scope(),
            files: AtomicU64::new(0),
            created: OnceCell::new(),
            cleanup: Mutex::new(cleanup),
            hold,
        }
    }

    async fn create(&self, directory: &PathBuf) -> Result<(), SorterError> {
        let arm = || {
            let cleanup = self.cleanup.lock();
            let mut cleanup = cleanup.unwrap_or_else(PoisonError::into_inner);
            cleanup.arm(directory.clone());
        };
        let created = self.created.get_or_try_init(|| async {
            arm();
            async_fs_io::ensure_dir(directory).await
        });
        created.await?;
        Ok(())
    }

    async fn perform<T: Send + 'static>(
        &self,
        operation: impl Future<Output = Result<T, SorterError>> + Send + 'static,
    ) -> Result<T, SorterError> {
        let (fds, io) = (Arc::clone(&self.fds), Arc::clone(&self.io));
        perform(fds, io, Arc::clone(&self.memory), 0, operation).await
    }
}
impl ColumnStorage for ColumnScratch {
    type Charge = ScratchCharge;
    type Error = SorterError;
    type Segment = ScratchSegment;
    type Writer = ScratchWriter;

    fn writer(self: &Arc<Self>) -> ScratchWriter {
        let file = self.directory.as_ref().map(|directory| {
            let number = self.files.fetch_add(1, Ordering::Relaxed);
            directory.join(format!("columns-{number:08}"))
        });
        ScratchWriter {
            scratch: Arc::clone(self),
            file: file.map(Arc::from),
            written: 0,
        }
    }

    fn charge(self: &Arc<Self>, bytes: usize) -> Result<ScratchCharge, SorterError> {
        self.memory.reserve(bytes).map(ScratchCharge)
    }

    fn segment_bytes(&self) -> usize {
        let (least, most) = Self::SEGMENT_BYTES;
        usize::try_from((self.memory.limit() / 64).clamp(least, most)).unwrap_or(usize::MAX)
    }

    fn read_bytes(&self) -> usize {
        self.segment_bytes() / 2
    }

    fn cursors(&self, bytes: usize) -> usize {
        // Half of what is left, since the merge also needs room for its output.
        let affordable = self.memory.headroom() / 2 / bytes.max(1) as u64;
        usize::try_from(affordable).unwrap_or(usize::MAX)
    }
}

/// Working memory that counts against the budget of a [`ColumnScratch`].
#[derive(Debug)]
pub struct ScratchCharge(#[allow(dead_code, reason = "held for its drop")] MemoryCharge);

/// Writes one file of a [`ColumnScratch`], or keeps the bytes in memory.
#[derive(Debug)]
pub struct ScratchWriter {
    scratch: Arc<ColumnScratch>,
    file: Option<Arc<std::path::Path>>,
    written: u64,
}
impl ColumnWriter for ScratchWriter {
    type Error = SorterError;
    type Segment = ScratchSegment;

    async fn write(&mut self, bytes: Vec<u8>) -> Result<ScratchSegment, SorterError> {
        let scratch = &self.scratch;
        let Some(file) = &self.file else {
            let charge = scratch.memory.reserve(bytes.len())?;
            let bytes = bytes.into_boxed_slice();
            return Ok(ScratchSegment(Place::Memory { bytes, charge }));
        };
        let directory = scratch.directory.as_ref().expect("a file has a directory");
        scratch.create(directory).await?;
        let (length, start) = (bytes.len(), self.written);
        let working = scratch.memory.reserve_read_buffers(length)?;
        let path = Arc::clone(file);
        let write = async move {
            let mut file = if start == 0 {
                AsyncFile::create_new(&path).await?
            } else {
                AsyncFile::open_write_at_end(&path).await?
            };
            file.write_all(&bytes).await?;
            file.flush().await?;
            drop(working);
            Ok(())
        };
        scratch.perform(write).await?;
        self.written += length as u64;
        Ok(ScratchSegment(Place::File {
            scratch: Arc::clone(scratch),
            path: Arc::clone(file),
            start,
        }))
    }
}

/// Bytes that a [`ColumnScratch`] keeps.
#[derive(Debug)]
pub struct ScratchSegment(Place);
#[derive(Debug)]
enum Place {
    Memory {
        bytes: Box<[u8]>,
        #[allow(dead_code, reason = "held for its drop")]
        charge: MemoryCharge,
    },
    File {
        scratch: Arc<ColumnScratch>,
        path: Arc<std::path::Path>,
        start: u64,
    },
}
impl ColumnSegment for ScratchSegment {
    type Bytes = ScratchBytes;
    type Error = SorterError;

    fn memory(&self) -> Option<&[u8]> {
        match &self.0 {
            Place::Memory { bytes, .. } => Some(bytes),
            Place::File { .. } => None,
        }
    }

    async fn read(&self, at: usize, length: usize) -> Result<ScratchBytes, SorterError> {
        let (scratch, path, start) = match &self.0 {
            Place::Memory { .. } => unreachable!("only segments in files are read"),
            Place::File {
                scratch,
                path,
                start,
            } => (scratch, Arc::clone(path), *start + at as u64),
        };
        let charge = scratch.memory.reserve(length)?;
        let working = scratch.memory.reserve_read_buffers(length)?;
        let read = async move {
            let mut file = AsyncFile::open(&path).await?;
            file.seek(SeekFrom::Start(start)).await?;
            let mut bytes = vec![0; length];
            file.read_exact(&mut bytes).await?;
            drop(working);
            Ok(ScratchBytes { bytes, charge })
        };
        scratch.perform(read).await
    }
}

/// Bytes that were read from a [`ColumnScratch`].
#[derive(Debug)]
pub struct ScratchBytes {
    bytes: Vec<u8>,
    #[allow(dead_code, reason = "held for its drop")]
    charge: MemoryCharge,
}
impl AsRef<[u8]> for ScratchBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
