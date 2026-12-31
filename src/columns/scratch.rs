//! The storage of sessions that are given no other.

use std::io::SeekFrom;
use std::path::{
    Path,
    PathBuf,
};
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
use tokio::sync::OnceCell;

use crate::columns::storage::{
    ColumnSegment,
    ColumnStorage,
    ColumnWriter,
};
use crate::disk::{
    Disk,
    DiskReserve,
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
use crate::engine::seal::{
    FileKind,
    FileSeal,
    RECORD_BYTES,
    TAG_BYTES,
    ensure_private_dir,
};
use crate::error::SorterError;

/// Keeps runs in memory, or in a scratch directory that is removed after the
/// last run and cursor of the sort is dropped.
///
/// All memory counts against the budget of the session. Files are removed on
/// the Tokio runtime that drops the last run; like those of a
/// [`crate::SortSession`], they stay behind when the process is killed.
/// They are always encrypted, with a key that is only in memory.
#[derive(Debug)]
pub struct ColumnScratch {
    /// `None` keeps everything in memory.
    directory: Option<PathBuf>,
    fds: Arc<Disk>,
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
        fds: Arc<Disk>,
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

    /// Leave `reserve` free on the disk of the files, before the first one.
    ///
    /// # Panics
    /// Panics for the storage of a process-governed session.
    pub(crate) fn set_disk_reserve(&mut self, reserve: DiskReserve) {
        assert!(
            !self.memory.is_governed(),
            "a process-governed sort keeps the disk reserve of its governor"
        );
        self.fds = self.fds.with_reserve(reserve);
        let cleanup = self.cleanup.get_mut();
        cleanup
            .unwrap_or_else(PoisonError::into_inner)
            .set_fd_budget(Arc::clone(&self.fds));
    }

    async fn create(&self, directory: &Path) -> Result<(), SorterError> {
        let arm = || {
            let cleanup = self.cleanup.lock();
            let mut cleanup = cleanup.unwrap_or_else(PoisonError::into_inner);
            cleanup.arm(directory.to_path_buf());
        };
        let created = self.created.get_or_try_init(|| async {
            arm();
            ensure_private_dir(directory).await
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
            seal: None,
            records: 0,
            written: 0,
            intact: true,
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
    file: Option<Arc<Path>>,
    /// The key of the file, from before its first segment on.
    seal: Option<Arc<FileSeal>>,
    records: u64,
    written: u64,
    /// Whether everything so far reached the file. Nothing may follow a failed
    /// or cancelled write.
    intact: bool,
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
        if !std::mem::replace(&mut self.intact, false) {
            return Err(SorterError::SessionFailed);
        }
        let seal = match &self.seal {
            Some(seal) => Arc::clone(seal),
            None => FileSeal::try_new(FileKind::Columns, &scratch.memory)?,
        };
        self.seal = Some(Arc::clone(&seal));
        let directory = scratch.directory.as_ref().expect("a file has a directory");
        scratch.create(directory).await?;
        let records = SealedRecords {
            seal,
            first: self.records,
            start: self.written,
            length: bytes.len(),
        };
        let on_disk = records.on_disk(bytes.len());
        let working = scratch.memory.reserve_read_buffers(on_disk)?;
        let sealed = records.seal(&bytes)?;
        drop(bytes);
        let (path, start) = (Arc::clone(file), records.start);
        let disk = Arc::clone(&scratch.fds);
        let write = async move {
            disk.check_room(&path, sealed.len()).await?;
            let mut file = if start == 0 {
                AsyncFile::create_new(&path).await?
            } else {
                AsyncFile::open_write_at_end(&path).await?
            };
            file.write_all(&sealed).await?;
            file.flush().await?;
            drop(working);
            Ok(())
        };
        scratch.perform(write).await?;
        self.records += records.count();
        self.written += on_disk as u64;
        self.intact = true;
        Ok(ScratchSegment(Place::File {
            scratch: Arc::clone(scratch),
            path: Arc::clone(file),
            records,
        }))
    }
}

/// Where the encrypted records of one segment are. All have [`RECORD_BYTES`]
/// plain bytes, except for the last.
#[derive(Clone, Debug)]
struct SealedRecords {
    seal: Arc<FileSeal>,
    /// Number of the first record in its file.
    first: u64,
    /// Where that record starts.
    start: u64,
    /// Plain bytes of the segment.
    length: usize,
}
impl SealedRecords {
    fn count(&self) -> u64 {
        self.length.div_ceil(RECORD_BYTES) as u64
    }

    /// Bytes in the file for the first `length` plain bytes, which end with a
    /// record.
    fn on_disk(&self, length: usize) -> usize {
        debug_assert!(length == self.length || length.is_multiple_of(RECORD_BYTES));
        length + length.div_ceil(RECORD_BYTES) * TAG_BYTES
    }

    fn seal(&self, bytes: &[u8]) -> Result<Vec<u8>, SorterError> {
        let mut sealed = Vec::with_capacity(self.on_disk(bytes.len()));
        for (number, record) in (self.first..).zip(bytes.chunks(RECORD_BYTES)) {
            let start = sealed.len();
            sealed.extend_from_slice(record);
            let tag = self.seal.seal(number, &mut sealed[start..])?;
            sealed.extend_from_slice(&tag);
        }
        Ok(sealed)
    }

    /// Decrypt whole records in place, the first of which is `number`, and
    /// keep only their plain bytes. `false` if the file was changed.
    fn open(&self, number: u64, bytes: &mut Vec<u8>) -> bool {
        let mut to = 0;
        let sizes = (0..bytes.len()).step_by(RECORD_BYTES + TAG_BYTES);
        for (number, from) in (number..).zip(sizes) {
            let end = bytes.len().min(from + RECORD_BYTES + TAG_BYTES);
            let Some((record, tag)) = bytes[from..end].split_last_chunk_mut::<TAG_BYTES>() else {
                return false;
            };
            if !self.seal.open(number, record, *tag) {
                return false;
            }
            let length = record.len();
            bytes.copy_within(from..from + length, to);
            to += length;
        }
        bytes.truncate(to);
        true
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
        path: Arc<Path>,
        records: SealedRecords,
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
        let (scratch, path, records) = match &self.0 {
            Place::Memory { .. } => unreachable!("only segments in files are read"),
            Place::File {
                scratch,
                path,
                records,
            } => (scratch, Arc::clone(path), records.clone()),
        };
        // Whole records around the wanted bytes.
        let first = at / RECORD_BYTES * RECORD_BYTES;
        let end = at
            .checked_add(length)
            .filter(|end| *end <= records.length)
            .ok_or(SorterError::RunLimit)?;
        let last = end.next_multiple_of(RECORD_BYTES).min(records.length);
        let (skipped, on_disk) = (records.on_disk(first), records.on_disk(last));
        let charge = scratch.memory.reserve(on_disk - skipped)?;
        let working = scratch.memory.reserve_read_buffers(on_disk - skipped)?;
        let read = async move {
            let mut file = AsyncFile::open(&path).await?;
            let start = records.start + skipped as u64;
            if file.metadata().await?.len() < records.start + on_disk as u64 {
                return Err(SorterError::FileChanged(path.to_path_buf()));
            }
            file.seek(SeekFrom::Start(start)).await?;
            let mut bytes = vec![0; on_disk - skipped];
            file.read_exact(&mut bytes).await?;
            drop(working);
            let number = records.first + (first / RECORD_BYTES) as u64;
            if !records.open(number, &mut bytes) {
                return Err(SorterError::FileChanged(path.to_path_buf()));
            }
            Ok(ScratchBytes {
                bytes,
                wanted: at - first..end - first,
                charge,
            })
        };
        scratch.perform(read).await
    }
}

/// Bytes that were read from a [`ColumnScratch`].
#[derive(Debug)]
pub struct ScratchBytes {
    /// Whole records.
    bytes: Vec<u8>,
    wanted: std::ops::Range<usize>,
    #[allow(dead_code, reason = "held for its drop")]
    charge: MemoryCharge,
}
impl AsRef<[u8]> for ScratchBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[self.wanted.clone()]
    }
}
