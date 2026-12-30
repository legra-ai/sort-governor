//! Buffered run writer: frames are packed into one charged chunk per append.

use std::path::PathBuf;
use std::sync::Arc;

use async_fs_io::AsyncFile;
use serde::Serialize;
use tokio::sync::Semaphore;

use super::record::PendingChunk;
use super::spilled::RowFile;
use crate::engine::budget::MemoryBudget;
use crate::engine::codec;
use crate::engine::operation::{
    IoScope,
    perform,
};
use crate::engine::row::RunRow;
use crate::engine::seal::{
    FileKind,
    FileSeal,
};
use crate::error::SorterError;

/// Frame header: u32 encoded length then u64 retained weight.
pub(super) const FRAME_HEADER_BYTES: usize = 12;

pub(crate) struct RunWriter {
    fds: Arc<Semaphore>,
    path: PathBuf,
    seal: Arc<FileSeal>,
    rows: u64,
    records: u64,
    /// Whether everything so far reached the file. After a failed or cancelled
    /// write nobody knows what the file holds, so nothing may follow.
    intact: bool,
    pending: Option<PendingChunk>,
    heaviest_frame: usize,
    budget: Arc<MemoryBudget>,
    io: Arc<IoScope>,
}

impl RunWriter {
    /// Create the file, after its key.
    pub(crate) async fn create(
        path: PathBuf,
        kind: FileKind,
        fds: Arc<Semaphore>,
        budget: Arc<MemoryBudget>,
        io: Arc<IoScope>,
    ) -> Result<Self, SorterError> {
        let seal = FileSeal::try_new(kind, &budget)?;
        let output = path.clone();
        perform(
            Arc::clone(&fds),
            Arc::clone(&io),
            Arc::clone(&budget),
            output.capacity(),
            async move {
                AsyncFile::create(&output).await?;
                Ok(())
            },
        )
        .await?;
        Ok(Self {
            fds,
            path,
            seal,
            rows: 0,
            records: 0,
            intact: true,
            pending: None,
            heaviest_frame: 0,
            budget,
            io,
        })
    }

    /// Queue one frame. It reaches the file at the next chunk boundary,
    /// [`Self::flush`], or [`Self::finish`]. The row encodes straight into
    /// the charged chunk; only a row that overflows a fresh chunk is
    /// measured first to size a dedicated one.
    pub(crate) async fn write_row<K: Serialize, V: Serialize>(
        &mut self,
        row: &RunRow<K, V>,
    ) -> Result<(), SorterError> {
        let weight = u64::try_from(row.retained_bytes).map_err(|_| SorterError::RunLimit)?;
        for _ in 0..2 {
            if self.pending.is_none() {
                self.pending = Some(PendingChunk::try_new(&self.budget, FRAME_HEADER_BYTES + 1)?);
            }
            let chunk = self.pending.as_mut().expect("pending chunk");
            if let Some(frame) = chunk.append(row, weight)? {
                self.appended(frame)?;
                return Ok(());
            }
            if chunk.is_empty() {
                break;
            }
            self.flush().await?;
        }
        // The row exceeds a whole default chunk: size one exactly for it.
        let encoded = codec::encoded_len(row, &self.budget)?;
        let frame = FRAME_HEADER_BYTES
            .checked_add(encoded)
            .ok_or(SorterError::RunLimit)?;
        self.pending = None;
        let mut chunk = PendingChunk::try_new(&self.budget, frame)?;
        let Some(frame) = chunk.append(row, weight)? else {
            return Err(SorterError::Encode(
                "serialization changed between sizing and encoding".into(),
            ));
        };
        self.pending = Some(chunk);
        self.appended(frame)
    }

    fn appended(&mut self, frame: usize) -> Result<(), SorterError> {
        self.heaviest_frame = self.heaviest_frame.max(frame);
        self.rows = self.rows.checked_add(1).ok_or(SorterError::RunLimit)?;
        let chunk = self.pending.as_mut().expect("the chunk of this frame");
        if chunk.is_record_full() {
            chunk.close_record(&self.seal, &mut self.records)?;
        }
        Ok(())
    }

    /// The key of this file.
    pub(crate) fn seal(&self) -> &Arc<FileSeal> {
        &self.seal
    }

    /// Largest frame, header included, written to this run so far.
    pub(crate) fn heaviest_frame(&self) -> usize {
        self.heaviest_frame
    }

    /// Append every queued frame in one descriptor-scoped operation.
    pub(crate) async fn flush(&mut self) -> Result<(), SorterError> {
        if !self.intact {
            return Err(SorterError::SessionFailed);
        }
        let Some(mut chunk) = self.pending.take() else {
            return Ok(());
        };
        self.intact = false;
        chunk.close_record(&self.seal, &mut self.records)?;
        let written = chunk.sealed().len();
        // bounded: Tokio's file buffer copies at most one chunk per write.
        let copy = self.budget.reserve(written)?;
        let path = self.path.clone();
        perform(
            Arc::clone(&self.fds),
            Arc::clone(&self.io),
            Arc::clone(&self.budget),
            path.capacity(),
            async move {
                let _copy = copy;
                let mut file = AsyncFile::open_append(&path).await?;
                file.write_all(chunk.sealed()).await?;
                file.flush().await?;
                drop(chunk);
                Ok(())
            },
        )
        .await?;
        self.intact = true;
        self.io.work().wrote(written);
        Ok(())
    }

    /// Write what is left. Only the returned value can read the file.
    pub(crate) async fn finish(mut self) -> Result<RowFile, SorterError> {
        self.flush().await?;
        Ok(RowFile::new(self.path, self.seal, self.rows, self.records))
    }
}
