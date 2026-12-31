//! Buffered run reader: one positioned read serves many decoded frames.

use std::io::SeekFrom;
use std::sync::Arc;

use async_fs_io::AsyncFile;
use serde::de::DeserializeOwned;
use tokio::sync::Semaphore;

use super::record::{
    Decrypted,
    OpenedRecords,
    RECORD_HEADER_BYTES,
};
use super::spilled::RowFile;
use super::writer::FRAME_HEADER_BYTES;
use crate::engine::budget::{
    LEAST_IO_CHUNK_BYTES,
    MemoryBudget,
};
use crate::engine::codec;
use crate::engine::operation::{
    IoScope,
    perform,
};
use crate::engine::row::RunRow;
use crate::error::SorterError;

pub(crate) struct RunReader<K, V> {
    fds: Arc<Semaphore>,
    file: RowFile,
    /// Where record `record` starts, the first that was not read.
    offset: u64,
    record: u64,
    /// Rows that were not returned.
    remaining: u64,
    chunk: Option<OpenedRecords>,
    /// Most bytes one read takes beyond a single frame.
    read_ahead: usize,
    budget: Arc<MemoryBudget>,
    io: Arc<IoScope>,
    marker: std::marker::PhantomData<(K, V)>,
}

impl<K: DeserializeOwned, V: DeserializeOwned> RunReader<K, V> {
    /// Read `file` from its start. Opening does no I/O.
    pub(crate) fn open(
        file: RowFile,
        fds: Arc<Semaphore>,
        budget: Arc<MemoryBudget>,
        io: Arc<IoScope>,
    ) -> Self {
        Self {
            fds,
            offset: 0,
            record: 0,
            remaining: file.rows,
            file,
            chunk: None,
            read_ahead: usize::MAX,
            budget,
            io,
            marker: std::marker::PhantomData,
        }
    }

    /// Start at record `record`, which is at `offset`, with `rows` rows to go.
    pub(crate) fn starting_at(mut self, offset: u64, record: u64, rows: u64) -> Self {
        (self.offset, self.record, self.remaining) = (offset, record, rows);
        self
    }

    /// Limit each read to `bytes`, or to one frame if that is longer.
    pub(crate) fn with_read_ahead(mut self, bytes: usize) -> Self {
        self.read_ahead = bytes;
        self
    }

    /// Where the first record starts that was not read.
    pub(crate) fn offset(&self) -> u64 {
        self.offset
    }

    pub(crate) async fn next_row(&mut self) -> Result<Option<RunRow<K, V>>, SorterError> {
        if self.remaining == 0 {
            self.chunk = None;
            return Ok(None);
        }
        if self.chunk.is_none() {
            self.chunk = Some(self.next_records().await?);
        }
        let frames = self.chunk.as_ref().expect("opened records").available();
        let header = frames
            .first_chunk::<FRAME_HEADER_BYTES>()
            .ok_or_else(|| self.changed())?;
        let len = usize::try_from(u32::from_le_bytes(
            header[..4].try_into().expect("u32 length"),
        ))
        .map_err(|_| SorterError::RunLimit)?;
        let retained_bytes = usize::try_from(u64::from_le_bytes(
            header[4..FRAME_HEADER_BYTES]
                .try_into()
                .expect("u64 weight"),
        ))
        .map_err(|_| SorterError::RunLimit)?;
        let row_inline = std::mem::size_of::<RunRow<K, V>>();
        let row_charge = self.budget.reserve(retained_bytes.max(row_inline))?;
        let frame = FRAME_HEADER_BYTES
            .checked_add(len)
            .ok_or(SorterError::RunLimit)?;
        let encoded = frames
            .get(FRAME_HEADER_BYTES..frame)
            .ok_or_else(|| self.changed())?;
        let mut row: RunRow<K, V> = codec::decode(encoded).map_err(|error| {
            SorterError::Decode(format!("{error} (run {})", self.file.path.display()))
        })?;
        let chunk = self.chunk.as_mut().expect("opened records");
        chunk.consume(frame);
        self.remaining -= 1;
        let emptied = chunk.available().is_empty();
        if emptied {
            self.chunk = None;
        }
        // The last row ends the last record, and no other row does.
        if self.remaining == 0 && !(emptied && self.record == self.file.records) {
            return Err(self.changed());
        }
        row.retained_bytes = retained_bytes;
        row.charge = Some(row_charge);
        Ok(Some(row))
    }

    fn changed(&self) -> SorterError {
        SorterError::FileChanged(self.file.path.clone())
    }

    /// Read and decrypt the next records, as many as one read takes.
    async fn next_records(&mut self) -> Result<OpenedRecords, SorterError> {
        let mut needed = RECORD_HEADER_BYTES;
        loop {
            let mut chunk = self.fill(needed).await?;
            match chunk.decrypt(&self.file.seal, self.record, &self.file.path)? {
                Decrypted::Records { on_disk, records } => {
                    let on_disk = u64::try_from(on_disk).map_err(|_| SorterError::RunLimit)?;
                    self.offset = self
                        .offset
                        .checked_add(on_disk)
                        .ok_or(SorterError::RunLimit)?;
                    self.record += records;
                    return Ok(chunk);
                }
                Decrypted::NeedsBytes(whole) if whole > needed => needed = whole,
                Decrypted::NeedsBytes(_) => return Err(self.changed()),
            }
        }
    }

    /// Read at least `needed` bytes, which start with a record.
    async fn fill(&mut self, needed: usize) -> Result<OpenedRecords, SorterError> {
        // A single remaining row (replay checkpoints) reads exactly; merge
        // and replay-to-end readers read ahead by a budget-sized chunk.
        let target = if self.remaining > 1 {
            self.budget
                .io_chunk_bytes(needed)
                .min(self.read_ahead.max(needed))
        } else {
            needed
        };
        // The chunk stays charged while frames decode from it; Tokio's
        // private file-buffer copies exist only during the read itself.
        let extra = self
            .budget
            .reserve_extra(target)
            .and_then(|charge| Ok((charge, self.budget.reserve_read_buffers_extra(target)?)));
        let (target, charge, transient) = if let Ok((charge, transient)) = extra {
            (target, charge, transient)
        } else {
            let target = target.min(needed.max(LEAST_IO_CHUNK_BYTES));
            let charge = self.budget.reserve(target)?;
            (target, charge, self.budget.reserve_read_buffers(target)?)
        };
        let path = self.file.path.clone();
        let offset = self.offset;
        let bytes = perform(
            Arc::clone(&self.fds),
            Arc::clone(&self.io),
            Arc::clone(&self.budget),
            path.capacity(),
            async move {
                let _transient = transient;
                let mut file = AsyncFile::open(&path).await?;
                let on_disk = file.metadata().await?.len().saturating_sub(offset);
                let size = usize::try_from(on_disk).map_or(target, |on_disk| on_disk.min(target));
                if size < needed {
                    return Err(SorterError::FileChanged(path));
                }
                file.seek(SeekFrom::Start(offset)).await?;
                let mut bytes = vec![0; size];
                file.read_exact(&mut bytes).await?;
                Ok(bytes)
            },
        )
        .await?;
        self.io.work().read(bytes.len());
        Ok(OpenedRecords::new(bytes, charge))
    }
}
