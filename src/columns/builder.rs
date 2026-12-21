//! Encoding sorted rows as a run.

use std::sync::Arc;

use crate::columns::block::{
    BLOCK_ROWS,
    Encoder,
};
use crate::columns::row::ColumnRow;
use crate::columns::run::{
    Block,
    Parts,
};
use crate::columns::storage::{
    ColumnStorage,
    ColumnWriter,
};
use crate::error::SorterError;

/// Encodes sorted rows and hands them to the storage, one segment at a time.
pub(super) struct RunBuilder<R, const N: usize, S: ColumnStorage> {
    writer: S::Writer,
    encoder: Encoder<N>,
    // bounded: less than one block of rows.
    waiting: Vec<R>,
    // bounded: a segment and one block.
    encoded: Vec<u8>,
    segment_bytes: usize,
    parts: Parts<R, S>,
    charge: Option<S::Charge>,
}
impl<R: ColumnRow<N>, const N: usize, S: ColumnStorage> RunBuilder<R, N, S> {
    pub(super) fn new(storage: &Arc<S>) -> Self {
        Self {
            writer: storage.writer(),
            encoder: Encoder::new(),
            waiting: Vec::new(),
            encoded: Vec::new(),
            segment_bytes: storage.segment_bytes(),
            parts: Parts::new(Arc::clone(storage)),
            charge: None,
        }
    }

    /// Bytes that a builder takes at most, for segments of a size.
    pub(super) const fn bytes(segment_bytes: usize) -> usize {
        // The buffer for encoded blocks grows by doubling.
        BLOCK_ROWS * size_of::<R>() + Encoder::<N>::BYTES + 2 * segment_bytes
    }

    /// Append rows that are not smaller than the ones before.
    pub(super) async fn extend(&mut self, mut rows: &[R]) -> Result<(), S::Error> {
        if self.charge.is_none() && !rows.is_empty() {
            let bytes = Self::bytes(self.segment_bytes);
            self.charge = Some(self.parts.storage.charge(bytes)?);
        }
        if !self.waiting.is_empty() {
            let missing = (BLOCK_ROWS - self.waiting.len()).min(rows.len());
            self.waiting.extend_from_slice(&rows[..missing]);
            rows = &rows[missing..];
            if self.waiting.len() < BLOCK_ROWS {
                return Ok(());
            }
            let mut block = std::mem::take(&mut self.waiting);
            self.block(&block).await?;
            block.clear();
            self.waiting = block;
        }
        let mut blocks = rows.chunks_exact(BLOCK_ROWS);
        for block in &mut blocks {
            self.block(block).await?;
        }
        self.waiting.extend_from_slice(blocks.remainder());
        Ok(())
    }

    async fn block(&mut self, rows: &[R]) -> Result<(), S::Error> {
        let limit = |n: usize| u32::try_from(n).map_err(|_| SorterError::RunLimit);
        let at = self.encoded.len();
        self.encoder.encode(rows, &mut self.encoded);
        self.parts.blocks.push(Block {
            first: rows[0],
            rows: limit(rows.len())?,
            segment: limit(self.parts.segments.len())?,
            at: limit(at)?,
            bytes: limit(self.encoded.len() - at)?,
        });
        self.parts.rows += rows.len() as u64;
        if self.encoded.len() >= self.segment_bytes {
            self.put_away().await?;
        }
        // Lets other tasks run, and a cancelled one stop.
        tokio::task::consume_budget().await;
        Ok(())
    }

    async fn put_away(&mut self) -> Result<(), S::Error> {
        if self.encoded.is_empty() {
            return Ok(());
        }
        let encoded = std::mem::take(&mut self.encoded);
        let segment = self.writer.write(encoded).await?;
        self.parts.segments.push(segment);
        Ok(())
    }

    pub(super) async fn finish(mut self) -> Result<Parts<R, S>, S::Error> {
        let rest = std::mem::take(&mut self.waiting);
        if !rest.is_empty() {
            self.block(&rest).await?;
        }
        self.put_away().await?;
        self.parts.blocks.shrink_to_fit();
        self.parts.segments.shrink_to_fit();
        Ok(self.parts)
    }
}
