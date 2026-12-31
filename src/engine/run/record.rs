//! Records of whole rows: u32 length, encrypted frames, authentication tag.

use std::path::Path;
use std::sync::Arc;

use serde::Serialize;

use super::writer::FRAME_HEADER_BYTES;
use crate::engine::budget::{
    LEAST_IO_CHUNK_BYTES,
    MemoryBudget,
    MemoryCharge,
};
use crate::engine::codec;
use crate::engine::seal::{
    FileSeal,
    RECORD_BYTES,
    TAG_BYTES,
};
use crate::error::SorterError;

/// Leading u32 length of the encrypted bytes. It is authenticated too.
pub(super) const RECORD_HEADER_BYTES: usize = 4;

/// Bytes that a record takes beside its frames.
pub(super) const RECORD_OVERHEAD_BYTES: usize = RECORD_HEADER_BYTES + TAG_BYTES;

/// Longest record that a row with a frame of `frame` bytes can be part of.
pub(crate) const fn longest_record(frame: usize) -> usize {
    frame.saturating_add(RECORD_BYTES + RECORD_OVERHEAD_BYTES)
}

/// Records awaiting one append, with the charge for their capacity. While a
/// record is open there is room for its tag.
pub(super) struct PendingChunk {
    bytes: Vec<u8>,
    /// Where the open record starts.
    open: Option<usize>,
    _charge: MemoryCharge,
}

impl PendingChunk {
    /// A chunk with room for at least one frame of `frame` bytes.
    pub(super) fn try_new(budget: &Arc<MemoryBudget>, frame: usize) -> Result<Self, SorterError> {
        let least = frame
            .checked_add(RECORD_OVERHEAD_BYTES)
            .ok_or(SorterError::RunLimit)?;
        let wanted = budget.io_chunk_bytes(least);
        // bounded: the chunk, and the copy that Tokio's file buffer makes of it
        // at each write. Both are charged now, so that no write is refused.
        let extra = budget.reserve_extra(wanted.saturating_mul(2));
        let (capacity, charge) = if let Ok(charge) = extra {
            (wanted, charge)
        } else {
            let capacity = wanted.min(least.max(LEAST_IO_CHUNK_BYTES));
            (capacity, budget.reserve(capacity.saturating_mul(2))?)
        };
        let bytes = Vec::with_capacity(capacity);
        assert_eq!(bytes.capacity(), capacity, "exact chunk reservation");
        Ok(Self {
            bytes,
            open: None,
            _charge: charge,
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Encode one frame in place and return its length. `None` (chunk
    /// unchanged) when it does not fit the remaining charged capacity.
    pub(super) fn append<T: Serialize>(
        &mut self,
        row: &T,
        weight: u64,
    ) -> Result<Option<usize>, SorterError> {
        let before = self.bytes.len();
        let start = match self.open {
            Some(_) => before,
            None => before + RECORD_HEADER_BYTES,
        };
        let body = start + FRAME_HEADER_BYTES;
        if self.bytes.capacity() < body {
            return Ok(None);
        }
        self.bytes.resize(body, 0);
        let fits = codec::encode_into(row, &mut self.bytes)
            .map(|fits| fits && self.bytes.capacity() - self.bytes.len() >= TAG_BYTES);
        if !matches!(fits, Ok(true)) {
            self.bytes.truncate(before);
            return fits.map(|_| None);
        }
        let len = u32::try_from(self.bytes.len() - body)
            .map_err(|error| SorterError::Encode(error.to_string()))?;
        self.bytes[start..start + 4].copy_from_slice(&len.to_le_bytes());
        self.bytes[start + 4..body].copy_from_slice(&weight.to_le_bytes());
        self.open.get_or_insert(before);
        Ok(Some(self.bytes.len() - start))
    }

    /// Whether the open record has enough rows.
    pub(super) fn is_record_full(&self) -> bool {
        self.open
            .is_some_and(|start| self.bytes.len() - start >= RECORD_HEADER_BYTES + RECORD_BYTES)
    }

    /// Encrypt the open record, if there is one, as the next of its file.
    pub(super) fn close_record(
        &mut self,
        seal: &FileSeal,
        records: &mut u64,
    ) -> Result<(), SorterError> {
        let Some(start) = self.open.take() else {
            return Ok(());
        };
        let number = *records;
        *records = number.checked_add(1).ok_or(SorterError::RunLimit)?;
        let body = start + RECORD_HEADER_BYTES;
        let length = u32::try_from(self.bytes.len() - body).map_err(|_| SorterError::RunLimit)?;
        self.bytes[start..body].copy_from_slice(&length.to_le_bytes());
        let tag = seal.seal(number, &mut self.bytes[body..])?;
        self.bytes.extend_from_slice(&tag);
        Ok(())
    }

    /// The encrypted records.
    pub(super) fn sealed(&self) -> &[u8] {
        assert!(self.open.is_none(), "only encrypted records are written");
        &self.bytes
    }
}

/// What [`OpenedRecords::decrypt`] found at the start of a chunk.
pub(super) enum Decrypted {
    /// Whole records, which took `on_disk` bytes of the file.
    Records { on_disk: usize, records: u64 },
    /// The first record is longer than the chunk: read this many bytes.
    NeedsBytes(usize),
}

/// Bytes read from a file, starting at a record; then the frames in them.
pub(super) struct OpenedRecords {
    bytes: Vec<u8>,
    consumed: usize,
    _charge: MemoryCharge,
}

impl OpenedRecords {
    pub(super) fn new(bytes: Vec<u8>, charge: MemoryCharge) -> Self {
        Self {
            bytes,
            consumed: 0,
            _charge: charge,
        }
    }

    /// Decrypt every whole record in place, the first of which is `number`,
    /// and keep only their frames.
    pub(super) fn decrypt(
        &mut self,
        seal: &FileSeal,
        number: u64,
        path: &Path,
    ) -> Result<Decrypted, SorterError> {
        let changed = || SorterError::FileChanged(path.to_path_buf());
        let (mut from, mut to, mut records) = (0, 0, 0);
        while let Some(header) = self.bytes[from..].first_chunk::<RECORD_HEADER_BYTES>() {
            let length =
                usize::try_from(u32::from_le_bytes(*header)).map_err(|_| SorterError::RunLimit)?;
            let whole = length
                .checked_add(RECORD_OVERHEAD_BYTES)
                .ok_or(SorterError::RunLimit)?;
            if self.bytes.len() - from < whole {
                if records == 0 {
                    return Ok(Decrypted::NeedsBytes(whole));
                }
                break;
            }
            let record = &mut self.bytes[from + RECORD_HEADER_BYTES..from + whole];
            let (body, tag) = record.split_last_chunk_mut::<TAG_BYTES>().expect("a tag");
            let number = number.checked_add(records).ok_or(SorterError::RunLimit)?;
            if !seal.open(number, body, *tag) {
                return Err(changed());
            }
            let body = from + RECORD_HEADER_BYTES;
            self.bytes.copy_within(body..body + length, to);
            to += length;
            from += whole;
            records += 1;
        }
        if records == 0 {
            return Err(changed());
        }
        self.bytes.truncate(to);
        Ok(Decrypted::Records {
            on_disk: from,
            records,
        })
    }

    /// Frames that were not consumed.
    pub(super) fn available(&self) -> &[u8] {
        &self.bytes[self.consumed..]
    }

    pub(super) fn consume(&mut self, bytes: usize) {
        self.consumed += bytes;
    }
}
