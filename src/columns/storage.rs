//! Where the encoded rows of runs are kept.

use std::error::Error;
use std::sync::Arc;

use crate::error::SorterError;

/// Keeps the encoded rows of [`crate::ColumnRun`]s.
///
/// [`crate::ColumnScratch`] is the one that sessions use by default. A program
/// that keeps other data beside its runs can account for both in one place with
/// a storage of its own: it decides for every segment whether that stays in
/// memory, and its errors reach the caller unchanged. Such a storage gets the
/// rows as plain bytes: if it writes them to files, it encrypts them itself.
pub trait ColumnStorage: Send + Sync + Sized + 'static {
    /// A failure to keep or read rows. Malformed rows and lost tasks are
    /// reported as [`SorterError`].
    type Error: Error + From<SorterError> + Send + Sync + 'static;
    /// Appends the segments of one run.
    type Writer: ColumnWriter<Segment = Self::Segment, Error = Self::Error>;
    /// Some neighbouring encoded blocks of a run.
    type Segment: ColumnSegment<Error = Self::Error>;
    /// Holds working memory until it is dropped.
    type Charge: Send + Sync + 'static;

    /// Start the segments of one more run, or of a part of one.
    fn writer(self: &Arc<Self>) -> Self::Writer;

    /// Count `bytes` of working memory: rows that wait to be sorted or written,
    /// and the buffers of a cursor.
    ///
    /// # Errors
    /// Returns an error if there is no room for them.
    fn charge(self: &Arc<Self>, bytes: usize) -> Result<Self::Charge, Self::Error>;

    /// Encoded bytes to collect before they are written together.
    fn segment_bytes(&self) -> usize {
        512 * 1024
    }

    /// Encoded bytes to read together when neighbouring rows are read.
    fn read_bytes(&self) -> usize {
        256 * 1024
    }

    /// How many cursors that take `bytes` each may be open in one merge. The
    /// plan of the sort allows up to 64, whatever other sorts do. A storage
    /// that keeps a file open for each cursor has to allow fewer.
    fn cursors(&self, bytes: usize) -> usize {
        let _ = bytes;
        usize::MAX
    }
}

/// Appends segments that belong together, one after another.
pub trait ColumnWriter: Send + 'static {
    /// What becomes of the bytes.
    type Segment: ColumnSegment<Error = Self::Error>;
    /// A failure to keep the bytes.
    type Error: Send;

    /// Keep these bytes for as long as the segment lives.
    fn write(
        &mut self,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<Self::Segment, Self::Error>> + Send;
}

/// Bytes that a [`ColumnWriter`] keeps.
pub trait ColumnSegment: Send + Sync + 'static {
    /// Bytes that were read.
    type Bytes: AsRef<[u8]> + Send + Sync + 'static;
    /// A failure to read the bytes.
    type Error: Send;

    /// All bytes, if they are in memory. The answer never changes.
    fn memory(&self) -> Option<&[u8]>;

    /// Read `length` bytes from position `at`. Only called for a segment that
    /// is not in memory.
    fn read(
        &self,
        at: usize,
        length: usize,
    ) -> impl Future<Output = Result<Self::Bytes, Self::Error>> + Send;
}
