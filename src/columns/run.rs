//! Immutable sorted runs.

use std::ops::{
    Bound,
    RangeBounds,
};
use std::sync::Arc;

use crate::columns::cursor::ColumnCursor;
use crate::columns::row::ColumnRow;
use crate::columns::scratch::ColumnScratch;
use crate::columns::storage::{
    ColumnSegment,
    ColumnStorage,
};

/// The first and last wanted row.
pub(super) type Bounds<R> = (Bound<R>, Bound<R>);

/// Whether a row comes before the rows that start at a bound.
pub(super) fn is_before<R: Ord>(start: &Bound<R>, row: &R) -> bool {
    match start {
        Bound::Unbounded => false,
        Bound::Included(start) => row < start,
        Bound::Excluded(start) => row <= start,
    }
}
/// Whether a row comes no later than the rows that end at a bound.
pub(super) fn is_within<R: Ord>(end: &Bound<R>, row: &R) -> bool {
    match end {
        Bound::Unbounded => true,
        Bound::Included(end) => row <= end,
        Bound::Excluded(end) => row < end,
    }
}

/// One encoded block.
pub(super) struct Block<R> {
    pub(super) first: R,
    pub(super) rows: u32,
    pub(super) segment: u32,
    pub(super) at: u32,
    pub(super) bytes: u32,
}
pub(super) struct Parts<R, S: ColumnStorage> {
    pub(super) storage: Arc<S>,
    pub(super) segments: Vec<S::Segment>,
    // bounded: one small entry for each 4096 rows.
    pub(super) blocks: Vec<Block<R>>,
    pub(super) rows: u64,
}
impl<R, S: ColumnStorage> Parts<R, S> {
    pub(super) const fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            segments: Vec::new(),
            blocks: Vec::new(),
            rows: 0,
        }
    }

    /// Append blocks whose rows follow the ones here.
    pub(super) fn append(&mut self, other: Self) {
        let before = u32::try_from(self.segments.len()).expect("segments fit 32 bits");
        self.segments.extend(other.segments);
        let blocks = other.blocks.into_iter().map(|block| Block {
            segment: block.segment + before,
            ..block
        });
        self.blocks.extend(blocks);
        self.rows += other.rows;
    }
}

/// Sorted rows that never change. Clones share them.
///
/// The encoded rows are where the storage `S` of the sort put them. A run keeps
/// a small entry in memory for each 4096 rows, and nothing else.
pub struct ColumnRun<R, const N: usize, S: ColumnStorage = ColumnScratch>(
    pub(super) Arc<Parts<R, S>>,
);
impl<R, const N: usize, S: ColumnStorage> Clone for ColumnRun<R, N, S> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}
impl<R, const N: usize, S: ColumnStorage> std::fmt::Debug for ColumnRun<R, N, S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ColumnRun")
            .field("rows", &self.0.rows)
            .field("blocks", &self.0.blocks.len())
            .finish_non_exhaustive()
    }
}
impl<R: ColumnRow<N>, const N: usize, S: ColumnStorage> ColumnRun<R, N, S> {
    /// Bytes of memory that a run takes for each block of 4096 rows, whatever
    /// its storage does.
    pub const BLOCK_ENTRY_BYTES: usize = size_of::<Block<R>>();

    /// Rows of the run.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.0.rows
    }

    /// Whether there is no row.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.rows == 0
    }

    /// Bytes of the encoded rows.
    #[must_use]
    pub fn encoded_bytes(&self) -> u64 {
        self.0.blocks.iter().map(|b| u64::from(b.bytes)).sum()
    }

    /// Whether every encoded row is in memory.
    #[must_use]
    pub fn is_in_memory(&self) -> bool {
        self.0.segments.iter().all(|s| s.memory().is_some())
    }

    /// Whether both are the same run, and not only equal ones.
    #[must_use]
    pub fn is_same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// At most how many rows are in a range, without reading any.
    ///
    /// The answer counts whole blocks, so it is zero only for a range without
    /// rows, and exceeds the truth by less than two blocks.
    #[must_use]
    pub fn estimate(&self, range: impl RangeBounds<R>) -> u64 {
        let blocks = self.covering(&owned(&range));
        let blocks = self.0.blocks.get(blocks).unwrap_or_default();
        blocks.iter().map(|block| u64::from(block.rows)).sum()
    }

    /// Divide a range of rows into parts of about `rows` rows, for as many
    /// tasks. Together they have every row of the range once; a part can be
    /// empty.
    #[must_use]
    pub fn split(&self, range: impl RangeBounds<R>, rows: u64) -> Vec<(Bound<R>, Bound<R>)> {
        let (mut start, end) = owned(&range);
        // bounded: one for each part, and at most one for each block.
        let mut parts = Vec::new();
        let mut waiting = 0;
        for block in &self.0.blocks[self.covering(&(start, end))] {
            // Equal rows can go on in the next block; a part never ends in them.
            if waiting >= rows.max(1) {
                let later = match &start {
                    Bound::Unbounded => true,
                    Bound::Included(start) | Bound::Excluded(start) => *start < block.first,
                };
                if later {
                    parts.push((start, Bound::Excluded(block.first)));
                    start = Bound::Included(block.first);
                    waiting = 0;
                }
            }
            waiting += u64::from(block.rows);
        }
        parts.push((start, end));
        parts
    }

    /// Read every row in order.
    #[must_use]
    pub fn cursor(&self) -> ColumnCursor<R, N, S> {
        self.range(..)
    }

    /// Read the rows of a range in order. Nothing is read before the first call
    /// for rows.
    #[must_use]
    pub fn range(&self, range: impl RangeBounds<R>) -> ColumnCursor<R, N, S> {
        ColumnCursor::new(self.clone(), owned(&range))
    }

    /// The blocks that can have rows of a range.
    pub(super) fn covering(&self, (start, end): &Bounds<R>) -> std::ops::Range<usize> {
        let blocks = &self.0.blocks;
        let end = blocks.partition_point(|block| is_within(end, &block.first));
        let first = blocks.partition_point(|block| is_before(start, &block.first));
        // The rows of the last block that starts before the range can go on in it.
        first.saturating_sub(1).min(end)..end
    }

    /// The first rows of evenly spread blocks.
    pub(super) fn sample(&self, count: usize) -> impl Iterator<Item = R> + '_ {
        let step = self.0.blocks.len().div_ceil(count.max(1)).max(1);
        self.0.blocks.iter().step_by(step).map(|block| block.first)
    }
}

fn owned<R: Copy>(range: &impl RangeBounds<R>) -> Bounds<R> {
    (range.start_bound().cloned(), range.end_bound().cloned())
}
