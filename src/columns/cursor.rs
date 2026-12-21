//! Reading the rows of a run in order, from any row on.

use std::ops::{
    Bound,
    RangeBounds,
};

use crate::columns::block::{
    BLOCK_ROWS,
    Directory,
};
use crate::columns::reader::BlockReader;
use crate::columns::row::ColumnRow;
use crate::columns::run::{
    Bounds,
    ColumnRun,
    is_before,
    is_within,
};
use crate::columns::scratch::ColumnScratch;
use crate::columns::storage::ColumnStorage;
use crate::error::SorterError;

/// The block that is being read.
#[derive(Clone, Copy)]
struct Open {
    block: usize,
    /// The next group to unpack.
    group: usize,
}

/// Reads the rows of a [`ColumnRun`] in order.
///
/// Only the groups of 128 rows that are asked for are unpacked. A series of
/// ascending [`Self::seek`]s therefore costs little more than the rows that it
/// finds, and passes over the blocks in between without reading them. The rows
/// are unpacked in larger parts when many are read one after another.
///
/// An error or a cancelled call does not lose rows: the call can be repeated.
pub struct ColumnCursor<R, const N: usize, S: ColumnStorage = ColumnScratch> {
    reader: BlockReader<R, N, S>,
    directory: Directory<N>,
    open: Option<Open>,
    /// The block after the open one.
    next: usize,
    /// Groups to unpack at once.
    step: usize,
    /// Where to continue before the next rows are read.
    start: Option<Bound<R>>,
    end: Bound<R>,
    /// Whether a seek asked for these rows, so that more may not be wanted.
    probing: bool,
    // bounded: one block.
    rows: Vec<R>,
    consumed: usize,
    /// The rows after these are not in the range.
    known: usize,
    charge: Option<S::Charge>,
}
impl<R, const N: usize, S: ColumnStorage> std::fmt::Debug for ColumnCursor<R, N, S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ColumnCursor")
            .field("block", &self.next)
            .field("rows", &(self.known - self.consumed))
            .finish_non_exhaustive()
    }
}
impl<R: ColumnRow<N>, const N: usize, S: ColumnStorage> ColumnCursor<R, N, S> {
    /// Bytes that a cursor takes at most, without the encoded ones.
    pub(super) const BYTES: usize = BLOCK_ROWS * size_of::<R>() + Directory::<N>::BYTES;

    pub(super) fn new(run: ColumnRun<R, N, S>, (start, end): Bounds<R>) -> Self {
        Self {
            reader: BlockReader::new(run),
            directory: Directory::new(),
            open: None,
            next: 0,
            step: 1,
            start: Some(start),
            end,
            probing: false,
            rows: Vec::new(),
            consumed: 0,
            known: 0,
            charge: None,
        }
    }

    /// Read another range of the same run. Rows and blocks at hand are used
    /// again, so this is cheaper than a new cursor, most of all for a range
    /// near the last one.
    pub fn restart(&mut self, range: impl RangeBounds<R>) {
        let (start, end) = (range.start_bound().cloned(), range.end_bound().cloned());
        let kept = |rows: &[R]| {
            let starts_before = rows.first().is_some_and(|row| is_before(&start, row));
            starts_before && rows.last().is_some_and(|row| !is_before(&start, row))
        };
        self.end = end;
        if kept(&self.rows) {
            self.start = None;
            self.consumed = self.rows.partition_point(|row| is_before(&start, row));
            self.known = self.rows.partition_point(|row| is_within(&end, row));
            self.known = self.known.max(self.consumed);
        } else {
            self.rows.clear();
            (self.consumed, self.known) = (0, 0);
            self.start = Some(start);
        }
    }

    /// The next rows, or `None` at the end. They stay the next ones until
    /// [`Self::consume`] passes them.
    ///
    /// # Errors
    /// Returns an error if a block cannot be read or is malformed.
    pub async fn fill(&mut self) -> Result<Option<&[R]>, S::Error> {
        if let Some(start) = self.start {
            self.find(start, false).await?;
            // Rows before the start are in at most the first group and, if that
            // ends before it, no other.
            if self.unpack().await? {
                let before = self.rows.partition_point(|row| is_before(&start, row));
                self.consumed = before.min(self.known);
            }
            self.start = None;
        }
        while self.consumed == self.known {
            if !self.unpack().await? {
                return Ok(None);
            }
        }
        Ok(Some(self.rest()))
    }

    /// Pass some of the rows that [`Self::fill`] returned.
    ///
    /// # Panics
    /// Panics if it returned fewer rows.
    pub fn consume(&mut self, rows: usize) {
        assert!(rows <= self.rest().len(), "only known rows are consumed");
        self.consumed += rows;
    }

    /// The next rows, or `None` at the end, and pass them.
    ///
    /// # Errors
    /// Returns an error if a block cannot be read or is malformed.
    pub async fn next(&mut self) -> Result<Option<&[R]>, S::Error> {
        if self.fill().await?.is_none() {
            return Ok(None);
        }
        let start = std::mem::replace(&mut self.consumed, self.known);
        Ok(Some(&self.rows[start..self.known]))
    }

    /// Move forward to the first row that is not smaller than `row`, and return
    /// it and rows that follow, as [`Self::fill`] does. `None` if there is
    /// none. A row that was passed before is not found again.
    ///
    /// # Errors
    /// Returns an error if a block cannot be read or is malformed.
    pub async fn seek(&mut self, row: &R) -> Result<Option<&[R]>, S::Error> {
        let wanted = Bound::Included(*row);
        if let Some(start) = &self.start {
            if !is_before(start, row) {
                self.start = Some(wanted);
            }
        } else if self.rest().last().is_none_or(|last| last < row) {
            if self.known < self.rows.len() {
                // The range ends in these rows.
                self.consumed = self.known;
                return Ok(None);
            }
            self.find(wanted, true).await?;
        }
        loop {
            let Some(rest) = self.fill().await? else {
                return Ok(None);
            };
            // The wanted row is usually near.
            let near = rest.iter().take(4).position(|known| known >= row);
            let skipped = near.unwrap_or_else(|| rest.partition_point(|known| known < row));
            self.consumed += skipped;
            if self.consumed < self.known {
                return Ok(Some(self.rest()));
            }
        }
    }

    /// The rows that were read and not consumed.
    #[must_use]
    pub fn rest(&self) -> &[R] {
        &self.rows[self.consumed..self.known]
    }

    /// Point at the group that can have the first row from `start` on, and
    /// leave the known rows behind. Groups that were passed are not looked
    /// at again if the cursor only moves `forward`.
    async fn find(&mut self, start: Bound<R>, forward: bool) -> Result<(), S::Error> {
        let from = if forward {
            self.next.saturating_sub(1)
        } else {
            0
        };
        let blocks = &self.reader.run.0.blocks[from..];
        // Near blocks are the usual case for a series of seeks.
        let mut step = 1;
        while step < blocks.len() && is_before(&start, &blocks[step].first) {
            step *= 2;
        }
        let near = &blocks[..blocks.len().min(step + 1)];
        let after = near.partition_point(|block| is_before(&start, &block.first));
        let block = from + after.saturating_sub(1);
        if block == self.reader.run.0.blocks.len() {
            self.pass(None);
            self.next = block;
            return Ok(());
        }
        let known = self.open.filter(|open| open.block == block);
        let passed = known.filter(|_| forward).map_or(0, |open| open.group);
        if known.is_none() {
            self.probing = !matches!(start, Bound::Unbounded);
            self.open(block).await?;
        }
        if passed == self.directory.groups() {
            self.pass(Some(Open {
                block,
                group: passed,
            }));
            return Ok(());
        }
        let bytes = self.reader.bytes(block);
        let before = |row: &R| is_before(&start, row);
        let group = self.directory.find(bytes, passed, before);
        let group = group.map_err(SorterError::from)?;
        self.pass(Some(Open { block, group }));
        self.step = 1;
        Ok(())
    }

    fn pass(&mut self, open: Option<Open>) {
        self.open = open;
        self.rows.clear();
        (self.consumed, self.known) = (0, 0);
    }

    /// Read the directory of a block.
    async fn open(&mut self, block: usize) -> Result<(), S::Error> {
        self.open = None;
        let run = &self.reader.run;
        if self.charge.is_none() {
            self.charge = Some(run.0.storage.charge(Self::BYTES)?);
        }
        let end = if self.probing {
            block + 1
        } else {
            let end = run
                .0
                .blocks
                .partition_point(|b| is_within(&self.end, &b.first));
            end.max(block + 1)
        };
        self.reader.load(block..end).await?;
        let bytes = self.reader.bytes(block);
        self.directory.open(bytes).map_err(SorterError::from)?;
        self.open = Some(Open { block, group: 0 });
        self.next = block + 1;
        Ok(())
    }

    /// Unpack the next groups. `false` at the end of the range.
    async fn unpack(&mut self) -> Result<bool, S::Error> {
        if self.known < self.rows.len() {
            return Ok(false);
        }
        let open = match self.open {
            Some(open) if open.group < self.directory.groups() => open,
            _ => {
                let blocks = &self.reader.run.0.blocks;
                let next = blocks.get(self.next);
                if !next.is_some_and(|block| is_within(&self.end, &block.first)) {
                    return Ok(false);
                }
                // Many rows are read in a row after all.
                self.probing = self.probing && self.step == 1;
                self.open(self.next).await?;
                let block = self.next - 1;
                Open { block, group: 0 }
            }
        };
        let end = self.directory.groups().min(open.group + self.step);
        self.step = (2 * self.step).min(BLOCK_ROWS / super::block::GROUP_ROWS);
        self.rows.clear();
        (self.consumed, self.known) = (0, 0);
        let bytes = self.reader.bytes(open.block);
        for group in open.group..end {
            let unpacked = self.directory.unpack(bytes, group, &mut self.rows);
            if let Err(error) = unpacked {
                self.rows.clear();
                return Err(SorterError::from(error).into());
            }
        }
        self.open = Some(Open { group: end, ..open });
        self.known = match self.rows.last() {
            Some(last) if !is_within(&self.end, last) => {
                self.rows.partition_point(|row| is_within(&self.end, row))
            }
            _ => self.rows.len(),
        };
        // Lets other tasks run, and a cancelled one stop.
        tokio::task::consume_budget().await;
        Ok(true)
    }
}
