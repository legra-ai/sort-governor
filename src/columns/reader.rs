//! Encoded blocks of one run, read ahead when neighbours are wanted.

use std::ops::Range;

use tokio::task::JoinHandle;

use crate::columns::row::ColumnRow;
use crate::columns::run::ColumnRun;
use crate::columns::storage::{
    ColumnSegment,
    ColumnStorage,
};
use crate::error::SorterError;

/// Neighbouring blocks of one segment that one read fetched.
struct Fetched<S: ColumnStorage> {
    blocks: Range<usize>,
    /// Where the first of them starts in the segment.
    start: usize,
    bytes: <S::Segment as ColumnSegment>::Bytes,
}
type Ahead<S> = JoinHandle<Result<Fetched<S>, <S as ColumnStorage>::Error>>;

/// Gets the bytes of blocks, from memory or with as few reads as is sensible.
///
/// A read for one block fetches only that block. When the next one follows, the
/// reads grow, and the one after is started before it is needed.
pub(super) struct BlockReader<R, const N: usize, S: ColumnStorage> {
    pub(super) run: ColumnRun<R, N, S>,
    fetched: Option<Fetched<S>>,
    ahead: Option<Ahead<S>>,
}
impl<R: ColumnRow<N>, const N: usize, S: ColumnStorage> BlockReader<R, N, S> {
    pub(super) const fn new(run: ColumnRun<R, N, S>) -> Self {
        Self {
            run,
            fetched: None,
            ahead: None,
        }
    }

    /// Make the bytes of the first of `blocks` available; the others are likely
    /// to be wanted next.
    pub(super) async fn load(&mut self, blocks: Range<usize>) -> Result<(), S::Error> {
        let parts = &self.run.0;
        let index = blocks.start;
        let segment = parts.blocks[index].segment;
        if parts.segments[segment as usize].memory().is_some() || self.has(index) {
            return Ok(());
        }
        let follows = self.fetched.as_ref().is_some_and(|f| f.blocks.end == index);
        let mut ready = None;
        // The handle stays in place while it is awaited, so that a cancelled
        // call does not lose it.
        if let Some(ahead) = &mut self.ahead {
            let read = ahead.await;
            self.ahead = None;
            let read = read.map_err(|error| SorterError::Worker(error.to_string()))?;
            ready = Some(read?).filter(|fetched| fetched.blocks.contains(&index));
        }
        let fetched = match ready {
            Some(fetched) => fetched,
            None => Self::fetch(self.run.clone(), blocks.clone()).await?,
        };
        let next = fetched.blocks.end;
        if follows && next < blocks.end {
            let segment = parts.blocks[next].segment;
            if parts.segments[segment as usize].memory().is_none() {
                let read = Self::fetch(self.run.clone(), next..blocks.end);
                self.ahead = Some(tokio::spawn(read));
            }
        }
        self.fetched = Some(fetched);
        Ok(())
    }

    fn has(&self, block: usize) -> bool {
        let fetched = self.fetched.as_ref();
        fetched.is_some_and(|fetched| fetched.blocks.contains(&block))
    }

    /// The bytes of a block that [`Self::load`] made available.
    pub(super) fn bytes(&self, index: usize) -> &[u8] {
        let parts = &self.run.0;
        let block = &parts.blocks[index];
        let (at, length) = (block.at as usize, block.bytes as usize);
        if let Some(bytes) = parts.segments[block.segment as usize].memory() {
            return bytes.get(at..at + length).unwrap_or_default();
        }
        let Some(fetched) = self.fetched.as_ref().filter(|_| self.has(index)) else {
            return &[];
        };
        let at = at - fetched.start;
        // A storage that returns fewer bytes gives a malformed block.
        let bytes = fetched.bytes.as_ref();
        bytes.get(at..at + length).unwrap_or_default()
    }

    /// Read the first of some blocks, and as many others as one read takes.
    async fn fetch(run: ColumnRun<R, N, S>, blocks: Range<usize>) -> Result<Fetched<S>, S::Error> {
        let parts = &run.0;
        let first = &parts.blocks[blocks.start];
        let start = first.at as usize;
        let most = parts.storage.read_bytes().max(first.bytes as usize);
        let near = parts.blocks[blocks.clone()].iter();
        let near = near
            .take_while(|block| block.segment == first.segment)
            .map(|block| (block.at + block.bytes) as usize - start)
            .take_while(|length| *length <= most);
        let (count, length) = near.fold((0, 0), |(count, _), length| (count + 1, length));
        let segment = &parts.segments[first.segment as usize];
        Ok(Fetched {
            blocks: blocks.start..blocks.start + count,
            start,
            bytes: segment.read(start, length).await?,
        })
    }
}
impl<R, const N: usize, S: ColumnStorage> Drop for BlockReader<R, N, S> {
    fn drop(&mut self) {
        if let Some(ahead) = &self.ahead {
            ahead.abort();
        }
    }
}
