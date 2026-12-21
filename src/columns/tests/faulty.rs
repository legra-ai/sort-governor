//! A storage that fails when a test wants it to.

use std::sync::atomic::{
    AtomicBool,
    AtomicUsize,
    Ordering,
};
use std::sync::{
    Arc,
    Weak,
};

use crate::SorterError;
use crate::columns::{
    ColumnSegment,
    ColumnStorage,
    ColumnWriter,
};

#[derive(Debug, thiserror::Error)]
pub(super) enum FaultyError {
    #[error("no space left for segment {0}")]
    Full(usize),
    #[error("the segment cannot be read")]
    Unreadable,
    #[error(transparent)]
    Sorter(#[from] SorterError),
}

/// Keeps bytes outside of the runs, as a file would.
#[derive(Debug)]
pub(super) struct Faulty {
    /// How many segments fit.
    pub(super) room: usize,
    pub(super) unreadable: AtomicBool,
    /// Whether to return fewer bytes than asked for.
    pub(super) short: AtomicBool,
    /// Whether reads and writes wait for ever.
    pub(super) stuck: AtomicBool,
    pub(super) written: AtomicUsize,
    pub(super) kept: AtomicUsize,
    pub(super) charged: AtomicUsize,
    pub(super) reads: AtomicUsize,
    pub(super) read_bytes: AtomicUsize,
}
impl Faulty {
    pub(super) fn with_room(room: usize) -> Arc<Self> {
        Arc::new(Self {
            room,
            unreadable: AtomicBool::new(false),
            short: AtomicBool::new(false),
            stuck: AtomicBool::new(false),
            written: AtomicUsize::new(0),
            kept: AtomicUsize::new(0),
            charged: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
            read_bytes: AtomicUsize::new(0),
        })
    }

    async fn pass(&self) {
        while self.stuck.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        tokio::task::yield_now().await;
    }
}
impl ColumnStorage for Faulty {
    type Charge = Count;
    type Error = FaultyError;
    type Segment = Segment;
    type Writer = Writer;

    fn writer(self: &Arc<Self>) -> Writer {
        Writer(Arc::clone(self))
    }

    fn charge(self: &Arc<Self>, bytes: usize) -> Result<Count, FaultyError> {
        Ok(Count::new(self, bytes, |faulty| &faulty.charged))
    }

    fn segment_bytes(&self) -> usize {
        64 * 1024
    }

    fn read_bytes(&self) -> usize {
        32 * 1024
    }
}

pub(super) struct Writer(Arc<Faulty>);
impl ColumnWriter for Writer {
    type Error = FaultyError;
    type Segment = Segment;

    async fn write(&mut self, bytes: Vec<u8>) -> Result<Segment, FaultyError> {
        self.0.pass().await;
        let number = self.0.written.fetch_add(1, Ordering::SeqCst);
        if number >= self.0.room {
            return Err(FaultyError::Full(number));
        }
        let count = Count::new(&self.0, 1, |faulty| &faulty.kept);
        Ok(Segment(Arc::downgrade(&self.0), bytes, count))
    }
}

pub(super) struct Segment(
    Weak<Faulty>,
    Vec<u8>,
    #[allow(dead_code, reason = "held for its drop")] Count,
);
impl ColumnSegment for Segment {
    type Bytes = Vec<u8>;
    type Error = FaultyError;

    fn memory(&self) -> Option<&[u8]> {
        None
    }

    async fn read(&self, at: usize, length: usize) -> Result<Vec<u8>, FaultyError> {
        let faulty = self.0.upgrade().expect("the storage outlives its segments");
        faulty.pass().await;
        faulty.reads.fetch_add(1, Ordering::SeqCst);
        faulty.read_bytes.fetch_add(length, Ordering::SeqCst);
        if faulty.unreadable.load(Ordering::SeqCst) {
            return Err(FaultyError::Unreadable);
        }
        let short = faulty.short.load(Ordering::SeqCst);
        let length = if short { 100 } else { length };
        Ok(self.1[at..at + length].to_vec())
    }
}

/// Counts something for as long as it lives.
pub(super) struct Count {
    faulty: Arc<Faulty>,
    amount: usize,
    counter: fn(&Faulty) -> &AtomicUsize,
}
impl Count {
    fn new(faulty: &Arc<Faulty>, amount: usize, counter: fn(&Faulty) -> &AtomicUsize) -> Self {
        counter(faulty).fetch_add(amount, Ordering::SeqCst);
        Self {
            faulty: Arc::clone(faulty),
            amount,
            counter,
        }
    }
}
impl Drop for Count {
    fn drop(&mut self) {
        (self.counter)(&self.faulty).fetch_sub(self.amount, Ordering::SeqCst);
    }
}
