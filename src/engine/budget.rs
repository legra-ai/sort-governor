//! Checked aggregate reservations for retained rows and codec allocations.

use std::sync::Arc;
use std::sync::atomic::{
    AtomicU64,
    Ordering,
};

use crate::engine::merge::HeadBound;
use crate::error::SorterError;
use crate::service::MemoryPressure;

/// Largest batched run read or append.
const MAX_IO_CHUNK_BYTES: usize = 1024 * 1024;

/// Fraction of current headroom one run I/O chunk may claim.
const IO_CHUNK_HEADROOM_SHARE: u64 = 16;

/// What one chunk of a file may take however little memory is left. Smaller
/// ones would open the file for almost every row.
pub(crate) const LEAST_IO_CHUNK_BYTES: usize = 16 * 1024;

/// The part of one sort with guaranteed memory. That sort borrows from the
/// shared pool first and takes from its own part only what the pool refuses.
struct Guarantee {
    pool: Arc<MemoryBudget>,
    borrowed: AtomicU64,
    #[allow(dead_code, reason = "held for its drop")]
    own: MemoryCharge,
}

pub(crate) struct MemoryBudget {
    limit: u64,
    pressure: Option<Arc<dyn MemoryPressure>>,
    used: AtomicU64,
    peak: AtomicU64,
    guarantee: Option<Guarantee>,
}

impl MemoryBudget {
    pub(crate) fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            limit,
            pressure: None,
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            guarantee: None,
        })
    }

    /// A budget for one sort that always has `bytes`, taken from this pool
    /// now, and borrows the rest from it while there is room.
    pub(crate) fn guaranteed(self: &Arc<Self>, bytes: u64) -> Result<Arc<Self>, SorterError> {
        let own = self.charge(bytes, Source::Own)?;
        Ok(Arc::new(Self {
            limit: bytes,
            pressure: None,
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            guarantee: Some(Guarantee {
                pool: Arc::clone(self),
                borrowed: AtomicU64::new(0),
                own,
            }),
        }))
    }

    pub(crate) fn governed(limit: u64, pressure: Arc<dyn MemoryPressure>) -> Arc<Self> {
        Arc::new(Self {
            limit,
            pressure: Some(pressure),
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            guarantee: None,
        })
    }

    pub(crate) fn is_governed(&self) -> bool {
        self.pressure.is_some() || self.guarantee.is_some()
    }

    /// The most this budget can hold now, with what it holds already.
    pub(crate) fn limit(&self) -> u64 {
        let shared = self.guarantee.as_ref().map_or(0, |guarantee| {
            guarantee
                .borrowed
                .load(Ordering::Acquire)
                .saturating_add(guarantee.pool.headroom())
        });
        self.own_limit().saturating_add(shared)
    }

    fn own_limit(&self) -> u64 {
        self.pressure.as_ref().map_or(self.limit, |pressure| {
            self.limit.min(
                pressure
                    .effective_target_bytes()
                    .saturating_sub(pressure.resident_bytes()),
            )
        })
    }
    pub(crate) fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }
    pub(crate) fn peak(&self) -> u64 {
        self.peak.load(Ordering::Acquire)
    }

    /// Bytes still admissible under the current limit.
    pub(crate) fn headroom(&self) -> u64 {
        let shared = self.guarantee.as_ref();
        self.lasting_headroom()
            .saturating_add(shared.map_or(0, |guarantee| guarantee.pool.headroom()))
    }

    /// The part of [`Self::headroom`] that other sorts can't take: all of a
    /// guarantee, and none of what its sort could still borrow. A budget
    /// without a guarantee has no such part and gives its headroom.
    pub(crate) fn lasting_headroom(&self) -> u64 {
        self.own_limit().saturating_sub(self.used())
    }

    /// Size one run I/O chunk: at least `minimum` (one whole frame), at most
    /// [`MAX_IO_CHUNK_BYTES`], and otherwise a small slice of the current
    /// headroom so many open merge sources shrink their chunks under pressure.
    pub(crate) fn io_chunk_bytes(&self, minimum: usize) -> usize {
        let headroom = self.headroom() / IO_CHUNK_HEADROOM_SHARE;
        usize::try_from(headroom)
            .unwrap_or(usize::MAX)
            .min(MAX_IO_CHUNK_BYTES)
            .max(minimum)
    }

    /// Transient working memory for one file read of `bytes`: at most two
    /// buffer lengths inside Tokio's file plumbing plus small framing reads.
    /// The destination buffer itself is charged separately by the caller.
    pub(crate) fn reserve_read_buffers(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Result<MemoryCharge, SorterError> {
        self.reserve(Self::read_buffers(bytes)?)
    }

    /// [`Self::reserve_read_buffers`] for a read that can also be smaller.
    pub(crate) fn reserve_read_buffers_extra(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Result<MemoryCharge, SorterError> {
        self.reserve_extra(Self::read_buffers(bytes)?)
    }

    fn read_buffers(bytes: usize) -> Result<usize, SorterError> {
        bytes
            .checked_mul(2)
            .and_then(|size| size.checked_add(32))
            .ok_or(SorterError::RunLimit)
    }

    pub(crate) fn reserve(self: &Arc<Self>, bytes: usize) -> Result<MemoryCharge, SorterError> {
        let bytes = u64::try_from(bytes).map_err(|_| SorterError::RunLimit)?;
        if self.guarantee.is_some()
            && let Ok(charge) = self.charge(bytes, Source::Pool)
        {
            return Ok(charge);
        }
        self.charge(bytes, Source::Own)
    }

    /// Reserve memory that makes work faster but isn't needed for it. A sort
    /// with a guarantee can only borrow it, so that its own part keeps room
    /// for what it does need.
    pub(crate) fn reserve_extra(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Result<MemoryCharge, SorterError> {
        let bytes = u64::try_from(bytes).map_err(|_| SorterError::RunLimit)?;
        let source = if self.guarantee.is_some() {
            Source::Pool
        } else {
            Source::Own
        };
        self.charge(bytes, source)
    }

    fn charge(self: &Arc<Self>, bytes: u64, from: Source) -> Result<MemoryCharge, SorterError> {
        match (from, &self.guarantee) {
            (Source::Pool, Some(guarantee)) => {
                guarantee.pool.take(bytes)?;
                guarantee.borrowed.fetch_add(bytes, Ordering::AcqRel);
            }
            _ => self.take(bytes)?,
        }
        Ok(MemoryCharge {
            budget: Arc::clone(self),
            bytes,
            from,
        })
    }

    fn take(&self, bytes: u64) -> Result<(), SorterError> {
        let mut previous = self.used();
        loop {
            let limit = self.own_limit();
            let Some(next) = previous.checked_add(bytes).filter(|next| *next <= limit) else {
                return Err(SorterError::MemoryBudget {
                    requested: bytes,
                    available: limit.saturating_sub(previous),
                });
            };
            match self.used.compare_exchange_weak(
                previous,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.peak.fetch_max(next, Ordering::Relaxed);
                    return Ok(());
                }
                Err(current) => previous = current,
            }
        }
    }
}

/// Where a charge was taken.
#[derive(Clone, Copy, Debug)]
enum Source {
    /// The budget itself.
    Own,
    /// The pool behind a guarantee.
    Pool,
}

#[derive(Debug)]
pub(crate) struct MemoryCharge {
    budget: Arc<MemoryBudget>,
    bytes: u64,
    from: Source,
}

impl Drop for MemoryCharge {
    fn drop(&mut self) {
        let used = match (self.from, &self.budget.guarantee) {
            (Source::Pool, Some(guarantee)) => {
                guarantee.borrowed.fetch_sub(self.bytes, Ordering::AcqRel);
                &guarantee.pool.used
            }
            _ => &self.budget.used,
        };
        used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Shared descriptor and memory accounting passed through merge operations.
pub(crate) struct RunResources {
    pub(crate) fds: Arc<tokio::sync::Semaphore>,
    pub(crate) memory: Arc<MemoryBudget>,
    pub(crate) io: Arc<crate::engine::operation::IoScope>,
    /// What one open source of any merge holds at most.
    pub(crate) heads: HeadBound,
}
impl RunResources {
    pub(crate) fn new(
        fds: Arc<tokio::sync::Semaphore>,
        memory: Arc<MemoryBudget>,
        io: Arc<crate::engine::operation::IoScope>,
        heads: HeadBound,
    ) -> Self {
        Self {
            fds,
            memory,
            io,
            heads,
        }
    }
}

impl std::fmt::Debug for MemoryBudget {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MemoryBudget")
            .field("admission_limit", &self.limit())
            .field("used", &self.used())
            .finish()
    }
}
