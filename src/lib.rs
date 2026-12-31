#![doc = include_str!("../README.md")]

mod columns;
mod config;
mod disk;
mod engine;
mod error;
mod plan;
mod service;
mod snapshot;
mod spec;

pub use columns::{
    ColumnCursor,
    ColumnDifference,
    ColumnRow,
    ColumnRun,
    ColumnScratch,
    ColumnSegment,
    ColumnSession,
    ColumnStorage,
    ColumnWriter,
};
pub use config::SorterConfig;
pub use disk::DiskReserve;
#[cfg(any(test, feature = "work-stats"))]
#[doc(hidden)]
pub use engine::WorkStats;
pub use engine::{
    Replay,
    ReplayCursor,
    ReplayStep,
    ReplayWriter,
    SortOutput,
    SortSession,
};
pub use error::SorterError;
pub use plan::{
    SortPlan,
    SortPlanner,
};
pub use service::{
    MemoryPressure,
    SortLease,
    SorterHandle,
    SorterStats,
    StaticPressure,
};
pub use snapshot::SorterSnapshot;
pub use spec::SortSpec;
