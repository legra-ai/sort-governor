//! Sorting fixed-width rows into compressed runs that can be read many times.
//!
//! [`crate::SortSession`] sorts rows of any type and streams the result once.
//! When a row is a few integers, a sorted run is worth keeping: its columns
//! compress well, a cursor can start at any row, and several runs can be
//! merged, or subtracted, without sorting again.

mod block;
mod builder;
mod cursor;
mod difference;
mod merge;
mod reader;
mod row;
mod rules;
mod run;
mod scratch;
mod session;
mod storage;
mod tasks;
#[cfg(test)]
mod tests;

pub use cursor::ColumnCursor;
pub use difference::ColumnDifference;
pub use row::ColumnRow;
pub use run::ColumnRun;
pub use scratch::ColumnScratch;
pub(crate) use scratch::Hold;
pub use session::ColumnSession;
pub use storage::{
    ColumnSegment,
    ColumnStorage,
    ColumnWriter,
};
