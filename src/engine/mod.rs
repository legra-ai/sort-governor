//! The Sorter's execution engine: a [`session::SortSession`] that buffers,
//! spills, and merges according to a [`crate::SortPlan`], backed by a
//! bounded async cascade merge over `async-fs-io`.

pub(crate) mod budget;
pub(crate) mod cleanup;
mod codec;
mod merge;
pub(crate) mod operation;
mod output;
mod replay;
mod row;
mod run;
pub(crate) mod seal;
mod session;
mod work;

#[cfg(test)]
mod tests;

pub use output::SortOutput;
pub use replay::{
    Replay,
    ReplayCursor,
    ReplayStep,
    ReplayWriter,
};
pub use session::SortSession;
#[cfg(any(test, feature = "work-stats"))]
pub use work::WorkStats;
