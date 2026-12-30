//! Demand-driven and sealed replay over the existing run codec and budgets.

mod cursor;
mod publication;
mod storage;
mod writer;

pub use cursor::{
    ReplayCursor,
    ReplayStep,
};
pub use storage::Replay;
pub use writer::ReplayWriter;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod abort_tests;

#[cfg(test)]
mod changed_tests;
