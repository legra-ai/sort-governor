//! Framed async spill/replay I/O with operation-scoped file ownership.
//!
//! Files contain only encrypted records of whole frames, see [`record`]. A
//! frame is its u32 encoded length, the u64 declared decoded retained bytes,
//! and the row in `MessagePack`. All lengths are checked against shared
//! reservations before allocating a record or decoding a row.
//!
//! Frames move through budget-charged chunks: a writer packs many frames into
//! one append and a reader decodes many frames from one positioned read. Each
//! chunk transfer is still a single descriptor-scoped operation, so no file
//! or permit outlives it and cancellation keeps the existing ownership rules.

mod reader;
mod record;
mod spilled;
mod writer;

pub(crate) use reader::RunReader;
pub(crate) use record::longest_record;
pub(crate) use spilled::{
    RowFile,
    SpilledRun,
};
pub(crate) use writer::RunWriter;

#[cfg(test)]
mod tests;
