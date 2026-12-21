//! Compressed blocks of sorted rows, of which any group can be read alone.
//!
//! A block holds each column apart, in groups of 128 numbers. A group takes the
//! shortest of three forms: numbers above a minimum, differences from the
//! previous number, or runs of equal numbers. Numbers are bit-packed, so one
//! outlier widens only its own group. A column of one value is that value.
//!
//! The forms, widths and bases of all groups come first, as the directory of
//! the block. Every group starts from a base of its own. A seek therefore reads
//! the directory, compares the first rows of a few groups, and unpacks one
//! group.
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    reason = "bit packing splits words on purpose; every width is checked first"
)]

mod bits;
mod directory;
mod encoder;
mod group;
#[cfg(test)]
mod tests;

pub(super) use directory::Directory;
pub(super) use encoder::Encoder;

use crate::error::SorterError;

/// Rows of a full block.
pub(super) const BLOCK_ROWS: usize = 4096;
/// Rows of a full group, the least that is unpacked at once.
pub(super) const GROUP_ROWS: usize = 128;

/// The bytes are no block that an [`Encoder`] made.
#[derive(Clone, Copy, Debug)]
pub(super) struct Malformed;
impl From<Malformed> for SorterError {
    fn from(_: Malformed) -> Self {
        Self::Decode("malformed column block".to_owned())
    }
}
