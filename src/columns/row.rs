//! Rows that are a fixed number of integers.

/// A row that a [`crate::ColumnSession`] sorts and compresses column by column.
///
/// The order of the type decides the order of the run. Columns compress best
/// when that order compares them from the first to the last, since equal and
/// slowly growing numbers are then next to each other. A field whose low bits
/// behave differently from its high bits can be split over two columns.
pub trait ColumnRow<const N: usize>: Copy + Ord + Send + Sync + 'static {
    /// The numbers of this row.
    fn columns(&self) -> [u64; N];

    /// The row with these numbers: the inverse of [`Self::columns`].
    fn from_columns(columns: [u64; N]) -> Self;
}

impl<const N: usize> ColumnRow<N> for [u64; N] {
    fn columns(&self) -> [u64; N] {
        *self
    }

    fn from_columns(columns: [u64; N]) -> Self {
        columns
    }
}
