//! Encodes blocks.

use super::bits::{
    PADDING,
    push_varint,
};
use super::directory::{
    CONSTANT,
    GROUPED,
};
use super::group::Shape;
use super::{
    BLOCK_ROWS,
    GROUP_ROWS,
};
use crate::columns::row::ColumnRow;

/// Reused buffers for encoding rows of `N` columns.
pub(in crate::columns) struct Encoder<const N: usize> {
    // bounded: one block of numbers for each column.
    columns: [Vec<u64>; N],
    // bounded: the groups of one block, column after column.
    shapes: Vec<Shape>,
}
impl<const N: usize> Encoder<N> {
    /// Bytes that the buffers take at most.
    pub(in crate::columns) const BYTES: usize =
        N * (BLOCK_ROWS * size_of::<u64>() + BLOCK_ROWS / GROUP_ROWS * size_of::<Shape>());

    pub(in crate::columns) fn new() -> Self {
        Self {
            columns: std::array::from_fn(|_| Vec::new()),
            shapes: Vec::new(),
        }
    }

    /// Append at least one and at most [`BLOCK_ROWS`] sorted rows to `out`.
    pub(in crate::columns) fn encode<R: ColumnRow<N>>(&mut self, rows: &[R], out: &mut Vec<u8>) {
        for column in &mut self.columns {
            column.clear();
        }
        for row in rows {
            for (column, value) in self.columns.iter_mut().zip(row.columns()) {
                column.push(value);
            }
        }
        push_varint(out, rows.len() as u64);
        self.shapes.clear();
        let constant = |column: &Vec<u64>| column.iter().all(|n| *n == column[0]);
        let constant: [bool; N] = std::array::from_fn(|index| constant(&self.columns[index]));
        for (column, constant) in self.columns.iter().zip(constant) {
            if constant {
                out.push(CONSTANT);
                push_varint(out, column[0]);
                continue;
            }
            out.push(GROUPED);
            let mut before = 0;
            for group in column.chunks(GROUP_ROWS) {
                let shape = Shape::of(group);
                shape.describe(before, out);
                before = shape.base();
                self.shapes.push(shape);
            }
        }
        let grouped = self.columns.iter().zip(constant).filter(|(_, c)| !c);
        let groups = grouped.flat_map(|(column, _)| column.chunks(GROUP_ROWS));
        for (group, shape) in groups.zip(&self.shapes) {
            shape.pack(group, out);
        }
        out.extend_from_slice(&[0; PADDING]);
    }
}
