//! Finds and unpacks the groups of one block.

use super::bits::{
    Header,
    PADDING,
};
use super::group::{
    Numbers,
    Shape,
};
use super::{
    BLOCK_ROWS,
    GROUP_ROWS,
    Malformed,
};
use crate::columns::row::ColumnRow;

/// Marks a column of which every number is the same.
pub(super) const CONSTANT: u8 = 0;
/// Marks a column with a shape for each group.
pub(super) const GROUPED: u8 = 1;

#[derive(Clone, Copy)]
struct Group {
    shape: Shape,
    /// Where its packed numbers start in the block.
    at: u32,
}
#[derive(Default)]
struct Column {
    constant: u64,
    // bounded: the groups of one block; empty for a constant.
    groups: Vec<Group>,
}

/// What the start of a block says about its groups, with room to unpack one.
pub(in crate::columns) struct Directory<const N: usize> {
    rows: usize,
    columns: [Column; N],
    numbers: Box<[Numbers; N]>,
}
impl<const N: usize> Directory<N> {
    /// Bytes that this takes at most.
    pub(in crate::columns) const BYTES: usize =
        N * (size_of::<Numbers>() + BLOCK_ROWS / GROUP_ROWS * size_of::<Group>());

    pub(in crate::columns) fn new() -> Self {
        Self {
            rows: 0,
            columns: std::array::from_fn(|_| Column::default()),
            numbers: Box::new([[0; GROUP_ROWS]; N]),
        }
    }

    /// Take the place of what is known, with the start of the block in `bytes`.
    pub(in crate::columns) fn open(&mut self, bytes: &[u8]) -> Result<(), Malformed> {
        self.rows = 0;
        let mut header = Header { bytes, at: 0 };
        let rows = header.varint()? as usize;
        if rows == 0 || rows > BLOCK_ROWS {
            return Err(Malformed);
        }
        for column in &mut self.columns {
            column.groups.clear();
            match header.byte()? {
                CONSTANT => column.constant = header.varint()?,
                GROUPED => {
                    let mut before = 0;
                    for _ in 0..rows.div_ceil(GROUP_ROWS) {
                        let shape = Shape::read(&mut header, before)?;
                        before = shape.base();
                        column.groups.push(Group { shape, at: 0 });
                    }
                }
                _ => return Err(Malformed),
            }
        }
        let mut at = header.at;
        for column in &mut self.columns {
            for (index, group) in column.groups.iter_mut().enumerate() {
                group.at = u32::try_from(at).map_err(|_| Malformed)?;
                at += group.shape.bytes(GROUP_ROWS.min(rows - index * GROUP_ROWS));
            }
        }
        if at + PADDING != bytes.len() {
            return Err(Malformed);
        }
        self.rows = rows;
        Ok(())
    }

    pub(in crate::columns) const fn groups(&self) -> usize {
        self.rows.div_ceil(GROUP_ROWS)
    }

    /// The first row of a group.
    fn first<R: ColumnRow<N>>(&self, bytes: &[u8], group: usize) -> Result<R, Malformed> {
        let mut row = [0; N];
        for (number, column) in row.iter_mut().zip(&self.columns) {
            *number = match column.groups.get(group) {
                None => column.constant,
                Some(Group { shape, at }) => {
                    shape.first(bytes.get(*at as usize..).ok_or(Malformed)?)?
                }
            };
        }
        Ok(R::from_columns(row))
    }

    /// From `group` on, the last group of which the first row is `before` the
    /// wanted one, or `group` itself.
    pub(in crate::columns) fn find<R: ColumnRow<N>>(
        &self,
        bytes: &[u8],
        group: usize,
        before: impl Fn(&R) -> bool,
    ) -> Result<usize, Malformed> {
        let (mut low, mut high) = (group, self.groups());
        while low + 1 < high {
            let middle = low.midpoint(high);
            if before(&self.first(bytes, middle)?) {
                low = middle;
            } else {
                high = middle;
            }
        }
        Ok(low)
    }

    /// Append the rows of one group to `out`.
    pub(in crate::columns) fn unpack<R: ColumnRow<N>>(
        &mut self,
        bytes: &[u8],
        group: usize,
        out: &mut Vec<R>,
    ) -> Result<(), Malformed> {
        let rows = GROUP_ROWS.min(self.rows - group * GROUP_ROWS);
        for (numbers, column) in self.numbers.iter_mut().zip(&self.columns) {
            match column.groups.get(group) {
                None => numbers[..rows].fill(column.constant),
                Some(Group { shape, at }) => {
                    let bytes = bytes.get(*at as usize..).ok_or(Malformed)?;
                    shape.unpack(bytes, rows, numbers)?;
                }
            }
        }
        out.extend(
            (0..rows).map(|row| {
                R::from_columns(std::array::from_fn(|column| self.numbers[column][row]))
            }),
        );
        Ok(())
    }
}
