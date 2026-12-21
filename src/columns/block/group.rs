//! One group of numbers of a column.

use super::bits::{
    Header,
    Packed,
    packed_len,
    push_packed,
    push_varint,
    unzigzag,
    width,
    zigzag,
};
use super::{
    GROUP_ROWS,
    Malformed,
};

/// Numbers of one group.
pub(super) type Numbers = [u64; GROUP_ROWS];
/// A bit for each number of a group.
type Starts = u128;
const STARTS_BYTES: usize = size_of::<Starts>();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Form {
    /// Each number is `base` and a packed one.
    Above,
    /// Each number is the one before, `step` and a packed one.
    Differences { step: i64 },
    /// As `Above`, for each run of equal numbers; a bit marks where one starts.
    Runs { runs: u8 },
}

/// How a group is packed: what the directory of its block says about it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Shape {
    form: Form,
    width: u8,
    /// The minimum, or the first number of `Differences`.
    base: u64,
}
impl Shape {
    /// The shortest form of at least one number.
    pub(super) fn of(numbers: &[u64]) -> Self {
        let first = numbers[0];
        let (mut least, mut most) = (first, first);
        let (mut step, mut largest_step) = (i64::MAX, i64::MIN);
        let mut runs = 1_usize;
        for pair in numbers.windows(2) {
            let difference = pair[1].wrapping_sub(pair[0]) as i64;
            step = step.min(difference);
            largest_step = largest_step.max(difference);
            least = least.min(pair[1]);
            most = most.max(pair[1]);
            runs += usize::from(difference != 0);
        }
        let above = width(most - least);
        let mut best = Self {
            form: Form::Above,
            width: above as u8,
            base: least,
        };
        if above == 0 {
            return best;
        }
        let mut size = packed_len(numbers.len(), above);
        let differences = width(largest_step.wrapping_sub(step) as u64);
        // The step takes a byte or more of the directory.
        let taken = packed_len(numbers.len() - 1, differences) + 1;
        if taken < size {
            size = taken;
            best = Self {
                form: Form::Differences { step },
                width: differences as u8,
                base: first,
            };
        }
        if packed_len(runs, above) + STARTS_BYTES + 1 < size {
            best = Self {
                form: Form::Runs { runs: runs as u8 },
                width: above as u8,
                base: least,
            };
        }
        best
    }

    /// Append the directory entry, for a group after one with the base
    /// `before`.
    pub(super) fn describe(self, before: u64, out: &mut Vec<u8>) {
        const { assert!(3 * Self::WIDTHS <= 1 + u8::MAX as usize) };
        let form = match self.form {
            Form::Above => 0,
            Form::Differences { .. } => 1,
            Form::Runs { .. } => 2,
        };
        out.push(form * Self::WIDTHS as u8 + self.width);
        push_varint(out, zigzag(self.base.wrapping_sub(before) as i64));
        match self.form {
            Form::Above => {}
            Form::Differences { step } => push_varint(out, zigzag(step)),
            Form::Runs { runs } => out.push(runs),
        }
    }

    /// Widths from no bits to a whole word.
    const WIDTHS: usize = u64::BITS as usize + 1;

    /// Read what [`Self::describe`] wrote.
    pub(super) fn read(header: &mut Header<'_>, before: u64) -> Result<Self, Malformed> {
        let tag = header.byte()?;
        let base = before.wrapping_add(unzigzag(header.varint()?) as u64);
        let form = match tag as usize / Self::WIDTHS {
            0 => Form::Above,
            1 => Form::Differences {
                step: unzigzag(header.varint()?),
            },
            2 => Form::Runs {
                runs: header.byte()?,
            },
            _ => return Err(Malformed),
        };
        Ok(Self {
            form,
            width: (tag as usize % Self::WIDTHS) as u8,
            base,
        })
    }

    pub(super) const fn base(&self) -> u64 {
        self.base
    }

    /// Bytes of the packed numbers of a group of `rows`.
    pub(super) const fn bytes(&self, rows: usize) -> usize {
        let width = self.width as u32;
        match self.form {
            Form::Above => packed_len(rows, width),
            Form::Differences { .. } => packed_len(rows - 1, width),
            Form::Runs { runs } => STARTS_BYTES + packed_len(runs as usize, width),
        }
    }

    pub(super) fn pack(self, numbers: &[u64], out: &mut Vec<u8>) {
        let width = u32::from(self.width);
        match self.form {
            Form::Above => push_packed(out, numbers.iter().map(|n| n - self.base), width),
            Form::Differences { step } => {
                let steps = numbers.windows(2);
                let steps = steps.map(|w| w[1].wrapping_sub(w[0]).wrapping_sub(step as u64));
                push_packed(out, steps, width);
            }
            Form::Runs { .. } => {
                let mut starts: Starts = 1;
                for (index, pair) in numbers.windows(2).enumerate() {
                    starts |= Starts::from(pair[0] != pair[1]) << (index + 1);
                }
                out.extend_from_slice(&starts.to_le_bytes());
                let values = numbers.chunk_by(|a, b| a == b);
                push_packed(out, values.map(|run| run[0] - self.base), width);
            }
        }
    }

    /// The first number, without unpacking the others.
    pub(super) fn first(&self, bytes: &[u8]) -> Result<u64, Malformed> {
        let skipped = match self.form {
            Form::Differences { .. } => return Ok(self.base),
            Form::Above => 0,
            Form::Runs { .. } => STARTS_BYTES,
        };
        let bytes = bytes.get(skipped..).ok_or(Malformed)?;
        let first = Packed::new(bytes, 1, u32::from(self.width))?.get(0);
        Ok(self.base.wrapping_add(first))
    }

    /// Unpack the first `rows` numbers into `out`.
    pub(super) fn unpack(
        &self,
        bytes: &[u8],
        rows: usize,
        out: &mut Numbers,
    ) -> Result<(), Malformed> {
        let out = &mut out[..rows];
        let width = u32::from(self.width);
        match self.form {
            Form::Above if width == 0 => out.fill(self.base),
            Form::Above => {
                let packed = Packed::new(bytes, rows, width)?;
                for (index, number) in out.iter_mut().enumerate() {
                    *number = self.base.wrapping_add(packed.get(index));
                }
            }
            Form::Differences { step } => {
                let packed = Packed::new(bytes, rows - 1, width)?;
                let mut last = self.base;
                out[0] = last;
                for (index, number) in out[1..].iter_mut().enumerate() {
                    last = last
                        .wrapping_add(step as u64)
                        .wrapping_add(packed.get(index));
                    *number = last;
                }
            }
            Form::Runs { runs } => {
                let (starts, bytes) = bytes.split_first_chunk().ok_or(Malformed)?;
                let mut starts = Starts::from_le_bytes(*starts);
                if starts & 1 == 0 || starts.count_ones() != u32::from(runs) {
                    return Err(Malformed);
                }
                let packed = Packed::new(bytes, runs as usize, width)?;
                for run in 0..runs as usize {
                    let start = starts.trailing_zeros() as usize;
                    starts &= starts - 1;
                    let end = (starts.trailing_zeros() as usize).min(rows);
                    let part = out.get_mut(start..end).ok_or(Malformed)?;
                    part.fill(self.base.wrapping_add(packed.get(run)));
                }
            }
        }
        Ok(())
    }
}
