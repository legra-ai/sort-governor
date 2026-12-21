//! Variable-length and bit-packed numbers.

use super::Malformed;

/// Zero bytes after the last packed number, which let every number be read as
/// part of one word.
pub(super) const PADDING: usize = 16;

/// Bits that a number up to `largest` takes.
pub(super) const fn width(largest: u64) -> u32 {
    u64::BITS - largest.leading_zeros()
}
/// Bytes that `count` numbers of `width` bits take.
pub(super) const fn packed_len(count: usize, width: u32) -> usize {
    (count * width as usize).div_ceil(8)
}
pub(super) const fn zigzag(n: i64) -> u64 {
    ((n << 1) ^ (n >> 63)) as u64
}
pub(super) const fn unzigzag(n: u64) -> i64 {
    ((n >> 1) as i64) ^ -((n & 1) as i64)
}

pub(super) fn push_varint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

pub(super) fn push_packed(out: &mut Vec<u8>, numbers: impl Iterator<Item = u64>, width: u32) {
    let (mut word, mut used) = (0_u128, 0_u32);
    for number in numbers {
        word |= u128::from(number) << used;
        used += width;
        while used >= 32 {
            out.extend_from_slice(&(word as u32).to_le_bytes());
            word >>= 32;
            used -= 32;
        }
    }
    let rest = used.div_ceil(8) as usize;
    out.extend_from_slice(&(word as u32).to_le_bytes()[..rest]);
}

/// Bit-packed numbers, followed by at least [`PADDING`] more bytes.
#[derive(Clone, Copy)]
pub(super) struct Packed<'a> {
    bytes: &'a [u8],
    width: u32,
}
impl<'a> Packed<'a> {
    /// The numbers of `width` bits from the start of `bytes`.
    pub(super) fn new(bytes: &'a [u8], count: usize, width: u32) -> Result<Self, Malformed> {
        let length = packed_len(count, width) + PADDING;
        let bytes = bytes.get(..length).ok_or(Malformed)?;
        Ok(Self { bytes, width })
    }

    #[inline]
    pub(super) fn get(&self, index: usize) -> u64 {
        if self.width == 0 {
            return 0;
        }
        let bit = index * self.width as usize;
        let start = bit / 8;
        let mask = u64::MAX >> (u64::BITS - self.width);
        if self.width <= 56 {
            let word: [u8; 8] = self.bytes[start..start + 8]
                .try_into()
                .expect("eight bytes");
            (u64::from_le_bytes(word) >> (bit % 8)) & mask
        } else {
            let word: [u8; 16] = self.bytes[start..start + 16]
                .try_into()
                .expect("sixteen bytes");
            (u128::from_le_bytes(word) >> (bit % 8)) as u64 & mask
        }
    }
}

/// Reads the header of a block.
pub(super) struct Header<'a> {
    pub(super) bytes: &'a [u8],
    pub(super) at: usize,
}
impl Header<'_> {
    pub(super) fn byte(&mut self) -> Result<u8, Malformed> {
        let byte = *self.bytes.get(self.at).ok_or(Malformed)?;
        self.at += 1;
        Ok(byte)
    }

    pub(super) fn varint(&mut self) -> Result<u64, Malformed> {
        let mut n = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            n |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(n);
            }
        }
        Err(Malformed)
    }
}
