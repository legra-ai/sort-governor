//! How deep the values of a row nest, found without recursion.
//!
//! The reader of `rmp-serde` counts arrays and maps, but not the enums between
//! them. An enum that holds itself in a `Box` could then use up the stack.

/// As deep as the arrays, maps and enums of a row may nest.
pub(super) const MAX_DEPTH: usize = 256;

/// Walks over the values of an encoded row.
pub(super) struct Nesting<'a> {
    rest: &'a [u8],
    /// The values still to come in each open array, map or enum.
    open: [u64; MAX_DEPTH],
    depth: usize,
}

impl<'a> Nesting<'a> {
    /// Whether the row nests too deep. A row that is cut off or not
    /// `MessagePack` is left to the reader, which refuses it.
    pub(super) fn is_too_deep(bytes: &'a [u8]) -> bool {
        // Every level takes at least one byte.
        if bytes.len() <= MAX_DEPTH {
            return false;
        }
        let mut row = Self {
            rest: bytes,
            open: [0; MAX_DEPTH],
            depth: 0,
        };
        while let Some(values) = row.next_value() {
            if values > 0 {
                let Some(open) = row.open.get_mut(row.depth) else {
                    return true;
                };
                *open = values;
                row.depth += 1;
            } else if row.close() {
                break;
            }
        }
        false
    }

    /// Count a finished value, and every value that it finishes in turn. `true`
    /// at the end of the row.
    fn close(&mut self) -> bool {
        while let Some(last) = self.depth.checked_sub(1) {
            self.open[last] -= 1;
            if self.open[last] > 0 {
                return false;
            }
            self.depth = last;
        }
        true
    }

    /// Step into an array or map, or over any other value. Returns how many
    /// values are inside.
    fn next_value(&mut self) -> Option<u64> {
        let first = self.length(1)?;
        let (skipped, inside) = match first {
            0x80..=0x8f => (0, 2 * (first & 0x0f)),
            0x90..=0x9f => (0, first & 0x0f),
            0xa0..=0xbf => (first & 0x1f, 0),
            // Bytes and text behind their length, and extensions with a type.
            0xc4..=0xc6 => (self.length(1 << (first - 0xc4))?, 0),
            0xc7..=0xc9 => (self.length(1 << (first - 0xc7))? + 1, 0),
            0xd9..=0xdb => (self.length(1 << (first - 0xd9))?, 0),
            // Numbers and extensions of a fixed size.
            0xca => (4, 0),
            0xcb => (8, 0),
            0xcc..=0xcf => (1 << (first - 0xcc), 0),
            0xd0..=0xd3 => (1 << (first - 0xd0), 0),
            0xd4..=0xd8 => ((1 << (first - 0xd4)) + 1, 0),
            0xdc | 0xdd => (0, self.length(2 << (first - 0xdc))?),
            0xde | 0xdf => (0, 2 * self.length(2 << (first - 0xde))?),
            _ => (0, 0),
        };
        self.rest = self.rest.get(usize::try_from(skipped).ok()?..)?;
        Some(inside)
    }

    /// A number of at most four bytes, the highest first.
    fn length(&mut self, bytes: usize) -> Option<u64> {
        let (number, rest) = self.rest.split_at_checked(bytes)?;
        self.rest = rest;
        Some(
            number
                .iter()
                .fold(0, |sum, byte| (sum << 8) | u64::from(*byte)),
        )
    }
}
