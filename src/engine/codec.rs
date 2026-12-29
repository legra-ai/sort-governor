//! The form of a row on disk: `MessagePack`, with the field names of the
//! caller's types. Without the names a field that is not written, or not read,
//! shifts the ones after it, and an untagged enum can become another variant.
//! Neither is an error when the types fit, and the writer cannot know: Serde
//! does not report every field that it leaves out.

use std::io::{
    self,
    Write,
};
use std::sync::Arc;

use serde::Serialize;
use serde::de::{
    Deserialize,
    DeserializeOwned,
    IgnoredAny,
};

use crate::engine::budget::MemoryBudget;
use crate::error::SorterError;

mod nesting;

use nesting::{
    MAX_DEPTH,
    Nesting,
};

/// Counts the bytes of a row, up to a limit.
struct Counter {
    bytes: usize,
    limit: usize,
}
impl Write for Counter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .filter(|bytes| *bytes <= self.limit)
            .ok_or_else(|| io::Error::other("encoded record exceeds byte budget"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Encoded size of `value`, refusing values larger than the budget.
pub(crate) fn encoded_len<T: Serialize>(
    value: &T,
    budget: &Arc<MemoryBudget>,
) -> Result<usize, SorterError> {
    let mut count = Counter {
        bytes: 0,
        limit: usize::try_from(budget.limit()).unwrap_or(usize::MAX),
    };
    value
        .serialize(&mut rmp_serde::Serializer::new(&mut count).with_struct_map())
        .map_err(|error| SorterError::Encode(error.to_string()))?;
    Ok(count.bytes)
}

/// Append `value` to `buffer` without growing it past its charged capacity.
/// `false` when it does not fit; `buffer` may then hold a partial tail the
/// caller truncates.
pub(crate) fn encode_into<T: Serialize>(
    value: &T,
    buffer: &mut Vec<u8>,
) -> Result<bool, SorterError> {
    let mut writer = CapacityWriter {
        bytes: buffer,
        overflow: false,
    };
    let written = value.serialize(&mut rmp_serde::Serializer::new(&mut writer).with_struct_map());
    match written {
        Ok(()) => Ok(true),
        Err(_) if writer.overflow => Ok(false),
        Err(error) => Err(SorterError::Encode(error.to_string())),
    }
}

/// Read one row, which takes all `bytes`.
pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    if Nesting::is_too_deep(bytes) {
        return Err(format!("the row nests deeper than {MAX_DEPTH} levels"));
    }
    let mut reader = rmp_serde::Deserializer::from_read_ref(bytes);
    // It refuses the level at which its count reaches zero.
    reader.set_max_depth(MAX_DEPTH + 1);
    let value = T::deserialize(&mut reader).map_err(|error| error.to_string())?;
    // Only at the end there is no further value to start with.
    match IgnoredAny::deserialize(&mut reader) {
        Err(rmp_serde::decode::Error::InvalidMarkerRead(_)) => Ok(value),
        _ => Err("bytes after the row".to_owned()),
    }
}

/// Appends into a pre-charged buffer, failing instead of reallocating.
struct CapacityWriter<'a> {
    bytes: &'a mut Vec<u8>,
    overflow: bool,
}
impl Write for CapacityWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.bytes.capacity() - self.bytes.len() {
            self.overflow = true;
            return Err(io::Error::other("frame exceeds charged chunk"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
