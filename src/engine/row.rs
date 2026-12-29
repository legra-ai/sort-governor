//! One key/value pair as it lives in an in-memory run and on disk.

use serde::{
    Deserialize,
    Deserializer,
    Serialize,
    Serializer,
};

use crate::engine::budget::MemoryCharge;

/// A single row threaded through the sort: the ordering key and its
/// payload value. On disk it is the key, the value and the ordinal, in this
/// order and without names, since only this crate reads them.
#[derive(Debug)]
pub(crate) struct RunRow<K, V> {
    /// The ordering key.
    pub key: K,
    /// The payload carried alongside the key.
    pub value: V,
    pub ordinal: u64,
    pub retained_bytes: usize,
    pub charge: Option<MemoryCharge>,
}

impl<K, V> RunRow<K, V> {
    /// Pair a key with its value.
    pub(crate) fn new(key: K, value: V) -> Self {
        Self {
            key,
            value,
            ordinal: 0,
            retained_bytes: std::mem::size_of::<Self>(),
            charge: None,
        }
    }
}

impl<K: Serialize, V: Serialize> Serialize for RunRow<K, V> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (&self.key, &self.value, self.ordinal).serialize(serializer)
    }
}

impl<'de, K: Deserialize<'de>, V: Deserialize<'de>> Deserialize<'de> for RunRow<K, V> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (key, value, ordinal) = Deserialize::deserialize(deserializer)?;
        Ok(Self {
            ordinal,
            ..Self::new(key, value)
        })
    }
}
