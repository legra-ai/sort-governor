//! A row that was written comes back equal, whatever its types ask of Serde.

mod damaged;
mod nesting;
mod shapes;

use std::fmt::Debug;

use serde::Serialize;
use serde::de::DeserializeOwned;

use super::{
    decode,
    encode_into,
    encoded_len,
};
use crate::engine::budget::MemoryBudget;
use crate::engine::row::RunRow;

/// The bytes of a row, which are as many as were counted before.
fn encoded<V: Serialize>(value: V) -> Result<Vec<u8>, String> {
    let mut row = RunRow::new(String::from("k\u{e9}y"), value);
    row.ordinal = 300;
    let count =
        encoded_len(&row, &MemoryBudget::new(1 << 20)).map_err(|error| error.to_string())?;
    let mut buffer = Vec::with_capacity(count);
    let fits = encode_into(&row, &mut buffer).map_err(|error| error.to_string())?;
    assert!(fits && buffer.len() == count, "the count was {count}");
    Ok(buffer)
}

/// Write `value` in a row and read it back.
fn back<V: Serialize + DeserializeOwned>(value: V) -> Result<V, String> {
    let row: RunRow<String, V> = decode(&encoded(value)?)?;
    assert_eq!((row.key.as_str(), row.ordinal), ("k\u{e9}y", 300));
    Ok(row.value)
}

#[track_caller]
fn comes_back<V: Serialize + DeserializeOwned + Debug + Clone + PartialEq>(value: V) {
    assert_eq!(back(value.clone()), Ok(value));
}
