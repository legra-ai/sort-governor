//! Rows that are cut off, too long, changed or nested too deep.

use serde::{
    Deserialize,
    Serialize,
};

use super::{
    decode,
    encoded,
};
use crate::engine::row::RunRow;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum Value {
    Text(String),
    Numbers { few: Vec<u32>, one: Option<i64> },
    Nested(Box<Value>),
}

/// A row that is cut off or too long is an error. A changed byte is an error or
/// another value of the same type, but never a panic.
#[test]
fn a_damaged_row_is_an_error() {
    let numbers = Value::Numbers {
        few: vec![1, 70_000],
        one: Some(-5),
    };
    for value in [
        Value::Text("a text".into()),
        Value::Nested(Box::new(numbers.clone())),
        numbers,
    ] {
        let bytes = encoded(value).unwrap();
        for end in 0..bytes.len() {
            decode::<RunRow<String, Value>>(&bytes[..end]).unwrap_err();
        }
        let mut longer = bytes.clone();
        longer.push(0);
        decode::<RunRow<String, Value>>(&longer).unwrap_err();
        for at in 0..bytes.len() {
            for other in 0..=u8::MAX {
                let mut damaged = bytes.clone();
                damaged[at] = other;
                let _ = decode::<RunRow<String, Value>>(&damaged);
            }
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Deep(Vec<Deep>);

/// Reading a row that nests too deep stops with an error, before the stack
/// ends.
#[test]
fn a_row_that_nests_too_deep_is_an_error() {
    let mut deep = Deep(Vec::new());
    for _ in 0..400 {
        deep = Deep(vec![deep]);
    }
    decode::<RunRow<String, Deep>>(&encoded(deep).unwrap()).unwrap_err();
}
