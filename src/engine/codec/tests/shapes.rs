//! What types can ask of Serde: fields that are left out, enums without a tag,
//! numbers and keys of every kind.

use std::collections::BTreeMap;

use serde::{
    Deserialize,
    Serialize,
};

use super::{
    back,
    comes_back,
};

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "Serde passes a reference"
)]
fn is_zero(number: &u32) -> bool {
    *number == 0
}

/// Every field has the same type, so a shift would go unnoticed.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Sparse {
    #[serde(skip_serializing_if = "is_zero")]
    first: u32,
    #[serde(skip_serializing_if = "is_zero")]
    middle: u32,
    #[serde(skip_serializing_if = "is_zero")]
    last: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum SparseVariant {
    Fields {
        #[serde(default, skip_serializing_if = "is_zero")]
        first: u32,
        #[serde(default, skip_serializing_if = "is_zero")]
        last: u32,
    },
}

#[test]
fn a_field_that_is_left_out_does_not_shift_the_others() {
    for first in [0, 1] {
        for last in [0, 3] {
            for middle in [0, 2] {
                let sparse = Sparse {
                    first,
                    middle,
                    last,
                };
                comes_back(sparse.clone());
                comes_back(vec![Sparse::default(), sparse]);
            }
            comes_back(SparseVariant::Fields { first, last });
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct OneSided {
    #[serde(skip_serializing)]
    not_written: u32,
    #[serde(skip)]
    neither: u32,
    kept: u32,
    #[serde(skip_deserializing)]
    not_read: u32,
    #[serde(rename(serialize = "new", deserialize = "old"), alias = "new")]
    renamed: u32,
    last: u32,
}

#[test]
fn a_field_that_only_one_side_knows_gets_its_default() {
    let written = OneSided {
        not_written: 1,
        neither: 2,
        kept: 3,
        not_read: 4,
        renamed: 5,
        last: 6,
    };
    let read = OneSided {
        not_written: 0,
        neither: 0,
        not_read: 0,
        ..written.clone()
    };
    assert_eq!(back(written), Ok(read));
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Flat {
    before: u32,
    #[serde(flatten)]
    sparse: Sparse,
    #[serde(flatten)]
    others: BTreeMap<String, i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum Untagged {
    Nothing,
    Number(i64),
    Real(f64),
    Text(String),
    Pair(u8, String),
    Fields { left: u32, right: Option<u32> },
    Many(Vec<Untagged>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
enum Internal {
    Empty,
    Sparse(Sparse),
    Fields { right: char, left: Untagged },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "of")]
enum Adjacent {
    Empty,
    One(u32),
    Two(u32, String),
    Fields { a: Option<Internal> },
}

#[test]
fn a_flattened_type_comes_back() {
    comes_back(Flat {
        before: 1,
        sparse: Sparse {
            middle: 7,
            ..Sparse::default()
        },
        others: [("other".into(), -4), ("x".into(), i64::MIN)].into(),
    });
}

#[test]
fn enums_with_every_kind_of_tag_come_back() {
    let fields = Untagged::Fields {
        left: 1,
        right: None,
    };
    comes_back(Untagged::Many(vec![
        Untagged::Nothing,
        Untagged::Number(-300),
        Untagged::Real(0.1),
        Untagged::Text("t".into()),
        Untagged::Pair(3, "p".into()),
        fields.clone(),
    ]));
    let internal = Internal::Fields {
        right: '\u{1f600}',
        left: fields,
    };
    comes_back([
        Internal::Empty,
        Internal::Sparse(Sparse::default()),
        internal.clone(),
    ]);
    comes_back([
        Adjacent::Empty,
        Adjacent::One(1),
        Adjacent::Two(2, String::new()),
        Adjacent::Fields { a: Some(internal) },
        Adjacent::Fields { a: None },
    ]);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Unit;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Newtype(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Plain {
    Empty,
    New(Newtype),
    Two(i8, bool),
}

#[test]
fn options_units_and_newtypes_come_back() {
    comes_back((None::<u32>, Some(0_u32), Some(String::new())));
    comes_back((Unit, Newtype(u64::MAX), Some(Newtype(0)), ()));
    comes_back([Plain::Empty, Plain::New(Newtype(1)), Plain::Two(-1, true)]);
    comes_back(vec![Some(Plain::Empty), None]);
}

#[test]
fn an_option_of_a_unit_struct_comes_back() {
    comes_back((Some(Unit), None::<Unit>));
}

/// The one loss of the format, as the README says.
#[test]
fn an_option_of_nothing_is_read_as_none() {
    assert_eq!(back(Some(())), Ok(None));
    assert_eq!(back(Some(None::<u32>)), Ok(None));
}

#[test]
fn numbers_and_characters_come_back() {
    comes_back((i128::MIN, i128::MAX, u128::MAX, 0_u128, -1_i128));
    comes_back((i64::MIN, u64::MAX, i8::MIN, u8::MAX, i32::MIN, u32::MAX));
    comes_back(['a', '\0', '\u{e9}', char::MAX]);
}

/// Compared by their bits, since NaN differs from itself and -0.0 equals 0.0.
#[test]
fn floating_numbers_keep_their_bits() {
    let small = [f32::NAN, -f32::NAN, -0.0, 0.1, f32::MIN_POSITIVE / 2.0];
    let read = back(small).unwrap();
    assert_eq!(read.map(f32::to_bits), small.map(f32::to_bits));
    let large = [f64::NAN, -f64::NAN, -0.0, 0.1, f64::INFINITY, 1.5];
    let read = back(large).unwrap();
    assert_eq!(read.map(f64::to_bits), large.map(f64::to_bits));
}

/// Written as bytes, and read without telling what is expected.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Id(pub(super) Vec<u8>);

impl Serialize for Id {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for Id {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Bytes;
        impl serde::de::Visitor<'_> for Bytes {
            type Value = Id;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E>(self, bytes: &[u8]) -> Result<Id, E> {
                Ok(Id(bytes.to_vec()))
            }
        }
        deserializer.deserialize_any(Bytes)
    }
}

#[test]
fn bytes_and_keys_that_are_not_text_come_back() {
    let id = Id(vec![0, 1, 255]);
    comes_back((id.clone(), Id(Vec::new()), Some(id.clone())));
    comes_back(BTreeMap::from([(-1_i64, id.clone()), (70_000, id.clone())]));
    comes_back(BTreeMap::from([((1_u8, 'x'), 1_u8), ((2, 'y'), 2)]));
    comes_back(BTreeMap::from([
        (Plain::Empty, 1),
        (Plain::Two(1, false), 2),
    ]));
    comes_back(BTreeMap::from([(id, 1_u8)]));
    comes_back(BTreeMap::from([(None, 1), (Some(Newtype(5)), 2)]));
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum Large {
    Number(i128),
}

/// Serde itself does not carry these through a type without a fixed tag.
#[test]
fn a_large_number_in_an_untagged_type_is_an_error() {
    back(Large::Number(i128::MIN)).unwrap_err();
}
