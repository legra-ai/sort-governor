//! Values that nest as deep as the CBOR form of earlier versions allowed.

use std::collections::BTreeMap;
use std::fmt::Debug;

use serde::de::DeserializeOwned;
use serde::{
    Deserialize,
    Serialize,
};

use super::back;
use super::shapes::Id;

/// A type that can hold itself.
trait Nested: Debug + PartialEq + Serialize + DeserializeOwned + Send + 'static {
    /// The deepest value that came back from CBOR.
    const DEEPEST: usize;
    const END: Self;

    fn around(inner: Self) -> Self;

    fn nested(depth: usize) -> Self {
        (0..depth).fold(Self::END, |inner, _| Self::around(inner))
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct List(Vec<List>);

impl Nested for List {
    const DEEPEST: usize = 254;
    const END: Self = Self(Vec::new());

    fn around(inner: Self) -> Self {
        Self(vec![inner])
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Optional {
    of: Option<Box<Optional>>,
}

impl Nested for Optional {
    const DEEPEST: usize = 254;
    const END: Self = Self { of: None };

    fn around(inner: Self) -> Self {
        Self {
            of: Some(Box::new(inner)),
        }
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
enum Newtype {
    End,
    In(Box<Newtype>),
}

impl Nested for Newtype {
    const DEEPEST: usize = 254;
    const END: Self = Self::End;

    fn around(inner: Self) -> Self {
        Self::In(Box::new(inner))
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
enum Fields {
    End,
    In { of: Box<Fields> },
}

impl Nested for Fields {
    const DEEPEST: usize = 127;
    const END: Self = Self::End;

    fn around(inner: Self) -> Self {
        Self::In {
            of: Box::new(inner),
        }
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum Untagged {
    End(u8),
    In(Vec<Untagged>),
}

impl Nested for Untagged {
    const DEEPEST: usize = 255;
    const END: Self = Self::End(1);

    fn around(inner: Self) -> Self {
        Self::In(vec![inner])
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
enum Internal {
    End,
    In { of: Box<Internal> },
}

impl Nested for Internal {
    const DEEPEST: usize = 254;
    const END: Self = Self::End;

    fn around(inner: Self) -> Self {
        Self::In {
            of: Box::new(inner),
        }
    }
}

/// On a worker of Tokio with the usual stack, where a sort reads its rows.
fn nests_as_deep_as_before<T: Nested>() {
    const STACK_BYTES: usize = 2 << 20;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_stack_size(STACK_BYTES)
        .build()
        .unwrap();
    let reading = runtime.spawn(async {
        assert_eq!(back(T::nested(T::DEEPEST)), Ok(T::nested(T::DEEPEST)));
        // The enums themselves may nest one level deeper than before.
        back(T::nested(T::DEEPEST + 2)).unwrap_err();
    });
    runtime.block_on(reading).unwrap();
}

#[test]
fn a_value_nests_as_deep_as_before_and_no_deeper() {
    nests_as_deep_as_before::<List>();
    nests_as_deep_as_before::<Optional>();
    nests_as_deep_as_before::<Newtype>();
    nests_as_deep_as_before::<Fields>();
    nests_as_deep_as_before::<Untagged>();
    nests_as_deep_as_before::<Internal>();
}

type Lists = ([Vec<u8>; 3], [BTreeMap<u32, u32>; 3]);
type Numbers = ([u64; 5], [i64; 5], (f32, f64, i128, bool, ()));

/// Values of every kind and size, with one behind them that nests.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Behind(Numbers, [String; 4], [Id; 3], Lists, Newtype);

impl Behind {
    fn nested(depth: usize) -> Self {
        Self(
            (
                [0, 200, 60_000, 1 << 20, u64::MAX],
                [-1, -100, -30_000, -(1 << 20), i64::MIN],
                (0.5, 0.5, i128::MIN, true, ()),
            ),
            [5, 40, 300, 70_000].map(|length| "x".repeat(length)),
            // Each byte would be an array if it were not stepped over.
            [5, 300, 70_000].map(|length| Id(vec![0x91; length])),
            (
                [3, 20, 70_000].map(|length| vec![7; length]),
                [3, 20, 70_000].map(|length| (0..length).map(|at| (at, at)).collect()),
            ),
            Newtype::nested(depth),
        )
    }
}

/// The depth is only right if everything before it is stepped over exactly.
#[test]
fn the_depth_is_found_behind_every_kind_of_value() {
    // The row and `Behind` are the other two of the 256 levels.
    assert_eq!(back(Behind::nested(254)), Ok(Behind::nested(254)));
    let error = back(Behind::nested(255)).unwrap_err();
    assert_eq!(error, "the row nests deeper than 256 levels");
}
