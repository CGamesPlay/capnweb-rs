//! JS types that the protocol can carry, represented as plain data.
//!
//! Each type holds what is needed to send its value across the wire
//! unchanged, and has little behavior of its own.

use std::fmt;
use std::str::FromStr;

pub use crate::fetch::{Body, Request, Response};
use crate::stream::ReadableStream;

/// A JS `bigint`.
///
/// The value is kept as canonical decimal text: an optional `-` followed by
/// digits with no leading zeros. It supports no arithmetic. To compute with
/// it, convert it to a built-in integer with `TryFrom`, or parse
/// [`as_str`](BigInt::as_str) into an arbitrary-precision integer type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BigInt(String);

/// The error returned when text is not a decimal integer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseBigIntError;

impl fmt::Display for ParseBigIntError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid decimal integer")
    }
}

impl std::error::Error for ParseBigIntError {}

impl FromStr for BigInt {
    type Err = ParseBigIntError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (negative, digits) = match s.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, s),
        };
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ParseBigIntError);
        }
        let digits = digits.trim_start_matches('0');
        Ok(BigInt(match (digits.is_empty(), negative) {
            (true, _) => "0".to_owned(),
            (false, true) => format!("-{digits}"),
            (false, false) => digits.to_owned(),
        }))
    }
}

impl BigInt {
    /// The canonical decimal text, for parsing into another integer type.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for BigInt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

macro_rules! bigint_conversions {
    ($($t:ty),*) => {$(
        impl From<$t> for BigInt {
            fn from(n: $t) -> Self {
                BigInt(n.to_string())
            }
        }

        impl TryFrom<&BigInt> for $t {
            /// Fails with an overflow kind when the value is out of range.
            type Error = std::num::ParseIntError;

            fn try_from(n: &BigInt) -> Result<Self, Self::Error> {
                n.0.parse()
            }
        }
    )*};
}

bigint_conversions!(i64, u64, i128, u128);

/// A byte container.
///
/// `kind` records which JS type it was (`Uint8Array` when absent), so it can
/// be reconstructed on the far side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bytes {
    pub data: Vec<u8>,
    pub kind: Option<BytesKind>,
}

/// Declares `BytesKind` with a variant per JS type, named as the type.
macro_rules! bytes_kinds {
    ($($kind:ident),* $(,)?) => {
        /// The JS byte container types.
        ///
        /// Multi-byte elements are little-endian.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum BytesKind {
            $($kind,)*
        }

        impl BytesKind {
            const ALL: &[BytesKind] = &[$(BytesKind::$kind),*];

            /// The JS type name, as used on the wire.
            pub fn name(self) -> &'static str {
                match self {
                    $(BytesKind::$kind => stringify!($kind),)*
                }
            }
        }
    };
}

bytes_kinds!(
    ArrayBuffer,
    DataView,
    Int8Array,
    Uint8Array,
    Uint8ClampedArray,
    Int16Array,
    Uint16Array,
    Int32Array,
    Uint32Array,
    BigInt64Array,
    BigUint64Array,
    Float32Array,
    Float64Array,
);

impl BytesKind {
    /// Looks up a kind by its JS type name.
    pub fn from_name(name: &str) -> Option<BytesKind> {
        Self::ALL.iter().copied().find(|k| k.name() == name)
    }

    /// The size in bytes of one element; the data length must be a multiple.
    pub fn element_size(self) -> usize {
        match self {
            BytesKind::Int16Array | BytesKind::Uint16Array => 2,
            BytesKind::Int32Array | BytesKind::Uint32Array | BytesKind::Float32Array => 4,
            BytesKind::BigInt64Array | BytesKind::BigUint64Array | BytesKind::Float64Array => 8,
            _ => 1,
        }
    }
}

/// A JS `RegExp`.
///
/// The pattern is kept as its `source` and `flags` strings. It is not
/// compiled or validated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegExp {
    pub source: String,
    pub flags: String,
}

/// A JS `Date`.
///
/// The value is milliseconds since the Unix epoch. An invalid date is NaN.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Date(pub f64);

/// A JS `URL`, as its serialized `href`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Url(pub String);

/// A JS `Map`, as entries in insertion order.
///
/// JS compares keys by identity or `SameValueZero`, which Rust types can't
/// always express, so the entries are kept as a list rather than hashed.
#[derive(Debug, Clone, PartialEq)]
pub struct Map<K, V>(pub Vec<(K, V)>);

/// A JS `Set`, in insertion order.
#[derive(Debug, Clone, PartialEq)]
pub struct Set<T>(pub Vec<T>);

/// JS `Headers`.
///
/// The name and value pairs are kept in order with duplicates, and are not
/// normalized.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Headers(pub Vec<(String, String)>);

/// A JS `Blob`.
///
/// Unlike JS, the blob does not need to be fully read before it can be
/// instantiated.
#[derive(Debug, Clone, PartialEq)]
pub struct Blob {
    /// The MIME type.
    pub kind: String,
    /// The bytes, as they arrive. A failure to deliver them is an error
    /// from the stream.
    pub body: ReadableStream,
}
