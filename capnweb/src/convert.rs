//! Converting Rust types to and from values with serde. The rules users
//! need are documented on [`to_value`] and [`from_value`].
//!
//! # Capabilities
//!
//! Serde's data model has no place for capabilities or JS-only types, so a
//! [`Value`] that is not plain data crosses serde through a side channel:
//! - Serializing: the value is encoded on its own, handed over through a
//!   thread-local and announced as a newtype struct named [`MAGIC`], which
//!   [`ValueSerializer`] recognizes.
//! - Deserializing: the value is parked in a thread-local table for the
//!   duration of the call and presented as nested newtype structs around its
//!   index (see [`visit_parked`]). Data from a peer cannot produce that
//!   shape.

use std::cell::RefCell;
use std::fmt;

use indexmap::IndexMap;
use serde::de::value::MapAccessDeserializer;
use serde::de::{
    self, DeserializeSeed, Deserializer, IntoDeserializer, MapAccess, SeqAccess, Visitor,
};
use serde::ser::{self, Serialize, Serializer};

use crate::encode::Encoder;
use crate::fetch::{Request, Response};
use crate::js::{self, BigInt, Bytes, BytesKind, RegExp};
use crate::stream::{ReadableStream, WritableStream};
use crate::stub::{Promise, Ref, Stub};
use crate::value::{Error, Value};

/// The newtype name that marks a value crossing serde whole.
const MAGIC: &str = "$capnweb::Value";

/// The newtype struct name under which `MaybeUndefined` asks to tell
/// `undefined` (visited as unit) from any other value (visited as a newtype
/// struct).
pub(crate) const MAYBE_UNDEFINED: &str = "$capnweb::MaybeUndefined";

/// Values that JS calls a safe integer can be visited as integers.
const MAX_SAFE_INTEGER: f64 = 9007199254740991.0;

// ---------------------------------------------------------------------------
// Public entry points

/// Converts a Rust value to a [`Value`], as a peer would receive it.
///
/// Serde types map to JS as follows:
/// - Numbers become JS numbers.
/// - `None` becomes `null`, and `()` becomes `undefined`. To leave a field
///   out entirely, use `skip_serializing_if`.
/// - [`Bytes`] and `serde_bytes::ByteBuf` become a `Uint8Array`. A plain
///   `Vec<u8>` becomes an array of numbers.
/// - The other types of [`js`] and [`Error`] become the JS types they name.
///   [`js::Map`] and [`js::Set`] become a `Map` and a `Set`.
/// - Maps and structs become objects.
/// - Enums are externally tagged, as in `serde_json`.
///
/// Fields may also hold values that serde's data model can't express, like
/// a [`Stub`], a [`Promise`], a stream, a [`Value`], or one of the [`js`]
/// types. These only work with this crate's own conversions: [`to_value`],
/// [`from_value`], [`from_args`], and call arguments. Other serde formats,
/// like `serde_json`, can't serialize them, and can only deserialize a
/// `Value` that holds plain data.
pub fn to_value<T: Serialize + ?Sized>(value: &T) -> crate::Result<Value> {
    let mut e = Encoder::deferred();
    e.raw("[");
    serialize_into(&mut e, value).map_err(type_error)?;
    e.raw("]");
    let encoded = e.into_encoded().map_err(type_error)?;
    let mut values = encoded.into_values().map_err(type_error)?;
    Ok(values.pop().expect("one value was written"))
}

/// Converts a [`Value`] to a Rust type.
///
/// A `Uint8Array` can be read as [`Bytes`], `serde_bytes::ByteBuf`, or
/// `Vec<u8>`.
///
/// # Untagged enums
///
/// Serde tries the variants of an untagged enum in order and uses the first
/// one that accepts the value, so list stricter variants first:
/// - List string variants before `ByteBuf`, because `ByteBuf` also accepts
///   a string.
/// - Use [`Bytes`] rather than `Vec<u8>` or `String`. Both accept bytes, and
///   `String` loses any bytes that aren't valid UTF-8.
/// - List capability variants before any newtype that wraps another
///   newtype, such as `struct Outer(Inner); struct Inner(u64);`. A
///   capability is presented as two nested newtypes, so such a variant
///   would accept it as a meaningless number.
pub fn from_value<T: de::DeserializeOwned>(value: Value) -> crate::Result<T> {
    with_table(|| T::deserialize(ValueDeserializer(value))).map_err(type_error)
}

/// Converts the arguments of a call to a tuple `T`.
///
/// Missing arguments are `undefined` and extra ones are ignored, as for a
/// JS function. Values are read as [`from_value`] reads them.
///
/// ```
/// use cgamesplay_capnweb::{Value, from_args};
///
/// let path = || Value::String("/tmp".into());
///
/// // Every argument present.
/// let args = vec![path(), Value::Number(10.0)];
/// let parsed: (String, Option<f64>) = from_args(args).unwrap();
/// assert_eq!(parsed, ("/tmp".into(), Some(10.0)));
///
/// // A missing argument is `undefined`, which an `Option` reads as `None`.
/// let parsed: (String, Option<f64>) = from_args(vec![path()]).unwrap();
/// assert_eq!(parsed, ("/tmp".into(), None));
///
/// // Extra arguments are ignored.
/// let args = vec![path(), Value::Number(10.0), Value::Bool(true)];
/// let parsed: (String,) = from_args(args).unwrap();
/// assert_eq!(parsed, ("/tmp".into(),));
///
/// // A missing argument that can't be `undefined` is an error.
/// assert!(from_args::<(String, f64)>(vec![path()]).is_err());
/// ```
pub fn from_args<T: de::DeserializeOwned>(args: Vec<Value>) -> crate::Result<T> {
    with_table(|| T::deserialize(ArgsDeserializer(args))).map_err(type_error)
}

fn serialize_into<T: Serialize + ?Sized>(e: &mut Encoder<'_>, value: &T) -> Result<(), SerdeError> {
    value.serialize(ValueSerializer { e })
}

impl Encoder<'_> {
    /// Writes `value` with serde. A failure is reported when the text is
    /// finished.
    pub(crate) fn serialize<T: Serialize + ?Sized>(&mut self, value: &T) {
        if let Err(e) = serialize_into(self, value) {
            self.misplaced(e.to_string());
        }
    }
}

fn type_error(e: impl fmt::Display) -> Box<Error> {
    Box::new(Error::type_error(e.to_string()))
}

// ---------------------------------------------------------------------------
// Errors

/// A failure to convert, with the path to where it happened.
#[derive(Debug)]
pub(crate) struct SerdeError {
    path: Vec<String>,
    message: String,
}

impl SerdeError {
    fn at(mut self, segment: impl fmt::Display) -> Self {
        self.path.insert(0, segment.to_string());
        self
    }
}

impl fmt::Display for SerdeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.path.is_empty() {
            write!(f, "{}: ", self.path.join("."))?;
        }
        f.write_str(&self.message)
    }
}

impl std::error::Error for SerdeError {}

impl ser::Error for SerdeError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        SerdeError {
            path: Vec::new(),
            message: msg.to_string(),
        }
    }
}

impl de::Error for SerdeError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        <Self as ser::Error>::custom(msg)
    }
}

// ---------------------------------------------------------------------------
// Values crossing serde whole

thread_local! {
    /// The encoded value being handed to [`ValueSerializer`].
    static WHOLE: RefCell<Option<Encoder<'static>>> = const { RefCell::new(None) };
    /// Values parked by the current deserialization.
    static PARKED: RefCell<Vec<Option<Value>>> = const { RefCell::new(Vec::new()) };
}

/// Serializes, whole, the value that `write` encodes. Only
/// [`ValueSerializer`] accepts it.
fn serialize_whole<S: Serializer>(
    s: S,
    write: impl FnOnce(&mut Encoder<'static>),
) -> Result<S::Ok, S::Error> {
    struct Foreign;
    impl Serialize for Foreign {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(ser::Error::custom(
                "Cap'n Web values can only be serialized by cgamesplay_capnweb",
            ))
        }
    }
    let mut e = Encoder::deferred();
    write(&mut e);
    WHOLE.set(Some(e));
    let result = s.serialize_newtype_struct(MAGIC, &Foreign);
    WHOLE.take();
    result
}

/// Runs `f` with an empty table of parked values, dropping whatever it
/// leaves there.
fn with_table<T>(f: impl FnOnce() -> T) -> T {
    let outer = PARKED.take();
    let result = f();
    PARKED.set(outer);
    result
}

fn park(value: Value) -> usize {
    PARKED.with_borrow_mut(|parked| {
        parked.push(Some(value));
        parked.len() - 1
    })
}

/// Takes the parked value at `index`, unless `check` refuses it.
fn take_parked<E: de::Error>(
    index: usize,
    check: impl FnOnce(&Value) -> Result<(), E>,
) -> Result<Value, E> {
    PARKED.with_borrow_mut(|parked| {
        let slot = parked
            .get_mut(index)
            .ok_or_else(|| E::custom("unknown parked value"))?;
        check(
            slot.as_ref()
                .ok_or_else(|| E::custom("value already taken"))?,
        )?;
        Ok(slot.take().expect("checked"))
    })
}

/// Names the type of `value` for error messages.
fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Undefined => "undefined",
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::BigInt(_) => "bigint",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
        Value::Bytes(_) => "bytes",
        Value::Date(_) => "Date",
        Value::RegExp(_) => "RegExp",
        Value::Url(_) => "URL",
        Value::Error(_) => "Error",
        Value::Set(_) => "Set",
        Value::Map(_) => "Map",
        Value::Blob(_) => "Blob",
        Value::Headers(_) => "Headers",
        Value::Request(_) => "Request",
        Value::Response(_) => "Response",
        Value::Ref(Ref::Stub(_)) => "stub",
        Value::Ref(Ref::Promise(_)) => "promise",
        Value::Ref(Ref::Writable(_)) => "WritableStream",
        Value::Ref(Ref::Readable(_)) => "ReadableStream",
    }
}

/// Reads the index of a parked value from inside its outer newtype (see
/// [`visit_parked`]).
fn parked_index<'de, D: Deserializer<'de>>(
    d: D,
    expected: &'static str,
) -> Result<usize, D::Error> {
    struct IndexVisitor(&'static str);
    impl<'de> Visitor<'de> for IndexVisitor {
        type Value = usize;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }

        fn visit_newtype_struct<D: Deserializer<'de>>(self, d: D) -> Result<usize, D::Error> {
            Ok(<u64 as de::Deserialize>::deserialize(d)? as usize)
        }
    }
    d.deserialize_any(IndexVisitor(expected))
}

/// Deserializes a parked value whole, if `accept` takes it. The value stays
/// parked when it is refused, so that another variant of an untagged enum
/// can still take it.
fn deserialize_whole<'de, D: Deserializer<'de>, T>(
    d: D,
    expected: &'static str,
    accept: fn(&Value) -> bool,
    convert: fn(Value) -> T,
) -> Result<T, D::Error> {
    struct WholeVisitor<T> {
        expected: &'static str,
        accept: fn(&Value) -> bool,
        convert: fn(Value) -> T,
    }
    impl<'de, T> Visitor<'de> for WholeVisitor<T> {
        type Value = T;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.expected)
        }

        fn visit_newtype_struct<D: Deserializer<'de>>(self, d: D) -> Result<T, D::Error> {
            let index = parked_index(d, self.expected)?;
            let value = take_parked(index, |value| match (self.accept)(value) {
                true => Ok(()),
                false => Err(de::Error::invalid_type(
                    de::Unexpected::Other(type_name(value)),
                    &self,
                )),
            })?;
            Ok((self.convert)(value))
        }
    }
    d.deserialize_newtype_struct(
        MAGIC,
        WholeVisitor {
            expected,
            accept,
            convert,
        },
    )
}

macro_rules! ref_serde {
    ($ty:ty, $variant:ident, $expected:literal) => {
        impl Serialize for $ty {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                serialize_whole(s, |e| e.reference(Ref::$variant(self.clone())))
            }
        }

        impl<'de> de::Deserialize<'de> for $ty {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                deserialize_whole(
                    d,
                    $expected,
                    |v| matches!(v, Value::Ref(Ref::$variant(_))),
                    |v| match v {
                        Value::Ref(Ref::$variant(r)) => r,
                        _ => unreachable!("accepted"),
                    },
                )
            }
        }
    };
}

ref_serde!(Stub, Stub, "a stub");
ref_serde!(Promise, Promise, "a promise");
ref_serde!(WritableStream, Writable, "a WritableStream");
ref_serde!(ReadableStream, Readable, "a ReadableStream");

/// Serde for a JS type that a [`Value`] variant holds, carried whole as that
/// variant. `$wrap` and `$unwrap` convert between the type and the
/// variant's contents.
macro_rules! whole_serde {
    ($ty:ty, $variant:ident, $expected:literal, $wrap:expr, $unwrap:expr) => {
        impl Serialize for $ty {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                let value = Value::$variant($wrap(self.clone()));
                serialize_whole(s, |e| e.value(&value))
            }
        }

        impl<'de> de::Deserialize<'de> for $ty {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                deserialize_whole(
                    d,
                    $expected,
                    |v| matches!(v, Value::$variant(_)),
                    |v| match v {
                        Value::$variant(inner) => $unwrap(inner),
                        _ => unreachable!("accepted"),
                    },
                )
            }
        }
    };
    ($ty:ty, $variant:ident, $expected:literal) => {
        whole_serde!($ty, $variant, $expected, |v| v, |v| v);
    };
    ($ty:ty, $variant:ident, $expected:literal, boxed) => {
        whole_serde!($ty, $variant, $expected, Box::new, |v: Box<$ty>| *v);
    };
}

whole_serde!(BigInt, BigInt, "a bigint");
whole_serde!(RegExp, RegExp, "a RegExp");
whole_serde!(js::Date, Date, "a Date");
whole_serde!(js::Url, Url, "a URL");
whole_serde!(js::Headers, Headers, "a Headers");
whole_serde!(js::Blob, Blob, "a Blob");
whole_serde!(Request, Request, "a Request", boxed);
whole_serde!(Response, Response, "a Response", boxed);
whole_serde!(Error, Error, "an Error", boxed);

impl<K: Serialize, V: Serialize> Serialize for js::Map<K, V> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let entries = self
            .0
            .iter()
            .map(|(k, v)| Ok((to_value(k)?, to_value(v)?)))
            .collect::<crate::Result<_>>()
            .map_err(|e| ser::Error::custom(e.message))?;
        serialize_whole(s, |e| e.value(&Value::Map(js::Map(entries))))
    }
}

impl<'de, K: de::DeserializeOwned, V: de::DeserializeOwned> de::Deserialize<'de> for js::Map<K, V> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        deserialize_entries(d, "a Map", |value| match value {
            Value::Map(js::Map(entries)) => Some(
                entries
                    .into_iter()
                    .map(|(k, v)| Ok((from_value(k)?, from_value(v)?)))
                    .collect::<crate::Result<_>>()
                    .map(js::Map),
            ),
            _ => None,
        })
    }
}

impl<T: Serialize> Serialize for js::Set<T> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let items = self
            .0
            .iter()
            .map(to_value)
            .collect::<crate::Result<_>>()
            .map_err(|e| ser::Error::custom(e.message))?;
        serialize_whole(s, |e| e.value(&Value::Set(js::Set(items))))
    }
}

impl<'de, T: de::DeserializeOwned> de::Deserialize<'de> for js::Set<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        deserialize_entries(d, "a Set", |value| match value {
            Value::Set(js::Set(items)) => Some(
                items
                    .into_iter()
                    .map(from_value)
                    .collect::<crate::Result<_>>()
                    .map(js::Set),
            ),
            _ => None,
        })
    }
}

/// Deserializes a parked collection whole, converting its entries with
/// `convert`, which returns `None` for a value of another type. The value
/// stays parked unless every entry converts, so that another variant of an
/// untagged enum can still take it.
fn deserialize_entries<'de, D: Deserializer<'de>, T>(
    d: D,
    expected: &'static str,
    convert: fn(Value) -> Option<crate::Result<T>>,
) -> Result<T, D::Error> {
    struct EntriesVisitor<T> {
        expected: &'static str,
        convert: fn(Value) -> Option<crate::Result<T>>,
    }
    impl<'de, T> Visitor<'de> for EntriesVisitor<T> {
        type Value = T;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.expected)
        }

        fn visit_newtype_struct<D: Deserializer<'de>>(self, d: D) -> Result<T, D::Error> {
            let index = parked_index(d, self.expected)?;
            let value = PARKED.with_borrow(|parked| parked.get(index).cloned().flatten());
            let value = value.ok_or_else(|| de::Error::custom("unknown parked value"))?;
            let found = type_name(&value);
            let converted = match (self.convert)(value) {
                Some(Ok(t)) => t,
                Some(Err(e)) => return Err(de::Error::custom(e.message)),
                None => {
                    return Err(de::Error::invalid_type(de::Unexpected::Other(found), &self));
                }
            };
            take_parked(index, |_| Ok::<_, D::Error>(()))?;
            Ok(converted)
        }
    }
    d.deserialize_newtype_struct(MAGIC, EntriesVisitor { expected, convert })
}

/// A `Uint8Array` serializes as serde bytes; other kinds cross whole, so only
/// this crate can serialize them.
impl Serialize for Bytes {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.kind {
            None | Some(BytesKind::Uint8Array) => s.serialize_bytes(&self.data),
            Some(kind) => serialize_whole(s, |e| e.bytes_of_kind(&self.data, Some(kind))),
        }
    }
}

/// Reads any byte container, or a sequence of bytes, as a `Uint8Array`.
impl<'de> de::Deserialize<'de> for Bytes {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct BytesVisitor;
        impl<'de> Visitor<'de> for BytesVisitor {
            type Value = Bytes;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E>(self, b: &[u8]) -> Result<Bytes, E> {
                Ok(uint8_array(b.to_vec()))
            }
            fn visit_byte_buf<E>(self, b: Vec<u8>) -> Result<Bytes, E> {
                Ok(uint8_array(b))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Bytes, A::Error> {
                let mut data = Vec::new();
                while let Some(b) = seq.next_element()? {
                    data.push(b);
                }
                Ok(uint8_array(data))
            }
        }
        d.deserialize_byte_buf(BytesVisitor)
    }
}

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        serialize_whole(s, |e| e.value(self))
    }
}

/// Deserializing a value from a buffer (as for untagged enums) keeps only
/// what serde's data model holds: plain data and parked values.
impl<'de> de::Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_newtype_struct(MAGIC, AnyValueVisitor { unwrapped: false })
    }
}

struct AnyValueVisitor {
    /// Whether the outer newtype of a parked value has been visited.
    unwrapped: bool,
}

impl<'de> Visitor<'de> for AnyValueVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any value")
    }

    fn visit_bool<E>(self, b: bool) -> Result<Value, E> {
        Ok(Value::Bool(b))
    }
    fn visit_i64<E>(self, n: i64) -> Result<Value, E> {
        Ok(Value::Number(n as f64))
    }
    fn visit_u64<E>(self, n: u64) -> Result<Value, E> {
        Ok(Value::Number(n as f64))
    }
    fn visit_f64<E>(self, n: f64) -> Result<Value, E> {
        Ok(Value::Number(n))
    }
    fn visit_str<E>(self, s: &str) -> Result<Value, E> {
        Ok(Value::String(s.to_owned()))
    }
    fn visit_string<E>(self, s: String) -> Result<Value, E> {
        Ok(Value::String(s))
    }
    fn visit_bytes<E>(self, b: &[u8]) -> Result<Value, E> {
        Ok(Value::Bytes(uint8_array(b.to_vec())))
    }
    fn visit_byte_buf<E>(self, b: Vec<u8>) -> Result<Value, E> {
        Ok(Value::Bytes(uint8_array(b)))
    }
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Undefined)
    }
    fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        de::Deserialize::deserialize(d)
    }
    fn visit_newtype_struct<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        if !self.unwrapped {
            return d.deserialize_any(AnyValueVisitor { unwrapped: true });
        }
        let index = <u64 as de::Deserialize>::deserialize(d)? as usize;
        take_parked(index, |_| Ok(()))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element()? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut fields = IndexMap::new();
        while let Some(key) = map.next_key::<String>()? {
            fields.insert(key, map.next_value()?);
        }
        Ok(Value::Object(fields))
    }
}

// ---------------------------------------------------------------------------
// Serializing into an encoder

/// Writes serde data as wire JSON, following the mapping documented on
/// [`to_value`].
struct ValueSerializer<'e, 'a> {
    e: &'e mut Encoder<'a>,
}

/// Writes the items of an array, or the fields of an object, and closes it.
struct Compound<'e, 'a> {
    e: &'e mut Encoder<'a>,
    first: bool,
    /// Text that closes the compound.
    close: &'static str,
    /// The key of the map entry being written.
    key: String,
}

impl Compound<'_, '_> {
    fn separate(&mut self) {
        if !self.first {
            self.e.raw(",");
        }
        self.first = false;
    }

    fn item<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeError> {
        self.separate();
        serialize_into(self.e, value)
    }

    fn field<T: Serialize + ?Sized>(&mut self, key: &str, value: &T) -> Result<(), SerdeError> {
        self.separate();
        self.e.string(key);
        self.e.raw(":");
        serialize_into(self.e, value).map_err(|e| e.at(key))
    }

    fn finish(self) -> Result<(), SerdeError> {
        self.e.raw(self.close);
        Ok(())
    }
}

impl<'e, 'a> ValueSerializer<'e, 'a> {
    fn compound(self, open: &str, close: &'static str) -> Compound<'e, 'a> {
        self.e.raw(open);
        Compound {
            e: self.e,
            first: true,
            close,
            key: String::new(),
        }
    }

    /// Opens `{variant: ...`, for an enum variant with data.
    fn variant(self, variant: &str) -> Self {
        self.e.raw("{");
        self.e.string(variant);
        self.e.raw(":");
        self
    }
}

/// Serializes each integer type as a JS number, which rounds integers beyond
/// 2^53.
macro_rules! numbers {
    ($($method:ident($ty:ty))*) => {$(
        fn $method(self, v: $ty) -> Result<(), SerdeError> {
            self.serialize_f64(v as f64)
        }
    )*};
}

impl<'e, 'a> Serializer for ValueSerializer<'e, 'a> {
    type Ok = ();
    type Error = SerdeError;
    type SerializeSeq = Compound<'e, 'a>;
    type SerializeTuple = Compound<'e, 'a>;
    type SerializeTupleStruct = Compound<'e, 'a>;
    type SerializeTupleVariant = Compound<'e, 'a>;
    type SerializeMap = Compound<'e, 'a>;
    type SerializeStruct = Compound<'e, 'a>;
    type SerializeStructVariant = Compound<'e, 'a>;

    fn serialize_bool(self, v: bool) -> Result<(), SerdeError> {
        self.e.bool(v);
        Ok(())
    }
    numbers! {
        serialize_i8(i8) serialize_i16(i16) serialize_i32(i32) serialize_i64(i64)
        serialize_u8(u8) serialize_u16(u16) serialize_u32(u32) serialize_u64(u64)
        serialize_f32(f32)
    }
    fn serialize_f64(self, v: f64) -> Result<(), SerdeError> {
        self.e.number(v);
        Ok(())
    }
    fn serialize_char(self, v: char) -> Result<(), SerdeError> {
        self.serialize_str(v.encode_utf8(&mut [0; 4]))
    }
    fn serialize_str(self, v: &str) -> Result<(), SerdeError> {
        self.e.string(v);
        Ok(())
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<(), SerdeError> {
        self.e.bytes(v);
        Ok(())
    }
    fn serialize_none(self) -> Result<(), SerdeError> {
        self.e.null();
        Ok(())
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), SerdeError> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<(), SerdeError> {
        self.e.undefined();
        Ok(())
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<(), SerdeError> {
        self.serialize_unit()
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<(), SerdeError> {
        self.serialize_str(variant)
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<(), SerdeError> {
        if name == MAGIC {
            let Some(whole) = WHOLE.take() else {
                return Err(ser::Error::custom(format!(
                    "{MAGIC} is serialized only by cgamesplay_capnweb"
                )));
            };
            self.e.append(whole);
            return Ok(());
        }
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), SerdeError> {
        let s = self.variant(variant);
        serialize_into(s.e, value).map_err(|e| e.at(variant))?;
        s.e.raw("}");
        Ok(())
    }
    fn serialize_seq(self, _: Option<usize>) -> Result<Compound<'e, 'a>, SerdeError> {
        Ok(self.compound("[[", "]]"))
    }
    fn serialize_tuple(self, _: usize) -> Result<Compound<'e, 'a>, SerdeError> {
        Ok(self.compound("[[", "]]"))
    }
    fn serialize_tuple_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Compound<'e, 'a>, SerdeError> {
        Ok(self.compound("[[", "]]"))
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<Compound<'e, 'a>, SerdeError> {
        Ok(self.variant(variant).compound("[[", "]]}"))
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Compound<'e, 'a>, SerdeError> {
        Ok(self.compound("{", "}"))
    }
    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Compound<'e, 'a>, SerdeError> {
        Ok(self.compound("{", "}"))
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<Compound<'e, 'a>, SerdeError> {
        Ok(self.variant(variant).compound("{", "}}"))
    }
}

macro_rules! compound {
    ($($trait:ident :: $method:ident($($key:ident)?) => $write:ident;)*) => {$(
        impl ser::$trait for Compound<'_, '_> {
            type Ok = ();
            type Error = SerdeError;
            fn $method<T: Serialize + ?Sized>(
                &mut self,
                $($key: &'static str,)?
                value: &T,
            ) -> Result<(), SerdeError> {
                self.$write($($key,)? value)
            }
            fn end(self) -> Result<(), SerdeError> {
                self.finish()
            }
        }
    )*};
}

compound! {
    SerializeSeq::serialize_element() => item;
    SerializeTuple::serialize_element() => item;
    SerializeTupleStruct::serialize_field() => item;
    SerializeTupleVariant::serialize_field() => item;
    SerializeStruct::serialize_field(key) => field;
    SerializeStructVariant::serialize_field(key) => field;
}

/// Writes a map as an object. Keys must serialize as strings.
impl ser::SerializeMap for Compound<'_, '_> {
    type Ok = ();
    type Error = SerdeError;
    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), SerdeError> {
        // Numbers are keys as JS converts them to strings; serde_json takes
        // the same keys, and refuses values only this crate can serialize.
        match serde_json::to_value(key).map_err(ser::Error::custom)? {
            serde_json::Value::String(key) => self.key = key,
            serde_json::Value::Number(n) => self.key = n.to_string(),
            _ => {
                return Err(ser::Error::custom(
                    "object keys must be strings or integers",
                ));
            }
        }
        Ok(())
    }
    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeError> {
        let key = std::mem::take(&mut self.key);
        self.field(&key, value)
    }
    fn end(self) -> Result<(), SerdeError> {
        self.finish()
    }
}

// ---------------------------------------------------------------------------
// Deserializing from a value

/// Presents an owned value to serde.
struct ValueDeserializer(Value);

fn visit_number<'de, V: Visitor<'de>>(n: f64, visitor: V) -> Result<V::Value, SerdeError> {
    let integral = n.fract() == 0.0 && n.abs() <= MAX_SAFE_INTEGER;
    if integral && n >= 0.0 {
        visitor.visit_u64(n as u64)
    } else if integral {
        visitor.visit_i64(n as i64)
    } else {
        visitor.visit_f64(n)
    }
}

/// Presents a parked value as a newtype around a newtype around its index.
/// Asked for a newtype, serde's buffer (as for untagged enums) unwraps a
/// buffered newtype but presents any other data as one, so only the inner
/// newtype tells a parked value from plain data.
fn visit_parked<'de, V: Visitor<'de>>(value: Value, visitor: V) -> Result<V::Value, SerdeError> {
    let index = park(value) as u64;
    visitor.visit_newtype_struct(ParkedIndex(index))
}

/// The inner newtype of a parked value.
struct ParkedIndex(u64);

impl<'de> Deserializer<'de> for ParkedIndex {
    type Error = SerdeError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeError> {
        visitor.visit_newtype_struct(self.0.into_deserializer())
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct enum identifier ignored_any
    }
}

impl<'de> Deserializer<'de> for ValueDeserializer {
    type Error = SerdeError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeError> {
        match self.0 {
            Value::Undefined | Value::Null => visitor.visit_unit(),
            Value::Bool(b) => visitor.visit_bool(b),
            Value::Number(n) => visit_number(n, visitor),
            Value::String(s) => visitor.visit_string(s),
            Value::Array(items) => visit_seq(items, visitor),
            Value::Object(fields) => visitor.visit_map(ObjectAccess {
                fields: fields.into_iter(),
                key: None,
            }),
            Value::Bytes(b) => visitor.visit_byte_buf(b.data),
            other => visit_parked(other, visitor),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeError> {
        match self.0 {
            Value::Undefined | Value::Null => visitor.visit_none(),
            other => visitor.visit_some(ValueDeserializer(other)),
        }
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeError> {
        match self.0 {
            // So that `Vec<u8>` reads a `Uint8Array` without serde_bytes.
            Value::Bytes(b) => visit_seq(
                b.data
                    .into_iter()
                    .map(|b| Value::Number(b.into()))
                    .collect(),
                visitor,
            ),
            other => ValueDeserializer(other).deserialize_any(visitor),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, SerdeError> {
        match (name, self.0) {
            (MAGIC, value) => visit_parked(value, visitor),
            (MAYBE_UNDEFINED, Value::Undefined) => visitor.visit_unit(),
            (_, value) => visitor.visit_newtype_struct(ValueDeserializer(value)),
        }
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, SerdeError> {
        match self.0 {
            Value::String(variant) => visitor.visit_enum(variant.into_deserializer()),
            Value::Object(fields) => visitor.visit_enum(MapAccessDeserializer::new(ObjectAccess {
                fields: fields.into_iter(),
                key: None,
            })),
            _ => Err(de::Error::custom(
                "expected a string or an object with one key",
            )),
        }
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct tuple tuple_struct map struct identifier
        ignored_any
    }
}

fn visit_seq<'de, V: Visitor<'de>>(items: Vec<Value>, visitor: V) -> Result<V::Value, SerdeError> {
    visitor.visit_seq(SeqDeserializer {
        items: items.into_iter(),
        index: 0,
        label: "",
        pad: 0,
    })
}

/// The items of an array, or the arguments of a call.
struct SeqDeserializer {
    items: std::vec::IntoIter<Value>,
    /// The index of the next item.
    index: usize,
    /// Prefixes the index in error paths.
    label: &'static str,
    /// Items still to be presented as `undefined` once `items` runs out.
    pad: usize,
}

impl<'de> SeqAccess<'de> for SeqDeserializer {
    type Error = SerdeError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, SerdeError> {
        let item = match self.items.next() {
            Some(item) => item,
            None if self.pad > 0 => {
                self.pad -= 1;
                Value::Undefined
            }
            None => return Ok(None),
        };
        let index = self.index;
        self.index += 1;
        seed.deserialize(ValueDeserializer(item))
            .map(Some)
            .map_err(|e| e.at(format!("{}{index}", self.label)))
    }
}

struct ObjectAccess {
    fields: indexmap::map::IntoIter<String, Value>,
    key: Option<(String, Value)>,
}

impl<'de> MapAccess<'de> for ObjectAccess {
    type Error = SerdeError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, SerdeError> {
        let Some((key, value)) = self.fields.next() else {
            return Ok(None);
        };
        let result = seed.deserialize(key.as_str().into_deserializer());
        self.key = Some((key, value));
        result.map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, SerdeError> {
        let (key, value) = self
            .key
            .take()
            .expect("serde reads a key before each value");
        seed.deserialize(ValueDeserializer(value))
            .map_err(|e| e.at(key))
    }
}

/// Presents the arguments of a call as a tuple.
struct ArgsDeserializer(Vec<Value>);

impl<'de> Deserializer<'de> for ArgsDeserializer {
    type Error = SerdeError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeError> {
        let len = self.0.len();
        self.deserialize_tuple(len, visitor)
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, SerdeError> {
        let mut args = self.0;
        args.truncate(len);
        let pad = len - args.len();
        visitor.visit_seq(SeqDeserializer {
            items: args.into_iter(),
            index: 0,
            label: "argument ",
            pad,
        })
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple_struct
        map struct enum identifier ignored_any
    }
}

fn uint8_array(data: Vec<u8>) -> Bytes {
    Bytes { data, kind: None }
}
