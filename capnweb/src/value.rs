use std::fmt;

use indexmap::IndexMap;

use crate::fetch::{Request, Response};
use crate::js::{self, BigInt, Bytes, RegExp};
use crate::stub::Ref;

/// Any value that can be sent over Cap'n Web.
///
/// This covers the JS types the protocol supports, plus references to
/// stubs, promises and streams. [`to_value`](crate::to_value) and
/// [`from_value`](crate::from_value) convert between it and Rust types.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Undefined,
    Null,
    Bool(bool),
    /// A JS number. Infinities and NaN are representable.
    Number(f64),
    BigInt(BigInt),
    String(String),
    Array(Vec<Value>),
    /// A plain JS object. Key order is preserved. Unlike JS, decoding keeps
    /// keys that name `Object.prototype` members, such as `__proto__`.
    Object(IndexMap<String, Value>),
    Bytes(Bytes),
    Date(js::Date),
    RegExp(RegExp),
    Url(js::Url),
    Error(Box<Error>),
    Set(js::Set<Value>),
    Map(js::Map<Value, Value>),
    Blob(js::Blob),
    Headers(js::Headers),
    Request(Box<Request>),
    Response(Box<Response>),
    /// A reference to a stub, promise, or stream.
    Ref(Ref),
}

impl Value {
    /// Describes the first promise in this value that is a Set element or a
    /// Map key, if any; or, if the value is going `to_peer`, the first such
    /// Blob.
    pub(crate) fn misplaced(&self, to_peer: bool) -> Option<&'static str> {
        let substituted = |value: &Value| {
            Substituted::of(value).filter(|s| to_peer || *s == Substituted::Promise)
        };
        match self {
            Value::Set(js::Set(elements)) => match elements.iter().find_map(substituted) {
                Some(s) => Some(s.in_set()),
                None => elements.iter().find_map(|v| v.misplaced(to_peer)),
            },
            Value::Map(js::Map(entries)) => {
                match entries.iter().find_map(|(key, _)| substituted(key)) {
                    Some(s) => Some(s.as_map_key()),
                    None => entries.iter().find_map(|(key, value)| {
                        key.misplaced(to_peer).or_else(|| value.misplaced(to_peer))
                    }),
                }
            }
            Value::Array(items) => items.iter().find_map(|v| v.misplaced(to_peer)),
            Value::Object(fields) => fields.values().find_map(|v| v.misplaced(to_peer)),
            Value::Error(error) => error.props.values().find_map(|v| v.misplaced(to_peer)),
            _ => None,
        }
    }
}

/// A value that a JS receiver replaces in its parent once it arrives, which
/// is not possible for a Set element or a Map key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Substituted {
    Promise,
    /// JS receives a Blob behind a promise, since its bytes are streamed.
    /// Only a peer substitutes it; a local object receives the Blob itself.
    Blob,
}

impl Substituted {
    pub(crate) fn of(value: &Value) -> Option<Substituted> {
        match value {
            Value::Ref(Ref::Promise(_)) => Some(Substituted::Promise),
            Value::Blob(_) => Some(Substituted::Blob),
            _ => None,
        }
    }

    pub(crate) fn in_set(self) -> &'static str {
        match self {
            Substituted::Promise => "Cannot pass a promise as an element of a Set.",
            Substituted::Blob => "Cannot serialize a Blob as an element of a Set.",
        }
    }

    pub(crate) fn as_map_key(self) -> &'static str {
        match self {
            Substituted::Promise => "Cannot pass a promise as a key of a Map.",
            Substituted::Blob => "Cannot serialize a Blob as a key of a Map.",
        }
    }
}

/// A JS `Error`.
///
/// `name` is the class name (e.g. `TypeError`); `props` holds any extra
/// properties, such as `cause` or `code`.
///
/// [`Result`](crate::Result) carries a `Box<Error>`; `?` and `.into()`
/// convert an `Error` into one.
#[derive(Debug, Clone, PartialEq)]
pub struct Error {
    pub name: String,
    pub message: String,
    pub stack: Option<String>,
    pub props: IndexMap<String, Value>,
    /// The value actually thrown, when a peer rejected with something other
    /// than an `Error`.
    pub(crate) thrown: Option<Box<Value>>,
}

impl Error {
    pub fn new(name: impl Into<String>, message: impl Into<String>) -> Self {
        Error {
            name: name.into(),
            message: message.into(),
            stack: None,
            props: IndexMap::new(),
            thrown: None,
        }
    }

    /// An error named `Error`, as JS `new Error(message)` makes.
    pub fn msg(message: impl fmt::Display) -> Self {
        Error::new("Error", message.to_string())
    }

    pub fn type_error(message: impl Into<String>) -> Self {
        Error::new("TypeError", message)
    }

    /// The error JS raises for a call to a method that does not exist.
    pub fn no_such_method(method: &str) -> Self {
        Error::type_error(format!("'{method}' is not a function."))
    }

    /// The kind recorded in the `code` prop, if it names one.
    pub fn kind(&self) -> Option<ErrorKind> {
        match self.props.get(CODE)? {
            Value::String(code) => ErrorKind::from_code(code),
            _ => None,
        }
    }

    /// Records `kind` in the `code` prop, replacing any `code` already there.
    pub fn with_kind(mut self, kind: ErrorKind) -> Self {
        self.props
            .insert(CODE.to_owned(), Value::String(kind.code().to_owned()));
        self
    }

    /// The value the peer rejected with, if it was not an `Error`.
    pub fn thrown_value(&self) -> Option<&Value> {
        self.thrown.as_deref()
    }

    /// Wraps a rejection value. `Error` values are unwrapped; anything else
    /// is kept verbatim so that forwarding it re-sends the original.
    pub(crate) fn from_rejection(value: Value) -> Self {
        match value {
            Value::Error(e) => *e,
            Value::String(s) => Error {
                thrown: Some(Box::new(Value::String(s.clone()))),
                ..Error::new("Error", s)
            },
            other => Error {
                thrown: Some(Box::new(other)),
                ..Error::msg("a non-Error value was thrown")
            },
        }
    }

    /// The value to send when rejecting with this error.
    pub(crate) fn into_rejection(self) -> Value {
        match self.thrown {
            Some(thrown) => *thrown,
            None => Value::Error(Box::new(self)),
        }
    }
}

/// The prop that holds an [`ErrorKind`], named as Node names `err.code`.
const CODE: &str = "code";

/// A category of [`Error`] that tells a caller how it might respond.
///
/// It is stored in the error's `code` property, so JS code can read it, and
/// it is preserved when a JS peer forwards the error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// A connection went away (`"DISCONNECTED"`): the one that carried this
    /// error, or, for an error forwarded from upstream, one beyond it.
    /// Retrying on a new connection may succeed.
    Disconnected,
}

impl ErrorKind {
    fn code(self) -> &'static str {
        match self {
            ErrorKind::Disconnected => "DISCONNECTED",
        }
    }

    fn from_code(code: &str) -> Option<Self> {
        match code {
            "DISCONNECTED" => Some(ErrorKind::Disconnected),
            _ => None,
        }
    }
}

/// Formats like JS `Error.prototype.toString`.
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.message.is_empty() {
            f.write_str(&self.name)
        } else {
            write!(f, "{}: {}", self.name, self.message)
        }
    }
}

impl std::error::Error for Error {}

/// An `Error` with the io error's message. An io error that wraps an
/// `Error`, as [`ByteReader`](crate::io::ByteReader) makes, gives that `Error`
/// back.
impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        let message = error.to_string();
        match error.into_inner().map(|e| e.downcast::<Error>()) {
            Some(Ok(error)) => *error,
            _ => Error::msg(message),
        }
    }
}

/// Lets `?` turn an io error into the boxed error of [`Result`](crate::Result).
impl From<std::io::Error> for Box<Error> {
    fn from(error: std::io::Error) -> Self {
        Box::new(error.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_display_like_js_to_string() {
        assert_eq!(
            Error::type_error("bad input").to_string(),
            "TypeError: bad input"
        );
        assert_eq!(Error::new("RangeError", "").to_string(), "RangeError");
    }

    #[test]
    fn kinds_are_kept_in_the_code_prop() {
        let error = Error::new("Error", "gone").with_kind(ErrorKind::Disconnected);
        assert_eq!(error.props["code"], Value::String("DISCONNECTED".into()));
        assert_eq!(error.kind(), Some(ErrorKind::Disconnected));
        let mut foreign = Error::new("Error", "gone");
        foreign
            .props
            .insert("code".into(), Value::String("ECONNRESET".into()));
        assert_eq!(foreign.kind(), None);
    }

    #[test]
    fn io_errors_convert_with_their_message() {
        fn open() -> crate::Result<std::fs::File> {
            Ok(std::fs::File::open("/nonexistent/capnweb")?)
        }
        let error = open().unwrap_err();
        let expected = std::fs::File::open("/nonexistent/capnweb").unwrap_err();
        assert_eq!(error.name, "Error");
        assert_eq!(error.message, expected.to_string());
    }

    #[test]
    fn rpc_errors_inside_io_errors_are_unwrapped() {
        let rpc = Error::type_error("bad chunk");
        let error: Box<Error> = std::io::Error::other(rpc.clone()).into();
        assert_eq!(*error, rpc);
    }
}
