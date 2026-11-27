use std::fmt;

use indexmap::IndexMap;

use crate::js::{self, BigInt, Bytes, RegExp};
use crate::stub::Ref;

/// A value that can be passed over Cap'n Web: the JS values the protocol
/// supports, plus references to stubs and promises.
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
    /// A reference to a stub or promise.
    Ref(Ref),
}

impl Value {
    /// Describes the first promise in this value that is a Set element or a
    /// Map key, if any. A promise's result replaces it in its parent, which
    /// is not possible there.
    pub(crate) fn misplaced_promise(&self) -> Option<&'static str> {
        let is_promise = |value: &Value| matches!(value, Value::Ref(Ref::Promise(_)));
        match self {
            Value::Set(js::Set(elements)) => {
                if elements.iter().any(is_promise) {
                    return Some("Cannot pass a promise as an element of a Set.");
                }
                elements.iter().find_map(Value::misplaced_promise)
            }
            Value::Map(js::Map(entries)) => {
                if entries.iter().any(|(key, _)| is_promise(key)) {
                    return Some("Cannot pass a promise as a key of a Map.");
                }
                entries.iter().find_map(|(key, value)| {
                    key.misplaced_promise()
                        .or_else(|| value.misplaced_promise())
                })
            }
            Value::Array(items) => items.iter().find_map(Value::misplaced_promise),
            Value::Object(fields) => fields.values().find_map(Value::misplaced_promise),
            Value::Error(error) => error.props.values().find_map(Value::misplaced_promise),
            _ => None,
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
}
