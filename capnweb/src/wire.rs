use std::fmt;

use indexmap::IndexMap;
use serde_json::Value as Json;

#[cfg(test)]
use crate::encode::Encoder;
use crate::js::{self, BigInt, Bytes, BytesKind, RegExp};
use crate::stub::Ref;
use crate::value::{Error, Value};

/// A reference expression as it appears on the wire. IDs are from the
/// sender's perspective.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum WireRef {
    /// `["export", id]`: the sender exports a stub.
    Export(i64),
    /// `["promise", id]`: the sender exports a promise it will resolve.
    Promise(i64),
    /// `["import", ...]`: a stub on one of the receiver's exports.
    Import(ImportRef),
    /// `["pipeline", ...]`: a promise on one of the receiver's exports.
    Pipeline(ImportRef),
}

/// An expression as it appears on the wire: a [`Value`] whose references are
/// still [`WireRef`]s.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Expr {
    Undefined,
    Null,
    Bool(bool),
    Number(f64),
    BigInt(BigInt),
    String(String),
    Array(Vec<Expr>),
    Object(IndexMap<String, Expr>),
    Bytes(Bytes),
    Date(f64),
    RegExp(RegExp),
    Url(String),
    Error(Box<ErrorExpr>),
    Set(Vec<Expr>),
    Map(Vec<(Expr, Expr)>),
    Ref(WireRef),
}

/// The wire form of an [`Error`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ErrorExpr {
    pub(crate) name: String,
    pub(crate) message: String,
    pub(crate) stack: Option<String>,
    pub(crate) props: IndexMap<String, Expr>,
}

impl Expr {
    /// Converts the references in this expression with `f`.
    pub(crate) fn try_into_value<E>(
        self,
        f: &mut impl FnMut(WireRef) -> Result<Ref, E>,
    ) -> Result<Value, E> {
        Ok(match self {
            Expr::Undefined => Value::Undefined,
            Expr::Null => Value::Null,
            Expr::Bool(b) => Value::Bool(b),
            Expr::Number(n) => Value::Number(n),
            Expr::BigInt(n) => Value::BigInt(n),
            Expr::String(s) => Value::String(s),
            Expr::Array(items) => Value::Array(exprs_into_values(items, f)?),
            Expr::Object(fields) => Value::Object(expr_fields_into_values(fields, f)?),
            Expr::Bytes(b) => Value::Bytes(b),
            Expr::Date(ms) => Value::Date(js::Date(ms)),
            Expr::RegExp(re) => Value::RegExp(re),
            Expr::Url(href) => Value::Url(js::Url(href)),
            Expr::Error(e) => {
                let ErrorExpr {
                    name,
                    message,
                    stack,
                    props,
                } = *e;
                Value::Error(Box::new(Error {
                    stack,
                    props: expr_fields_into_values(props, f)?,
                    ..Error::new(name, message)
                }))
            }
            Expr::Set(items) => Value::Set(js::Set(exprs_into_values(items, f)?)),
            Expr::Map(entries) => Value::Map(js::Map(
                entries
                    .into_iter()
                    .map(|(k, v)| Ok((k.try_into_value(f)?, v.try_into_value(f)?)))
                    .collect::<Result<_, E>>()?,
            )),
            Expr::Ref(r) => Value::Ref(f(r)?),
        })
    }
}

fn exprs_into_values<E>(
    items: Vec<Expr>,
    f: &mut impl FnMut(WireRef) -> Result<Ref, E>,
) -> Result<Vec<Value>, E> {
    items.into_iter().map(|v| v.try_into_value(f)).collect()
}

fn expr_fields_into_values<E>(
    fields: IndexMap<String, Expr>,
    f: &mut impl FnMut(WireRef) -> Result<Ref, E>,
) -> Result<IndexMap<String, Value>, E> {
    fields
        .into_iter()
        .map(|(k, v)| Ok((k, v.try_into_value(f)?)))
        .collect()
}

/// The operands of an `import` or `pipeline` expression: a property path
/// on an entry of the receiver's export table, optionally called.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ImportRef {
    pub(crate) id: i64,
    pub(crate) path: Option<Vec<PathKey>>,
    pub(crate) args: Option<Vec<Expr>>,
}

/// One step in a property path.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PathKey {
    Name(String),
    Index(i64),
}

/// Input that is not a valid Cap'n Web expression or message. The JS
/// implementation aborts the session on such input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodeError(String);

impl DecodeError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        DecodeError(message.into())
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DecodeError {}

/// Maximum nesting depth of a decoded expression (the JS default).
const MAX_DEPTH: usize = 256;

/// Maximum length of a decoded bigint's decimal text (the JS default).
const MAX_BIGINT_DIGITS: usize = 16384;

/// The largest magnitude a valid JS `Date` can hold.
pub(crate) const MAX_DATE_MS: f64 = 8.64e15;

pub(crate) const BASE64: base64::engine::GeneralPurpose = base64::engine::GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    base64::engine::GeneralPurposeConfig::new()
        .with_encode_padding(false)
        .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent),
);

impl Expr {
    /// Decodes an expression from parsed JSON.
    pub(crate) fn decode(json: Json) -> Result<Self, DecodeError> {
        decode(json, 0)
    }

    /// The expression as wire text.
    #[cfg(test)]
    pub(crate) fn to_text(&self) -> String {
        let mut e = Encoder::plain();
        e.expr(self);
        e.finish()
    }
}

pub(crate) fn decode(json: Json, depth: usize) -> Result<Expr, DecodeError> {
    if depth >= MAX_DEPTH {
        return Err(DecodeError::new(format!(
            "expression exceeds maximum depth of {MAX_DEPTH}"
        )));
    }
    Ok(match json {
        Json::Null => Expr::Null,
        Json::Bool(b) => Expr::Bool(b),
        Json::Number(n) => Expr::Number(n.as_f64().expect("serde_json numbers convert to f64")),
        Json::String(s) => Expr::String(s),
        Json::Object(fields) => Expr::Object(
            fields
                .into_iter()
                .map(|(k, v)| Ok((k, decode(v, depth + 1)?)))
                .collect::<Result<_, DecodeError>>()?,
        ),
        Json::Array(mut items) => {
            if let [Json::Array(_)] = items.as_slice() {
                let Some(Json::Array(inner)) = items.pop() else {
                    unreachable!()
                };
                Expr::Array(decode_list(inner, depth + 1)?)
            } else {
                decode_tagged(items, depth)?
            }
        }
    })
}

fn unknown(items: &[Json]) -> DecodeError {
    let json = Json::from(items.to_vec()).to_string();
    DecodeError::new(format!("unknown special value: {json:.200}"))
}

fn decode_list(items: Vec<Json>, depth: usize) -> Result<Vec<Expr>, DecodeError> {
    items.into_iter().map(|item| decode(item, depth)).collect()
}

/// Decodes a non-array expression of the form `[tag, ...]`.
///
/// Each case lives in its own function to keep this frame, which is on the
/// recursion path, small.
fn decode_tagged(items: Vec<Json>, depth: usize) -> Result<Expr, DecodeError> {
    let tag = match items.first() {
        Some(Json::String(tag)) => tag.as_str(),
        _ => return Err(unknown(&items)),
    };
    let decoded = match (tag, items.len()) {
        ("undefined", 1) => Some(Expr::Undefined),
        ("inf", _) => Some(Expr::Number(f64::INFINITY)),
        ("-inf", _) => Some(Expr::Number(f64::NEG_INFINITY)),
        ("nan", _) => Some(Expr::Number(f64::NAN)),
        ("bigint", 2) => decode_bigint(&items[1])?,
        ("date", 2) => decode_date(&items[1]),
        ("regexp", 2 | 3) => decode_regexp(&items[1], items.get(2)),
        ("url", 2) => items[1].as_str().map(|href| Expr::Url(href.to_owned())),
        ("bytes", 2 | 3) => decode_bytes(&items[1], items.get(2))?,
        ("error", 3..) => return decode_error(items, depth),
        ("set", 2) => return decode_set(items, depth),
        ("map", 2) => return decode_map(items, depth),
        ("export" | "promise", 2) => decode_simple_ref(tag, &items[1]),
        ("import" | "pipeline", 2..=4) => return decode_import(items, depth),
        _ => None,
    };
    decoded.ok_or_else(|| unknown(&items))
}

fn decode_bigint(json: &Json) -> Result<Option<Expr>, DecodeError> {
    let Json::String(digits) = json else {
        return Ok(None);
    };
    if digits.len() > MAX_BIGINT_DIGITS {
        return Err(DecodeError::new(format!(
            "bigint exceeds maximum length of {MAX_BIGINT_DIGITS} digits"
        )));
    }
    Ok(digits.parse().ok().map(Expr::BigInt))
}

fn decode_date(json: &Json) -> Option<Expr> {
    match json {
        Json::Null => Some(Expr::Date(f64::NAN)),
        Json::Number(ms) => ms.as_f64().map(Expr::Date),
        _ => None,
    }
}

fn decode_regexp(source: &Json, flags: Option<&Json>) -> Option<Expr> {
    let flags = match flags {
        None => "",
        Some(flags) => flags.as_str()?,
    };
    Some(Expr::RegExp(RegExp {
        source: source.as_str()?.to_owned(),
        flags: flags.to_owned(),
    }))
}

fn decode_simple_ref(tag: &str, id: &Json) -> Option<Expr> {
    let id = Json::as_i64(id)?;
    Some(Expr::Ref(match tag {
        "export" => WireRef::Export(id),
        "promise" => WireRef::Promise(id),
        _ => unreachable!(),
    }))
}

fn decode_set(mut items: Vec<Json>, depth: usize) -> Result<Expr, DecodeError> {
    let Some(Json::Array(elements)) = items.pop() else {
        return Err(unknown(&items));
    };
    let elements = decode_list(elements, depth + 1)?;
    if elements.iter().any(is_promise) {
        return Err(DecodeError::new("a set element cannot be a promise"));
    }
    Ok(Expr::Set(elements))
}

fn decode_map(mut items: Vec<Json>, depth: usize) -> Result<Expr, DecodeError> {
    let Some(Json::Array(entries)) = items.pop() else {
        return Err(unknown(&items));
    };
    let entries = entries
        .into_iter()
        .map(|entry| decode_map_entry(entry, depth + 1))
        .collect::<Result<_, _>>()?;
    Ok(Expr::Map(entries))
}

fn decode_map_entry(entry: Json, depth: usize) -> Result<(Expr, Expr), DecodeError> {
    let Json::Array(pair) = entry else {
        return Err(DecodeError::new("map entries must be key/value pairs"));
    };
    let Ok([key, value]) = <[Json; 2]>::try_from(pair) else {
        return Err(DecodeError::new("map entries must be key/value pairs"));
    };
    let key = decode(key, depth)?;
    if is_promise(&key) {
        return Err(DecodeError::new("a map key cannot be a promise"));
    }
    Ok((key, decode(value, depth)?))
}

fn decode_import(items: Vec<Json>, depth: usize) -> Result<Expr, DecodeError> {
    let pipeline = items[0] == "pipeline";
    let id = Json::as_i64(&items[1]).ok_or_else(|| unknown(&items))?;
    let mut rest = items.into_iter().skip(2);
    let path = rest.next().map(decode_path).transpose()?;
    let args = match rest.next() {
        Some(Json::Array(args)) => Some(decode_list(args, depth + 1)?),
        Some(_) => return Err(DecodeError::new("call arguments must be an array")),
        None => None,
    };
    let import = ImportRef { id, path, args };
    Ok(Expr::Ref(if pipeline {
        WireRef::Pipeline(import)
    } else {
        WireRef::Import(import)
    }))
}

fn is_promise(value: &Expr) -> bool {
    matches!(value, Expr::Ref(WireRef::Promise(_) | WireRef::Pipeline(_)))
}

fn decode_path(json: Json) -> Result<Vec<PathKey>, DecodeError> {
    let Json::Array(parts) = json else {
        return Err(DecodeError::new("property path must be an array"));
    };
    parts
        .into_iter()
        .map(|part| match part {
            Json::String(name) => Ok(PathKey::Name(name)),
            Json::Number(n) => n
                .as_i64()
                .map(PathKey::Index)
                .ok_or_else(|| DecodeError::new("property index must be an integer")),
            _ => Err(DecodeError::new(
                "property path must hold strings and numbers",
            )),
        })
        .collect()
}

fn decode_bytes(b64: &Json, kind: Option<&Json>) -> Result<Option<Expr>, DecodeError> {
    let Json::String(b64) = b64 else {
        return Ok(None);
    };
    let data = base64::Engine::decode(&BASE64, b64)
        .map_err(|e| DecodeError::new(format!("invalid base64 in bytes: {e}")))?;
    let kind = match kind {
        None => None,
        Some(Json::String(name)) => Some(
            BytesKind::from_name(name)
                .ok_or_else(|| DecodeError::new(format!("unknown bytes type: {name:.64}")))?,
        ),
        Some(_) => return Err(DecodeError::new("bytes type must be a string")),
    };
    if let Some(kind) = kind {
        if data.len() % kind.element_size() != 0 {
            return Err(DecodeError::new(format!(
                "invalid byte length {} for {}",
                data.len(),
                kind.name()
            )));
        }
    }
    Ok(Some(Expr::Bytes(Bytes { data, kind })))
}

fn decode_error(items: Vec<Json>, depth: usize) -> Result<Expr, DecodeError> {
    let mut items = items.into_iter().skip(1);
    let (Some(Json::String(name)), Some(Json::String(message))) = (items.next(), items.next())
    else {
        return Err(DecodeError::new("error name and message must be strings"));
    };
    let stack = match items.next() {
        Some(Json::String(stack)) => Some(stack),
        _ => None,
    };
    let props = match items.next() {
        None => IndexMap::new(),
        Some(Json::Object(props)) => props
            .into_iter()
            .filter(|(key, _)| !matches!(key.as_str(), "name" | "message" | "stack"))
            .map(|(key, value)| Ok((key, decode(value, depth + 1)?)))
            .collect::<Result<_, DecodeError>>()?,
        Some(_) => return Err(DecodeError::new("error properties must be an object")),
    };
    Ok(Expr::Error(Box::new(ErrorExpr {
        name,
        message,
        stack,
        props,
    })))
}

#[cfg(test)]
mod tests {
    // Unit tests for the expression codec's own logic: number formatting,
    // bigint parsing, byte-length checks, reference expressions, limits, and
    // rejection of bad input. Agreement with JS on ordinary values is checked
    // against the real JS library by interop/tests/values.rs.
    //
    // Cases marked "upstream" are ported from __tests__/index.test.ts in
    // https://github.com/cloudflare/capnweb at capnweb@0.13.1. Expected behavior
    // not covered there follows src/serialize.ts (Evaluator.evaluateImpl).
    use serde_json::{Value as Json, json};

    use super::*;

    impl Expr {
        fn encode(&self) -> Json {
            serde_json::from_str(&self.to_text()).expect("the encoder writes JSON")
        }
    }

    fn decode(json: Json) -> Expr {
        Expr::decode(json).expect("decode failed")
    }

    fn decode_err(json: Json) -> DecodeError {
        Expr::decode(json).expect_err("decode unexpectedly succeeded")
    }

    /// Decoding then encoding canonical JS output must reproduce it exactly.
    fn assert_round_trip(json: Json) {
        let value = decode(json.clone());
        assert_eq!(value.encode(), json);
    }

    #[test]
    fn numbers_encode_like_json_stringify() {
        let encode = |n: f64| Expr::Number(n).encode().to_string();
        assert_eq!(encode(3.0), "3");
        assert_eq!(encode(-0.0), "0");
        assert_eq!(encode(1.5), "1.5");
        assert_eq!(encode(1e300), "1e+300");
        assert_eq!(encode(f64::NAN), r#"["nan"]"#);
    }

    #[test]
    fn invalid_date_is_null() {
        let Expr::Date(ms) = decode(json!(["date", null])) else {
            panic!()
        };
        assert!(ms.is_nan());
        assert_eq!(Expr::Date(ms).encode(), json!(["date", null]));
        // JS cannot represent these dates and decodes them as invalid.
        for ms in [f64::INFINITY, 8.64e15 + 1.0] {
            assert_eq!(Expr::Date(ms).encode(), json!(["date", null]));
        }
        assert_eq!(
            Expr::Date(-8.64e15).encode(),
            json!(["date", -8.64e15 as i64])
        );
    }

    #[test]
    fn bytes_accept_padded_input() {
        let Expr::Bytes(bytes) = decode(json!(["bytes", "aGVsbG8="])) else {
            panic!()
        };
        assert_eq!(bytes.data, b"hello");
        assert_eq!(bytes.kind, None);
        assert_eq!(Expr::Bytes(bytes).encode(), json!(["bytes", "aGVsbG8"]));
    }

    #[test]
    fn bigint_canonicalizes_and_converts() {
        let Expr::BigInt(n) = decode(json!(["bigint", "-007"])) else {
            panic!()
        };
        assert_eq!(n.to_string(), "-7");
        assert_eq!(i128::try_from(&n), Ok(-7));
        assert_eq!(BigInt::from(u128::MAX).to_string(), u128::MAX.to_string());
        assert!(i64::try_from(&"99999999999999999999".parse::<BigInt>().unwrap()).is_err());
        assert_eq!("-0".parse::<BigInt>().unwrap().to_string(), "0");

        decode_err(json!(["bigint", "0x1f"]));
        decode_err(json!(["bigint", "1".repeat(16385)]));
    }

    #[test]
    fn reference_expressions_round_trip() {
        let cases = [
            json!(["export", -1]),
            json!(["promise", -2]),
            json!(["import", 3]),
            json!(["pipeline", 0, ["users", 2]]),
            json!(["pipeline", 1, ["square"], [5, [[1, 2]], ["export", -3]]]),
        ];
        for case in cases {
            assert_round_trip(case);
        }

        let Expr::Ref(WireRef::Pipeline(call)) = decode(json!(["pipeline", 1, ["f", 0], [5]]))
        else {
            panic!()
        };
        assert_eq!(call.id, 1);
        assert_eq!(
            call.path,
            Some(vec![PathKey::Name("f".into()), PathKey::Index(0)])
        );
        assert!(matches!(call.args.as_deref(), Some([Expr::Number(5.0)])));
    }

    #[test]
    fn promises_cannot_be_set_elements_or_map_keys() {
        decode_err(json!(["set", [["promise", -1]]]));
        decode_err(json!(["map", [[["pipeline", 0], 1]]]));
        decode(json!(["set", [["export", -1]]]));
        decode(json!(["map", [["k", ["promise", -1]]]]));
    }

    #[test]
    fn malformed_and_unsupported_expressions_are_rejected() {
        for (json, expected) in [
            // Upstream: "throws errors for malformed deserialization data".
            (json!(["unknown_type", "param"]), "unknown special value"),
            (json!(["date"]), "unknown special value"),
            (json!(["error"]), "unknown special value"),
            (json!(["map", [[1]]]), "key/value pairs"),
            (json!(["map", [1]]), "key/value pairs"),
            // Upstream: "rejects byte lengths that are misaligned for typed arrays".
            (
                json!(["bytes", "AA", "Int16Array"]),
                "invalid byte length 1",
            ),
            (
                json!(["bytes", "AAAA", "Float32Array"]),
                "invalid byte length 3",
            ),
            (
                json!(["bytes", "AAAAAAAAAA", "BigUint64Array"]),
                "invalid byte length 7",
            ),
            // Upstream: "throws for unknown bytes type markers".
            (
                json!(["bytes", "SGVsbG8", "invalidUint8Array"]),
                "unknown bytes type",
            ),
            (
                json!(["bytes", "SGVsbG8", 123]),
                "bytes type must be a string",
            ),
            // Upstream: "throws when decoding an error with a malformed props bag".
            (
                json!(["error", "Error", "msg", null, "not-an-object"]),
                "must be an object",
            ),
            (
                json!(["error", "Error", "msg", null, 42]),
                "must be an object",
            ),
            (
                json!(["error", "Error", "msg", null, [1, 2]]),
                "must be an object",
            ),
            (
                json!(["error", "Error", "msg", null, null]),
                "must be an object",
            ),
            // Not upstream: other malformed shapes.
            (json!([]), "unknown special value"),
            (json!([1, 2]), "unknown special value"),
            (json!(["undefined", 1]), "unknown special value"),
            (json!(["bytes", "!!!"]), "invalid base64"),
            (json!(["import", 1.5]), "unknown special value"),
            (json!(["import", 1, [true]]), "property path"),
            (
                json!({"nested": [[["date", "yesterday"]]]}),
                "unknown special value",
            ),
        ] {
            let err = decode_err(json.clone()).to_string();
            assert!(err.contains(expected), "{json}: {err}");
        }
    }

    #[test]
    fn depth_limit_matches_js() {
        let nest = |depth: usize| {
            let mut json = json!(0);
            for _ in 0..depth {
                json = json!([[json]]);
            }
            json
        };
        // Too deep for serde_json to parse back, so compare text.
        let deep = nest(255);
        assert_eq!(decode(deep.clone()).to_text(), deep.to_string());
        decode_err(nest(256));

        let mut sets = json!(0);
        for _ in 0..255 {
            sets = json!(["set", [sets]]);
        }
        assert_eq!(decode(sets.clone()).to_text(), sets.to_string());
    }
}
