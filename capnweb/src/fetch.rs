use std::convert::Infallible;

use serde_json::{Map, Value as Json};

use crate::js::{Bytes, BytesKind};
use crate::stream::ReadableStream;
use crate::stub::Ref;
use crate::value::Value;
use crate::wire::{DecodeError, Expr, WireRef, decode};

/// A JS `Request`.
///
/// Decoding fills in `method` as `"GET"` when the sender leaves it out.
///
/// A JS peer builds the request with the `Request` constructor and aborts
/// the session if that throws, for example on a body with a `GET` or `HEAD`
/// request.
#[derive(Debug, Clone, PartialEq)]
pub struct Request<S = ReadableStream> {
    pub url: String,
    pub method: String,
    /// Header names and values, in order with duplicates kept. They are not
    /// normalized.
    pub headers: Vec<(String, String)>,
    pub body: Option<Body<S>>,
    /// Every other `RequestInit` field (`mode`, `cf`, `duplex`, ...), as sent.
    /// Encoding ignores `method`, `headers` and `body` here.
    pub init: Map<String, Json>,
}

/// A JS `Response`.
///
/// Decoding fills in `status` as 200 and `status_text` as empty when the
/// sender leaves them out.
///
/// A JS peer builds the response with the `Response` constructor and aborts
/// the session if that throws, for example on a status outside 200-599 or a
/// body with status 204.
#[derive(Debug, Clone, PartialEq)]
pub struct Response<S = ReadableStream> {
    pub status: u16,
    pub status_text: String,
    /// Header names and values, in order with duplicates kept. They are not
    /// normalized.
    pub headers: Vec<(String, String)>,
    pub body: Option<Body<S>>,
    /// Every other `ResponseInit` field (`cf`, `encodeBody`, ...), as sent.
    /// Encoding ignores `status`, `statusText` and `headers` here.
    pub init: Map<String, Json>,
}

/// The body of a [`Request`] or [`Response`].
#[derive(Debug, Clone, PartialEq)]
pub enum Body<S = ReadableStream> {
    Text(String),
    /// Sent as a `Uint8Array`.
    Bytes(Vec<u8>),
    Stream(S),
}

impl<S> Body<S> {
    fn try_map<T, E>(self, f: impl FnOnce(S) -> Result<T, E>) -> Result<Body<T>, E> {
        Ok(match self {
            Body::Text(s) => Body::Text(s),
            Body::Bytes(b) => Body::Bytes(b),
            Body::Stream(s) => Body::Stream(f(s)?),
        })
    }
}

impl<S> Request<S> {
    fn try_map_body<T, E>(self, f: impl FnOnce(S) -> Result<T, E>) -> Result<Request<T>, E> {
        Ok(Request {
            url: self.url,
            method: self.method,
            headers: self.headers,
            body: self.body.map(|b| b.try_map(f)).transpose()?,
            init: self.init,
        })
    }
}

impl<S> Response<S> {
    fn try_map_body<T, E>(self, f: impl FnOnce(S) -> Result<T, E>) -> Result<Response<T>, E> {
        Ok(Response {
            status: self.status,
            status_text: self.status_text,
            headers: self.headers,
            body: self.body.map(|b| b.try_map(f)).transpose()?,
            init: self.init,
        })
    }
}

/// The wire form of a [`Request`] or [`Response`], with stream bodies still
/// as [`WireRef`]s.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FetchExpr {
    Request(Request<WireRef>),
    Response(Response<WireRef>),
}

impl FetchExpr {
    pub(crate) fn from_request(r: Request, f: &mut impl FnMut(Ref) -> WireRef) -> FetchExpr {
        let Ok(r) = r.try_map_body(|s| Ok::<_, Infallible>(f(Ref::Readable(s))));
        FetchExpr::Request(r)
    }

    pub(crate) fn from_response(r: Response, f: &mut impl FnMut(Ref) -> WireRef) -> FetchExpr {
        let Ok(r) = r.try_map_body(|s| Ok::<_, Infallible>(f(Ref::Readable(s))));
        FetchExpr::Response(r)
    }

    pub(crate) fn try_into_value<E>(
        self,
        f: &mut impl FnMut(WireRef) -> Result<Ref, E>,
    ) -> Result<Value, E> {
        let readable = |r| f(r).map(into_readable);
        Ok(match self {
            FetchExpr::Request(r) => Value::Request(Box::new(r.try_map_body(readable)?)),
            FetchExpr::Response(r) => Value::Response(Box::new(r.try_map_body(readable)?)),
        })
    }

    pub(crate) fn try_for_each_ref<E>(
        &self,
        f: &mut impl FnMut(&WireRef) -> Result<(), E>,
    ) -> Result<(), E> {
        let (FetchExpr::Request(Request { body, .. }) | FetchExpr::Response(Response { body, .. })) =
            self;
        match body {
            Some(Body::Stream(r)) => f(r),
            _ => Ok(()),
        }
    }
}

/// Whether JS treats `json` as true.
fn truthy(json: &Json) -> bool {
    match json {
        Json::Null => false,
        Json::Bool(b) => *b,
        Json::Number(n) => n.as_f64().is_some_and(|n| n != 0.0),
        Json::String(s) => !s.is_empty(),
        Json::Array(_) | Json::Object(_) => true,
    }
}

/// Decodes a body; `null` is no body.
fn decode_body(json: Json, depth: usize, what: &str) -> Result<Option<Body<WireRef>>, DecodeError> {
    Ok(Some(match decode(json, depth + 1)? {
        Expr::Null => return Ok(None),
        Expr::String(s) => Body::Text(s),
        Expr::Bytes(Bytes {
            data,
            kind: None | Some(BytesKind::Uint8Array),
        }) => Body::Bytes(data),
        Expr::Ref(r @ WireRef::Readable(_)) => Body::Stream(r),
        _ => {
            return Err(DecodeError::new(format!(
                "{what} body must be a string, Uint8Array or ReadableStream"
            )));
        }
    }))
}
/// The stream a blob or body reference evaluates to. Decoding accepts only
/// `readable` references there, which evaluate to streams, and a `map()`
/// recording refuses streams.
pub(crate) fn into_readable(r: Ref) -> ReadableStream {
    match r {
        Ref::Readable(stream) => stream,
        _ => unreachable!("a stream reference evaluates to a stream"),
    }
}

fn decode_pairs(json: Json) -> Result<Vec<(String, String)>, DecodeError> {
    let error = || DecodeError::new("headers must be an array of [name, value] string pairs");
    let Json::Array(pairs) = json else {
        return Err(error());
    };
    pairs
        .into_iter()
        .map(|pair| match pair {
            Json::Array(pair) => match <[Json; 2]>::try_from(pair) {
                Ok([Json::String(k), Json::String(v)]) => Ok((k, v)),
                _ => Err(error()),
            },
            _ => Err(error()),
        })
        .collect()
}

/// Decodes `["blob", kind, ["readable", id]]`.
pub(crate) fn decode_blob(items: Vec<Json>, depth: usize) -> Result<Expr, DecodeError> {
    let [_, kind, body] = <[Json; 3]>::try_from(items).expect("caller checked the length");
    let Json::String(kind) = kind else {
        return Err(DecodeError::new("blob type must be a string"));
    };
    match decode(body, depth + 1)? {
        Expr::Ref(r @ WireRef::Readable(_)) => Ok(Expr::Blob(kind, r)),
        _ => Err(DecodeError::new(
            "Blob content must be serialized as a ReadableStream.",
        )),
    }
}

/// Decodes `["headers", pairs]`.
pub(crate) fn decode_headers(items: Vec<Json>) -> Result<Expr, DecodeError> {
    let [_, pairs] = <[Json; 2]>::try_from(items).expect("caller checked the length");
    Ok(Expr::Headers(decode_pairs(pairs)?))
}

/// Decodes `["request", url, init]`.
pub(crate) fn decode_request(items: Vec<Json>, depth: usize) -> Result<Expr, DecodeError> {
    let [_, url, init] = <[Json; 3]>::try_from(items).expect("caller checked the length");
    let (Json::String(url), Json::Object(mut init)) = (url, init) else {
        return Err(DecodeError::new(
            "request must have a string URL and an init object",
        ));
    };
    if init.get("signal").is_some_and(truthy) {
        return Err(DecodeError::new("Request signal is not supported."));
    }
    let method = match init.remove("method") {
        None => "GET".to_owned(),
        Some(Json::String(method)) => method,
        Some(_) => return Err(DecodeError::new("Request method must be a string.")),
    };
    let headers = take_headers(&mut init)?;
    let body = match init.remove("body") {
        None => None,
        Some(body) => decode_body(body, depth, "Request")?,
    };
    Ok(Expr::Fetch(Box::new(FetchExpr::Request(Request {
        url,
        method,
        headers,
        body,
        init,
    }))))
}

/// Decodes `["response", body, init]`.
pub(crate) fn decode_response(items: Vec<Json>, depth: usize) -> Result<Expr, DecodeError> {
    let [_, body, init] = <[Json; 3]>::try_from(items).expect("caller checked the length");
    let Json::Object(mut init) = init else {
        return Err(DecodeError::new("response init must be an object"));
    };
    if init.get("webSocket").is_some_and(truthy) {
        return Err(DecodeError::new(
            "Can't deserialize a Response containing a webSocket.",
        ));
    }
    let body = decode_body(body, depth, "Response")?;
    let status = match init.remove("status") {
        None => 200,
        Some(status) => status
            .as_u64()
            .and_then(|s| u16::try_from(s).ok())
            .ok_or_else(|| {
                DecodeError::new("Response status must be an integer from 0 to 65535.")
            })?,
    };
    let status_text = match init.remove("statusText") {
        None => String::new(),
        Some(Json::String(text)) => text,
        Some(_) => return Err(DecodeError::new("Response statusText must be a string.")),
    };
    let headers = take_headers(&mut init)?;
    Ok(Expr::Fetch(Box::new(FetchExpr::Response(Response {
        status,
        status_text,
        headers,
        body,
        init,
    }))))
}

fn take_headers(init: &mut Map<String, Json>) -> Result<Vec<(String, String)>, DecodeError> {
    match init.remove("headers") {
        Some(pairs) if truthy(&pairs) => decode_pairs(pairs),
        _ => Ok(Vec::new()),
    }
}
