//! Writing values as wire JSON text.

use std::borrow::Cow;

use serde_json::{Map, Value as Json};

use crate::fetch::{Body, FetchExpr, Request, Response};
use crate::js::{self, Bytes, BytesKind};
use crate::stream::ReadableStream;
use crate::stub::Ref;
use crate::value::{Error, Substituted, Value};
use crate::wire::{
    BASE64, Capture, DecodeError, ErrorExpr, Expr, ImportRef, MAX_DATE_MS, PathKey, WireRef,
};

/// Writes a value directly as wire JSON.
pub(crate) struct Encoder<'a> {
    out: Vec<u8>,
    refs: Refs<'a>,
    /// Why the value cannot be sent, if it holds a promise where its
    /// result cannot be substituted.
    misplaced: Option<Cow<'static, str>>,
    /// Why the value cannot be sent to a peer, if it holds a Blob where a
    /// JS receiver cannot substitute it.
    misplaced_for_peer: Option<&'static str>,
}

/// What an [`Encoder`] does with the references it meets.
enum Refs<'a> {
    /// Keeps them, with their offsets in the text, for a session to
    /// export when it sends the text.
    Deferred(Vec<(usize, Ref)>),
    /// Exports them now.
    Export(&'a mut dyn FnMut(Ref) -> WireRef),
    /// Rejects them; the value must not contain any.
    Forbidden,
}

/// Wire text whose references are not exported yet.
pub(crate) struct Encoded {
    text: Vec<u8>,
    refs: Vec<(usize, Ref)>,
    /// See [`Encoder::misplaced_for_peer`].
    pub(crate) misplaced_for_peer: Option<&'static str>,
}

impl Encoded {
    /// Writes the text into `e`, exporting each reference with `e`.
    pub(crate) fn write_to(self, e: &mut Encoder<'_>) {
        let mut start = 0;
        for (offset, r) in self.refs {
            e.out.extend_from_slice(&self.text[start..offset]);
            e.reference(r);
            start = offset;
        }
        e.out.extend_from_slice(&self.text[start..]);
    }

    /// Decodes the text, which must be a list, back into values. They are
    /// what a peer would receive: `-0` becomes `0`, for example, and nesting
    /// deeper than a peer accepts fails.
    pub(crate) fn into_values(self) -> Result<Vec<Value>, DecodeError> {
        // Each reference becomes a placeholder of its own kind, which
        // decoding accepts wherever the reference was, numbered by its index
        // in `refs`.
        let mut refs = Vec::with_capacity(self.refs.len());
        let mut placeholder = |r: Ref| {
            let index = refs.len() as i64;
            let placeholder = match r {
                Ref::Stub(_) => WireRef::Export(index),
                Ref::Promise(_) => WireRef::Promise(index),
                Ref::Writable(_) => WireRef::Writable(index),
                Ref::Readable(_) => WireRef::Readable(index),
            };
            refs.push(Some(r));
            placeholder
        };
        let mut e = Encoder::exporting(&mut placeholder);
        self.write_to(&mut e);
        let text = e.finish();
        let json = serde_json::from_str(&text)
            .map_err(|e| DecodeError::new(format!("invalid JSON in arguments: {e}")))?;
        let Json::Array(items) = json else {
            unreachable!("arguments are written as a list")
        };
        let mut take = |r: WireRef| match r {
            WireRef::Export(i)
            | WireRef::Promise(i)
            | WireRef::Writable(i)
            | WireRef::Readable(i) => Ok(refs[i as usize]
                .take()
                .expect("each placeholder appears once")),
            _ => unreachable!("placeholders are written for references only"),
        };
        items
            .into_iter()
            .map(|item| Expr::decode(item)?.try_into_value(&mut take))
            .collect()
    }
}

impl<'a> Encoder<'a> {
    /// An encoder that keeps references for [`Encoder::into_encoded`].
    pub(crate) fn deferred() -> Encoder<'static> {
        Encoder {
            out: Vec::new(),
            refs: Refs::Deferred(Vec::new()),
            misplaced: None,
            misplaced_for_peer: None,
        }
    }

    /// An encoder that exports references with `f`.
    pub(crate) fn exporting(f: &'a mut dyn FnMut(Ref) -> WireRef) -> Encoder<'a> {
        Encoder {
            out: Vec::new(),
            refs: Refs::Export(f),
            misplaced: None,
            misplaced_for_peer: None,
        }
    }

    /// An encoder for values that contain no references. It panics on
    /// meeting one.
    pub(crate) fn plain() -> Encoder<'static> {
        Encoder {
            out: Vec::new(),
            refs: Refs::Forbidden,
            misplaced: None,
            misplaced_for_peer: None,
        }
    }

    pub(crate) fn finish(self) -> String {
        String::from_utf8(self.out).expect("the encoder writes UTF-8")
    }

    /// The text written, or why it cannot be sent.
    pub(crate) fn into_encoded(self) -> Result<Encoded, Cow<'static, str>> {
        let Refs::Deferred(refs) = self.refs else {
            unreachable!("only a deferred encoder keeps references")
        };
        if let Some(message) = self.misplaced {
            return Err(message);
        }
        Ok(Encoded {
            text: self.out,
            refs,
            misplaced_for_peer: self.misplaced_for_peer,
        })
    }

    /// Writes what the deferred encoder `other` wrote, with its references
    /// and its reasons the value cannot be sent.
    pub(crate) fn append(&mut self, other: Encoder<'static>) {
        let Refs::Deferred(refs) = other.refs else {
            unreachable!("only a deferred encoder keeps references")
        };
        if let Some(message) = other.misplaced {
            self.misplaced(message);
        }
        if let Some(message) = other.misplaced_for_peer {
            self.misplaced_for_peer.get_or_insert(message);
        }
        Encoded {
            text: other.out,
            refs,
            misplaced_for_peer: None,
        }
        .write_to(self);
    }

    /// Writes JS `undefined`.
    pub(crate) fn undefined(&mut self) {
        self.raw(r#"["undefined"]"#);
    }

    /// Writes JS `null`.
    pub(crate) fn null(&mut self) {
        self.raw("null");
    }

    /// Writes a boolean.
    pub(crate) fn bool(&mut self, b: bool) {
        self.raw(if b { "true" } else { "false" });
    }

    /// Writes a JS number, as `JSON.stringify` would, with tags for NaN and
    /// the infinities.
    pub(crate) fn number(&mut self, n: f64) {
        if n.is_nan() {
            self.raw(r#"["nan"]"#);
        } else if n == f64::INFINITY {
            self.raw(r#"["inf"]"#);
        } else if n == f64::NEG_INFINITY {
            self.raw(r#"["-inf"]"#);
        } else {
            self.finite(n);
        }
    }

    /// Writes a string.
    pub(crate) fn string(&mut self, s: &str) {
        serde_json::to_writer(&mut self.out, s).expect("writing to memory cannot fail");
    }

    /// Writes `data` as a `Uint8Array`.
    pub(crate) fn bytes(&mut self, data: &[u8]) {
        self.bytes_of_kind(data, None);
    }

    /// Writes any value. Error properties that hold references are left
    /// out, as JS leaves them out.
    pub(crate) fn value(&mut self, value: &Value) {
        match value {
            Value::Undefined => self.undefined(),
            Value::Null => self.null(),
            Value::Bool(b) => self.bool(*b),
            Value::Number(n) => self.number(*n),
            Value::BigInt(n) => self.tagged("bigint", |e| e.string(&n.to_string())),
            Value::String(s) => self.string(s),
            Value::Array(items) => {
                self.raw("[[");
                self.items(items, Encoder::value);
                self.raw("]]");
            }
            Value::Object(fields) => self.fields(fields, Encoder::value),
            Value::Bytes(Bytes { data, kind }) => self.bytes_of_kind(data, *kind),
            Value::Date(js::Date(ms)) => self.date(*ms),
            Value::RegExp(re) => self.regexp(&re.source, &re.flags),
            Value::Url(js::Url(href)) => self.tagged("url", |e| e.string(href)),
            Value::Error(error) => self.error(error),
            Value::Set(js::Set(items)) => self.tagged("set", |e| {
                if let Some(s) = items.iter().find_map(Substituted::of) {
                    e.substituted(s, s.in_set());
                }
                e.raw("[");
                e.items(items, Encoder::value);
                e.raw("]");
            }),
            Value::Map(js::Map(entries)) => {
                if let Some(s) = entries.iter().find_map(|(k, _)| Substituted::of(k)) {
                    self.substituted(s, s.as_map_key());
                }
                self.map(entries, Encoder::value);
            }
            Value::Blob(js::Blob { kind, body }) => self.blob(kind, |e| e.readable(body)),
            Value::Headers(js::Headers(headers)) => self.tagged("headers", |e| e.pairs(headers)),
            Value::Request(r) => self.request(r, Self::readable_body),
            Value::Response(r) => self.response(r, Self::readable_body),
            Value::Ref(r) => self.reference(r.clone()),
        }
    }

    /// Writes an expression whose references are already exported.
    pub(crate) fn expr(&mut self, expr: &Expr) {
        match expr {
            Expr::Undefined => self.undefined(),
            Expr::Null => self.null(),
            Expr::Bool(b) => self.bool(*b),
            Expr::Number(n) => self.number(*n),
            Expr::BigInt(n) => self.tagged("bigint", |e| e.string(&n.to_string())),
            Expr::String(s) => self.string(s),
            Expr::Array(items) => {
                self.raw("[[");
                self.items(items, Encoder::expr);
                self.raw("]]");
            }
            Expr::Object(fields) => self.fields(fields, Encoder::expr),
            Expr::Bytes(Bytes { data, kind }) => self.bytes_of_kind(data, *kind),
            Expr::Date(ms) => self.date(*ms),
            Expr::RegExp(re) => self.regexp(&re.source, &re.flags),
            Expr::Url(href) => self.tagged("url", |e| e.string(href)),
            Expr::Error(error) => self.error_expr(error),
            Expr::Set(items) => self.tagged("set", |e| {
                e.raw("[");
                e.items(items, Encoder::expr);
                e.raw("]");
            }),
            Expr::Map(entries) => self.map(entries, Encoder::expr),
            Expr::Blob(kind, body) => self.blob(kind, |e| e.wire_ref(body)),
            Expr::Headers(headers) => self.tagged("headers", |e| e.pairs(headers)),
            Expr::Fetch(fetch) => self.fetch_expr(fetch),
            Expr::Ref(r) => self.wire_ref(r),
        }
    }

    pub(crate) fn wire_ref(&mut self, r: &WireRef) {
        match r {
            WireRef::Export(id) => self.id_ref("export", *id),
            WireRef::Promise(id) => self.id_ref("promise", *id),
            WireRef::Writable(id) => self.id_ref("writable", *id),
            WireRef::Readable(id) => self.id_ref("readable", *id),
            WireRef::Import(import) => self.import("import", import),
            WireRef::Pipeline(import) => self.import("pipeline", import),
            WireRef::Remap(remap) => {
                self.raw(r#"["remap","#);
                self.int(remap.id);
                self.raw(",");
                self.path(&remap.path);
                self.raw(",[");
                for (i, capture) in remap.captures.iter().enumerate() {
                    if i > 0 {
                        self.raw(",");
                    }
                    match capture {
                        Capture::Import(id) => self.id_ref("import", *id),
                        Capture::Export(id) => self.id_ref("export", *id),
                    }
                }
                self.raw("],[");
                self.items(&remap.instructions, Encoder::expr);
                self.raw("]]");
            }
        }
    }

    /// `["pipeline", id, path, args]`, with `args` written by `args`.
    pub(crate) fn pipeline_call(
        &mut self,
        id: i64,
        path: &[PathKey],
        args: impl FnOnce(&mut Self),
    ) {
        self.raw(r#"["pipeline","#);
        self.int(id);
        self.raw(",");
        self.path(path);
        self.raw(",");
        args(self);
        self.raw("]");
    }

    pub(crate) fn path(&mut self, path: &[PathKey]) {
        self.raw("[");
        for (i, key) in path.iter().enumerate() {
            if i > 0 {
                self.raw(",");
            }
            match key {
                PathKey::Name(name) => self.string(name),
                PathKey::Index(index) => self.int(*index),
            }
        }
        self.raw("]");
    }

    pub(crate) fn raw(&mut self, text: &str) {
        self.out.extend_from_slice(text.as_bytes());
    }

    pub(crate) fn int(&mut self, n: i64) {
        serde_json::to_writer(&mut self.out, &n).expect("writing to memory cannot fail");
    }

    fn finite(&mut self, n: f64) {
        // Also maps -0 to 0, as JSON.stringify does.
        if n.fract() == 0.0 && n.abs() <= MAX_SAFE_INTEGER {
            self.int(n as i64);
        } else {
            serde_json::to_writer(&mut self.out, &n).expect("writing to memory cannot fail");
        }
    }

    pub(crate) fn reference(&mut self, r: Ref) {
        match &mut self.refs {
            Refs::Deferred(refs) => refs.push((self.out.len(), r)),
            Refs::Export(f) => {
                let r = f(r);
                self.wire_ref(&r);
            }
            Refs::Forbidden => panic!("the value contains a reference"),
        }
    }

    pub(crate) fn misplaced(&mut self, message: impl Into<Cow<'static, str>>) {
        self.misplaced.get_or_insert(message.into());
    }

    /// Notes a Set element or Map key that a JS receiver would substitute.
    fn substituted(&mut self, substituted: Substituted, message: &'static str) {
        match substituted {
            Substituted::Promise => self.misplaced(message),
            Substituted::Blob => {
                self.misplaced_for_peer.get_or_insert(message);
            }
        }
    }

    fn readable(&mut self, stream: &ReadableStream) {
        self.reference(Ref::Readable(stream.clone()));
    }

    fn tagged(&mut self, tag: &str, operands: impl FnOnce(&mut Self)) {
        self.raw("[");
        self.string(tag);
        self.raw(",");
        operands(self);
        self.raw("]");
    }

    fn id_ref(&mut self, tag: &str, id: i64) {
        self.tagged(tag, |e| e.int(id));
    }

    pub(crate) fn items<T>(&mut self, items: &[T], mut write: impl FnMut(&mut Self, &T)) {
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                self.raw(",");
            }
            write(self, item);
        }
    }

    fn fields<'v, T: 'v>(
        &mut self,
        fields: impl IntoIterator<Item = (&'v String, &'v T)>,
        mut write: impl FnMut(&mut Self, &T),
    ) {
        self.raw("{");
        for (i, (k, v)) in fields.into_iter().enumerate() {
            if i > 0 {
                self.raw(",");
            }
            self.string(k);
            self.raw(":");
            write(self, v);
        }
        self.raw("}");
    }

    fn map<T>(&mut self, entries: &[(T, T)], mut write: impl FnMut(&mut Self, &T)) {
        self.tagged("map", |e| {
            e.raw("[");
            for (i, (k, v)) in entries.iter().enumerate() {
                if i > 0 {
                    e.raw(",");
                }
                e.raw("[");
                write(e, k);
                e.raw(",");
                write(e, v);
                e.raw("]");
            }
            e.raw("]");
        });
    }

    pub(crate) fn bytes_of_kind(&mut self, data: &[u8], kind: Option<BytesKind>) {
        self.tagged("bytes", |e| {
            e.raw("\"");
            let start = e.out.len();
            let len = base64::encoded_len(data.len(), false).expect("byte length overflows");
            e.out.resize(start + len, 0);
            let written = base64::Engine::encode_slice(&BASE64, data, &mut e.out[start..])
                .expect("buffer sized for the encoding");
            e.out.truncate(start + written);
            e.raw("\"");
            if let Some(kind) = kind {
                e.raw(",");
                e.string(kind.name());
            }
        });
    }

    fn date(&mut self, ms: f64) {
        // JS decodes out-of-range dates as invalid, and cannot decode infinities.
        self.tagged("date", |e| {
            if ms.abs() <= MAX_DATE_MS {
                e.number(ms);
            } else {
                e.null();
            }
        });
    }

    fn regexp(&mut self, source: &str, flags: &str) {
        self.tagged("regexp", |e| {
            e.string(source);
            if !flags.is_empty() {
                e.raw(",");
                e.string(flags);
            }
        });
    }

    /// Writes an error, leaving out properties that hold references, which
    /// JS does not send.
    pub(crate) fn error(&mut self, error: &Error) {
        let has_props = error.props.values().any(|v| !contains_ref(v));
        self.error_head(&error.name, &error.message, &error.stack, has_props);
        if has_props {
            self.raw(",");
            self.fields(
                error.props.iter().filter(|(_, v)| !contains_ref(v)),
                Encoder::value,
            );
        }
        self.raw("]");
    }

    fn error_expr(&mut self, error: &ErrorExpr) {
        let has_props = !error.props.is_empty();
        self.error_head(&error.name, &error.message, &error.stack, has_props);
        if has_props {
            self.raw(",");
            self.fields(&error.props, Encoder::expr);
        }
        self.raw("]");
    }

    /// Writes an error up to its properties, leaving the list open.
    fn error_head(&mut self, name: &str, message: &str, stack: &Option<String>, has_props: bool) {
        self.raw(r#"["error","#);
        self.string(name);
        self.raw(",");
        self.string(message);
        match stack {
            Some(stack) => {
                self.raw(",");
                self.string(stack);
            }
            None if has_props => self.raw(",null"),
            None => {}
        }
    }

    fn blob(&mut self, kind: &str, body: impl FnOnce(&mut Self)) {
        self.tagged("blob", |e| {
            e.string(kind);
            e.raw(",");
            body(e);
        });
    }

    fn pairs(&mut self, pairs: &[(String, String)]) {
        self.raw("[");
        for (i, (k, v)) in pairs.iter().enumerate() {
            if i > 0 {
                self.raw(",");
            }
            self.raw("[");
            self.string(k);
            self.raw(",");
            self.string(v);
            self.raw("]");
        }
        self.raw("]");
    }

    fn import(&mut self, tag: &str, import: &ImportRef) {
        self.raw("[");
        self.string(tag);
        self.raw(",");
        self.int(import.id);
        match (&import.path, &import.args) {
            (path, Some(args)) => {
                self.raw(",");
                self.path(path.as_deref().unwrap_or_default());
                self.raw(",[");
                self.items(args, Encoder::expr);
                self.raw("]");
            }
            (Some(path), None) => {
                self.raw(",");
                self.path(path);
            }
            (None, None) => {}
        }
        self.raw("]");
    }

    fn readable_body(&mut self, stream: &ReadableStream) {
        self.reference(Ref::Readable(stream.clone()));
    }

    fn fetch_expr(&mut self, fetch: &FetchExpr) {
        let stream = |e: &mut Self, r: &WireRef| e.wire_ref(r);
        match fetch {
            FetchExpr::Request(r) => self.request(r, stream),
            FetchExpr::Response(r) => self.response(r, stream),
        }
    }

    /// Writes `r`, whose stream body `stream` writes.
    fn request<S>(&mut self, r: &Request<S>, stream: impl Fn(&mut Self, &S)) {
        self.tagged("request", |e| {
            e.string(&r.url);
            e.raw(",{");
            let mut fields = Vec::new();
            if r.method != "GET" {
                e.field_name(&mut fields, "method");
                e.string(&r.method);
            }
            if !r.headers.is_empty() {
                e.field_name(&mut fields, "headers");
                e.pairs(&r.headers);
            }
            if let Some(body) = &r.body {
                e.field_name(&mut fields, "body");
                e.body(body, stream);
                // Node's `Request` constructor requires `duplex` for a stream
                // body, and the JS decoder does not supply it.
                if matches!(body, Body::Stream(_)) && !r.init.contains_key("duplex") {
                    e.field_name(&mut fields, "duplex");
                    e.string("half");
                }
            }
            e.init_fields(&mut fields, &r.init, &["method", "headers", "body"]);
            e.raw("}");
        });
    }

    /// Writes `r`, whose stream body `stream` writes.
    fn response<S>(&mut self, r: &Response<S>, stream: impl Fn(&mut Self, &S)) {
        self.tagged("response", |e| {
            match &r.body {
                Some(body) => e.body(body, stream),
                None => e.null(),
            }
            e.raw(",{");
            let mut fields = Vec::new();
            if r.status != 200 {
                e.field_name(&mut fields, "status");
                e.int(r.status.into());
            }
            if !r.status_text.is_empty() {
                e.field_name(&mut fields, "statusText");
                e.string(&r.status_text);
            }
            if !r.headers.is_empty() {
                e.field_name(&mut fields, "headers");
                e.pairs(&r.headers);
            }
            e.init_fields(&mut fields, &r.init, &["status", "statusText", "headers"]);
            e.raw("}");
        });
    }

    fn body<S>(&mut self, body: &Body<S>, stream: impl Fn(&mut Self, &S)) {
        match body {
            Body::Text(s) => self.string(s),
            Body::Bytes(data) => self.bytes(data),
            Body::Stream(s) => stream(self, s),
        }
    }

    /// Writes the fields of `init` other than `reserved` that are not
    /// written already.
    fn init_fields<'k>(
        &mut self,
        fields: &mut Vec<&'k str>,
        init: &'k Map<String, Json>,
        reserved: &[&str],
    ) {
        for (key, value) in init {
            if !reserved.contains(&key.as_str()) && !fields.contains(&key.as_str()) {
                self.field_name(fields, key);
                serde_json::to_writer(&mut self.out, value).expect("writing to memory cannot fail");
            }
        }
    }

    fn field_name<'k>(&mut self, fields: &mut Vec<&'k str>, name: &'k str) {
        if !fields.is_empty() {
            self.raw(",");
        }
        fields.push(name);
        self.string(name);
        self.raw(":");
    }
}

/// Values JS stringifies as plain integers; `f64` holds them exactly.
const MAX_SAFE_INTEGER: f64 = 9007199254740991.0;

/// Whether a value holds a reference, which keeps it out of an error's
/// properties.
fn contains_ref(value: &Value) -> bool {
    match value {
        Value::Ref(_) => true,
        Value::Array(items) | Value::Set(js::Set(items)) => items.iter().any(contains_ref),
        Value::Object(fields) => fields.values().any(contains_ref),
        Value::Map(js::Map(entries)) => entries
            .iter()
            .any(|(k, v)| contains_ref(k) || contains_ref(v)),
        Value::Error(e) => e.props.values().any(contains_ref),
        Value::Blob(_) => true,
        Value::Request(r) => matches!(r.body, Some(Body::Stream(_))),
        Value::Response(r) => matches!(r.body, Some(Body::Stream(_))),
        _ => false,
    }
}
