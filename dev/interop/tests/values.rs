//! Checks the Rust codec against the JS one, using the corpus in
//! `values.mjs`.

use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

use cgamesplay_capnweb::__interop::{encode_plain, reencode};
use cgamesplay_capnweb::js::{self, BigInt, Bytes, BytesKind, Request, Response};
use cgamesplay_capnweb::{Error, Value};
use indexmap::IndexMap;
use serde_json::{Value as Json, json};

fn run_values_script(mode: &str, stdin: &str) -> Output {
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("values.mjs");
    let mut child = Command::new("node")
        .arg(script)
        .arg(mode)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to start node");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "values.mjs {mode} failed (did you run `argc setup`?):\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

/// The corpus as `(name, json)` pairs, encoded by JS.
fn js_corpus() -> Vec<(String, Json)> {
    let output = run_values_script("encode", "");
    let corpus: Vec<_> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| {
            let (name, json) = line.split_once('\t').unwrap();
            (name.to_owned(), serde_json::from_str(json).unwrap())
        })
        .collect();
    assert!(corpus.len() > 50, "corpus is suspiciously small");
    corpus
}

/// JS and Rust format large and fractional numbers differently; both parse
/// to the same f64, which is what matters on the wire.
fn numbers_as_f64(json: Json) -> Json {
    match json {
        Json::Number(n) => Json::from(n.as_f64().unwrap()),
        Json::Array(items) => items.into_iter().map(numbers_as_f64).collect(),
        Json::Object(fields) => Json::Object(
            fields
                .into_iter()
                .map(|(k, v)| (k, numbers_as_f64(v)))
                .collect(),
        ),
        other => other,
    }
}

/// Corpus entries built natively in Rust, for checking what JS makes of
/// Rust's own encoding.
fn rust_built_values() -> Vec<(&'static str, Value)> {
    let date = |ms: f64| Value::Date(js::Date(ms));
    let mut details = IndexMap::new();
    details.insert("field".to_owned(), Value::String("name".into()));
    details.insert("when".to_owned(), date(1000.0));
    let mut props = IndexMap::new();
    props.insert("code".to_owned(), Value::Number(42.0));
    props.insert("details".to_owned(), Value::Object(details));
    props.insert(
        "cause".to_owned(),
        Value::Error(Box::new(Error::new("RangeError", "too big"))),
    );
    let pairs = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect::<Vec<_>>()
    };
    let json_map = |json: Json| match json {
        Json::Object(map) => map,
        _ => unreachable!(),
    };
    let mut obj_key = IndexMap::new();
    obj_key.insert("obj".to_owned(), Value::Bool(true));
    vec![
        (
            "numbers",
            Value::Array(
                [
                    0.0,
                    1.5,
                    -7.0,
                    1e21,
                    2f64.powi(60),
                    1e-7,
                    9007199254740991.0,
                ]
                .map(Value::Number)
                .to_vec(),
            ),
        ),
        ("inf", Value::Number(f64::INFINITY)),
        ("negInf", Value::Number(f64::NEG_INFINITY)),
        ("nan", Value::Number(f64::NAN)),
        ("undefined", Value::Undefined),
        (
            "bigintLarge",
            Value::BigInt("-123456789012345678901234567890".parse::<BigInt>().unwrap()),
        ),
        ("invalidDate", date(f64::NAN)),
        ("invalidDate", date(f64::INFINITY)),
        (
            "uint32LittleEndian",
            Value::Bytes(Bytes {
                data: 0x01020304u32.to_le_bytes().to_vec(),
                kind: Some(BytesKind::Uint32Array),
            }),
        ),
        (
            "errorWithExtras",
            Value::Error(Box::new({
                let mut e = Error::type_error("bad input");
                e.props = props;
                e
            })),
        ),
        (
            "mapObjectKey",
            Value::Map(js::Map(vec![
                (Value::String("k".into()), Value::Number(1.0)),
                (Value::Object(obj_key), date(0.0)),
            ])),
        ),
        (
            "headers",
            Value::Headers(js::Headers(pairs(&[
                ("b", "2"),
                ("a", "1"),
                ("set-cookie", "x"),
                ("set-cookie", "y"),
            ]))),
        ),
        (
            "request",
            Value::Request(Box::new(Request {
                url: "https://example.com/r".into(),
                method: "DELETE".into(),
                headers: pairs(&[("x-a", "1")]),
                body: None,
                init: json_map(json!({"redirect": "manual", "referrerPolicy": "no-referrer"})),
            })),
        ),
        (
            "response",
            Value::Response(Box::new(Response {
                status: 204,
                status_text: "No Content".into(),
                headers: pairs(&[("x-b", "2")]),
                body: None,
                init: Default::default(),
            })),
        ),
    ]
}

#[test]
fn rust_reencodes_js_output_identically() {
    for (name, json) in js_corpus() {
        let reencoded = reencode(json.clone()).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(numbers_as_f64(reencoded), numbers_as_f64(json), "{name}");
    }
}

#[test]
fn js_decodes_rust_output_to_the_original_values() {
    let mut lines = String::new();
    for (name, json) in js_corpus() {
        lines += &format!("{name}\t{}\n", reencode(json).unwrap());
    }
    for (name, value) in rust_built_values() {
        lines += &format!("{name}\t{}\n", encode_plain(&value));
    }
    run_values_script("check", &lines);
}
