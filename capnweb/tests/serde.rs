//! Typed arguments and results through serde.

mod common;

use std::collections::HashMap;

use cgamesplay_capnweb::js::{self, Bytes, BytesKind};
use cgamesplay_capnweb::{
    Error, ReadableStream, Result, Stub, Target, Value, from_args, from_value, to_value,
};
use common::*;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;

/// The options object of tau's `MuxMachine.spawn`.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpawnOptions {
    #[serde(default)]
    env: HashMap<String, String>,
    stdin: Option<Stdin>,
    merge_stderr: Option<bool>,
}

/// `Uint8Array | "stream"`. `ByteBuf` also accepts strings, so it is tried
/// last.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(untagged)]
enum Stdin {
    Mode(StdinMode),
    Bytes(ByteBuf),
}

#[derive(Debug, PartialEq, Deserialize)]
enum StdinMode {
    #[serde(rename = "stream")]
    Stream,
}

/// A result that carries a capability next to plain data.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Handle {
    file_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    counter: Stub,
}

/// A union where a capability must not be mistaken for plain data.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum NumberOrStub {
    Number(f64),
    Stub(Stub),
}

/// Externally tagged, as serde_json writes enums.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Shape {
    Empty,
    Circle(f64),
    Rect { width: f64, height: f64 },
}

fn object<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
}

#[test]
fn arguments_decode_as_a_tuple() {
    let (path, limit): (String, Option<f64>) =
        from_args(vec![Value::String("/tmp".into())]).unwrap();
    assert_eq!((path.as_str(), limit), ("/tmp", None));

    let error = from_args::<(String, f64)>(vec![num(1.0)]).unwrap_err();
    assert_eq!(error.name, "TypeError");
    assert!(
        error.message.starts_with("argument 0: "),
        "{}",
        error.message
    );
}

#[test]
fn options_objects_decode_into_structs() {
    let options: SpawnOptions = from_value(object([
        ("env", object([("A", Value::String("1".into()))])),
        (
            "stdin",
            Value::Bytes(Bytes {
                data: b"hi".to_vec(),
                kind: None,
            }),
        ),
    ]))
    .unwrap();
    assert_eq!(
        options,
        SpawnOptions {
            env: HashMap::from([("A".into(), "1".into())]),
            stdin: Some(Stdin::Bytes(ByteBuf::from(b"hi".to_vec()))),
            merge_stderr: None,
        }
    );

    let options: SpawnOptions = from_value(object([
        ("stdin", Value::String("stream".into())),
        ("mergeStderr", Value::Bool(true)),
    ]))
    .unwrap();
    assert_eq!(options.stdin, Some(Stdin::Mode(StdinMode::Stream)));
    assert_eq!(options.merge_stderr, Some(true));

    let error =
        from_value::<SpawnOptions>(object([("env", object([("A", num(1.0))]))])).unwrap_err();
    assert!(error.message.starts_with("env.A: "), "{}", error.message);
}

#[test]
fn enums_are_tagged_by_variant_name() {
    let cases = [
        (Shape::Empty, Value::String("empty".into())),
        (Shape::Circle(1.0), object([("circle", num(1.0))])),
        (
            Shape::Rect {
                width: 2.0,
                height: 3.0,
            },
            object([("rect", object([("width", num(2.0)), ("height", num(3.0))]))]),
        ),
    ];
    for (shape, value) in cases {
        assert_eq!(to_value(&shape).unwrap(), value);
        assert_eq!(from_value::<Shape>(value).unwrap(), shape);
    }
}

#[test]
fn capabilities_round_trip_through_structs() {
    run(|_| async move {
        let counter = Stub::new(Counter::new(1.0));
        let handle = Handle {
            file_name: "a.txt".into(),
            reason: None,
            counter: counter.clone(),
        };
        let value = to_value(&handle).unwrap();
        assert_eq!(
            value,
            object([
                ("fileName", Value::String("a.txt".into())),
                ("counter", stub_value(&counter)),
            ])
        );

        let decoded: Handle = from_value(value).unwrap();
        let total = decoded.counter.call("increment", (2.0,)).await.unwrap();
        assert_eq!(total, num(3.0));

        let either: NumberOrStub = from_value(stub_value(&counter)).unwrap();
        match either {
            NumberOrStub::Stub(stub) => assert_eq!(stub, counter),
            NumberOrStub::Number(n) => panic!("decoded as the number {n}"),
        }
    });
}

/// Opens a [`Handle`] on the counter it is given.
struct Opener;

impl Target for Opener {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        if method != "open" {
            return Err(Error::no_such_method(method).into());
        }
        let (file_name, counter): (String, Stub) = from_args(args)?;
        to_value(&Handle {
            file_name,
            reason: Some("test".into()),
            counter,
        })
    }
}

#[test]
fn typed_calls_cross_a_connection() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(Opener));
        let counter = Stub::new(Counter::new(5.0));
        let result = harness.stub.call("open", ("b.txt", counter)).await.unwrap();
        let handle: Handle = from_value(result).unwrap();
        assert_eq!(handle.file_name, "b.txt");
        assert_eq!(handle.reason.as_deref(), Some("test"));
        let total = handle.counter.call("increment", (1.0,)).await.unwrap();
        assert_eq!(total, num(6.0));
    });
}

#[test]
fn bytes_are_byte_containers() {
    let plain = Bytes {
        data: b"hi".to_vec(),
        kind: None,
    };
    let value = to_value(&plain).unwrap();
    assert_eq!(value, Value::Bytes(plain.clone()));
    assert_eq!(from_value::<Bytes>(value).unwrap(), plain);

    let view = Bytes {
        data: b"hi".to_vec(),
        kind: Some(BytesKind::DataView),
    };
    assert_eq!(to_value(&view).unwrap(), Value::Bytes(view.clone()));
    assert_eq!(from_value::<Bytes>(Value::Bytes(view)).unwrap(), plain);
}

#[test]
fn objects_cannot_impersonate_capabilities() {
    run(|_| async move {
        let counter = Stub::new(Counter::new(1.0));
        // The ignored argument parks the real stub, at the index the object
        // names.
        let error = from_args::<(IgnoredAny, NumberOrStub)>(vec![
            stub_value(&counter),
            object([("$capnweb::Value", num(0.0))]),
        ])
        .unwrap_err();
        assert_eq!(
            error.message,
            "argument 1: data did not match any variant of untagged enum NumberOrStub"
        );
    });
}

#[test]
fn types_cannot_impersonate_values() {
    #[derive(Serialize)]
    #[serde(rename = "$capnweb::Value")]
    struct Impostor(f64);

    let error = to_value(&Impostor(1.0)).unwrap_err();
    assert_eq!(
        error.message,
        "$capnweb::Value is serialized only by cgamesplay_capnweb"
    );
}

#[test]
fn values_inside_structs_are_checked_for_sending() {
    #[derive(Serialize)]
    struct Holder {
        held: Value,
    }

    run(|_| async move {
        let promise = Stub::new(Counter::new(1.0)).call("increment", (1.0,));
        let holder = Holder {
            held: Value::Set(js::Set(vec![Value::Ref(cgamesplay_capnweb::Ref::Promise(
                promise,
            ))])),
        };
        let error = to_value(&holder).unwrap_err();
        assert_eq!(
            error.message,
            "Cannot pass a promise as an element of a Set."
        );
    });
}

#[test]
fn capabilities_are_not_mistaken_for_maps() {
    #[derive(Debug, Deserialize)]
    #[serde(untagged)]
    enum MapOrStub {
        Map(HashMap<String, Value>),
        Stub(Stub),
    }
    #[derive(Debug, Deserialize)]
    struct Args {
        maybe: Option<Stub>,
        either: MapOrStub,
    }
    run(|_| async move {
        let counter = Stub::new(Counter::new(1.0));
        let args: Args = from_value(object([
            ("maybe", stub_value(&counter)),
            ("either", stub_value(&counter)),
        ]))
        .unwrap();
        assert_eq!(args.maybe, Some(counter.clone()));
        match args.either {
            MapOrStub::Stub(stub) => assert_eq!(stub, counter),
            MapOrStub::Map(map) => panic!("decoded as the map {map:?}"),
        }

        let either: MapOrStub = from_value(object([("a", num(1.0))])).unwrap();
        match either {
            MapOrStub::Map(map) => assert_eq!(map, HashMap::from([("a".into(), num(1.0))])),
            MapOrStub::Stub(stub) => panic!("decoded as the stub {stub:?}"),
        }
    });
}

#[test]
fn mismatched_values_are_named() {
    let error = from_value::<Stub>(num(1.0)).unwrap_err();
    assert_eq!(error.message, "invalid type: number, expected a stub");
}

/// A field of each JS type that only this crate's conversions carry.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct JsTypes {
    big: js::BigInt,
    re: js::RegExp,
    at: js::Date,
    url: js::Url,
    headers: js::Headers,
    error: Error,
    request: js::Request,
    response: js::Response,
    counts: js::Map<String, f64>,
    tags: js::Set<String>,
}

#[test]
fn js_types_round_trip_through_structs() {
    let types = JsTypes {
        big: "-12345678901234567890".parse().unwrap(),
        re: js::RegExp {
            source: "a+".into(),
            flags: "g".into(),
        },
        at: js::Date(1234.0),
        url: js::Url("https://example.com/".into()),
        headers: js::Headers(vec![("x-a".into(), "1".into())]),
        error: Error::type_error("bad"),
        request: js::Request {
            url: "https://example.com/".into(),
            method: "POST".into(),
            headers: vec![],
            body: Some(js::Body::Text("hi".into())),
            init: Default::default(),
        },
        response: js::Response {
            status: 404,
            status_text: "Not Found".into(),
            headers: vec![],
            body: None,
            init: Default::default(),
        },
        counts: js::Map(vec![("a".into(), 1.0), ("b".into(), 2.0)]),
        tags: js::Set(vec!["x".into()]),
    };
    let value = to_value(&types).unwrap();
    let Value::Object(fields) = &value else {
        panic!("{value:?}")
    };
    assert_eq!(fields["at"], Value::Date(js::Date(1234.0)));
    assert_eq!(
        fields["counts"],
        Value::Map(js::Map(vec![
            (Value::String("a".into()), num(1.0)),
            (Value::String("b".into()), num(2.0)),
        ]))
    );
    assert_eq!(from_value::<JsTypes>(value).unwrap(), types);
}

#[test]
fn collections_carry_capabilities_and_check_their_entries() {
    run(|_| async move {
        let counter = Stub::new(Counter::new(1.0));
        let map = js::Map(vec![("c".to_string(), counter.clone())]);
        let decoded: js::Map<String, Stub> = from_value(to_value(&map).unwrap()).unwrap();
        let total = decoded.0[0].1.call("increment", (2.0,)).await.unwrap();
        assert_eq!(total, num(3.0));

        let set = Value::Set(js::Set(vec![Value::String("x".into())]));
        let error = from_value::<js::Set<f64>>(set).unwrap_err();
        assert_eq!(error.message, "invalid type: string \"x\", expected f64");
    });
}

#[test]
fn blobs_round_trip_with_their_stream() {
    let blob = js::Blob {
        kind: "text/plain".into(),
        body: ReadableStream::new(futures::stream::empty()),
    };
    let decoded: js::Blob = from_value(to_value(&blob).unwrap()).unwrap();
    assert_eq!(decoded, blob);
}

/// `Map<string, number> | Map<string, string>`.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(untagged)]
enum Scores {
    Numbers(js::Map<String, f64>),
    Names(js::Map<String, String>),
}

#[test]
fn collection_arms_are_told_apart_by_their_entries() {
    let map = Value::Map(js::Map(vec![(
        Value::String("a".into()),
        Value::String("x".into()),
    )]));
    let scores: Scores = from_value(map).unwrap();
    assert_eq!(
        scores,
        Scores::Names(js::Map(vec![("a".into(), "x".into())]))
    );
}
