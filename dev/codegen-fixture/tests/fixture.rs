//! The generated bindings of `protocol/fixture.ts`, against the JS
//! implementation in `peer.mjs`.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cgamesplay_capnweb::js::{self, Bytes};
use cgamesplay_capnweb::typed::MaybeUndefined;
use cgamesplay_capnweb::{IndexMap, ReadableStream, Result, Value, to_value};
use cgamesplay_capnweb_codegen_fixture::protocol::*;
use cgamesplay_capnweb_interop::JsPeer;
use cgamesplay_capnweb_tungstenite::Connection;
use futures::TryStreamExt;

/// A connection to a JS peer serving `FixtureApi`, with [`Greeter`] as the
/// Rust side's main object.
struct Fixture {
    api: FixtureApi,
    _connection: Connection,
    _peer: JsPeer,
}

impl Fixture {
    async fn connect() -> Fixture {
        let peer = JsPeer::spawn_script(&Path::new(env!("CARGO_MANIFEST_DIR")).join("peer.mjs"));
        let url = format!("ws://127.0.0.1:{}/api", peer.port);
        let main = RustService::new(Greeter);
        let (api, connection) = cgamesplay_capnweb_tungstenite::connect(url, Some(main.into()))
            .await
            .expect("connect to the JS peer");
        Fixture {
            api: FixtureApi::from(api),
            _connection: connection,
            _peer: peer,
        }
    }
}

fn bytes(data: &[u8]) -> Bytes {
    Bytes {
        data: data.to_vec(),
        kind: None,
    }
}

struct Greeter;

impl RustServiceServer for Greeter {
    async fn greet(&self, name: String) -> Result<String> {
        Ok(format!("hello, {name}"))
    }

    async fn version(&self) -> Result<String> {
        Ok("1.0".to_owned())
    }

    async fn find(&self, key: String) -> Result<Option<String>> {
        Ok((key == "known").then(|| "found".to_owned()))
    }
}

/// A counter served from Rust.
struct RustCounter(Mutex<f64>);

impl CounterServer for RustCounter {
    async fn increment(&self, by: Option<f64>) -> Result<f64> {
        let mut value = self.0.lock().unwrap();
        *value += by.unwrap_or(1.0);
        Ok(*value)
    }

    async fn clone_(&self) -> Result<Counter> {
        Ok(Counter::new(RustCounter(Mutex::new(
            *self.0.lock().unwrap(),
        ))))
    }

    async fn value(&self) -> Result<f64> {
        Ok(*self.0.lock().unwrap())
    }
}

impl FixtureApiBumpLimitedCounterServer for RustCounter {
    async fn increment(&self, by: Option<f64>) -> Result<f64> {
        CounterServer::increment(self, by).await
    }
}

#[tokio::test]
async fn data_round_trips() {
    let fixture = Fixture::connect().await;
    let item = Item {
        id: "i1".to_owned(),
        name: "first".to_owned(),
        count: 2.5,
        done: true,
        tags: vec!["a".to_owned(), "b".to_owned()],
        note: None,
        parent: None,
        counts: IndexMap::from([("x".to_owned(), 1.0)]),
        level: Level::High,
        data: bytes(&[1, 2, 3]),
        extra: Value::Array(vec![Value::Null, Value::String("json".to_owned())]),
        opaque: Value::Object(IndexMap::from([("entries".to_owned(), Value::Number(1.0))])),
    };
    let echoed = fixture.api.echo_item(item.clone()).await.unwrap();
    assert_eq!(to_value(&echoed).unwrap(), to_value(&item).unwrap());

    let noted = Item {
        note: Some("noted".to_owned()),
        parent: Some("i0".to_owned()),
        ..item
    };
    let echoed = fixture.api.echo_item(noted).await.unwrap();
    assert_eq!(echoed.note.as_deref(), Some("noted"));
    assert_eq!(echoed.parent.as_deref(), Some("i0"));
}

#[tokio::test]
async fn unions_cross_in_each_representation() {
    let fixture = Fixture::connect().await;
    let api = &fixture.api;

    let square = Shape::Square {
        side: 3.0,
        label: Some("big".to_owned()),
    };
    assert_eq!(
        api.describe(square.clone()).await.unwrap(),
        "square of side 3 labeled big"
    );
    assert_eq!(
        api.describe(Shape::Circle { radius: 1.0 }).await.unwrap(),
        "circle of radius 1"
    );
    assert_eq!(api.describe(Shape::Point).await.unwrap(), "point");
    assert_eq!(api.describe(Shape::Dot).await.unwrap(), "dot");

    assert_eq!(
        api.area(square).await.unwrap(),
        Outcome::True { value: 9.0 }
    );
    assert_eq!(
        api.area(Shape::Circle { radius: 1.0 }).await.unwrap(),
        Outcome::False {
            error: "circles are not supported".to_owned(),
            code: None,
        }
    );

    let defaults = Source::Defaults(SourceDefaults::Defaults);
    let profile = Source::Variant0(SourceVariant0 {
        profile: "default".to_owned(),
    });
    assert_eq!(api.pick(defaults.clone()).await.unwrap(), profile);
    assert_eq!(api.pick(profile).await.unwrap(), defaults);

    let ops = api
        .apply(vec![
            Op::Set(OpSetTag::Set, "a".to_owned(), Value::Number(1.0)),
            Op::Delete(OpDeleteTag::Delete, "b".to_owned()),
        ])
        .await
        .unwrap();
    assert_eq!(
        ops,
        [
            Op::Delete(OpDeleteTag::Delete, "a".to_owned()),
            Op::Set(OpSetTag::Set, "b".to_owned(), Value::Null),
        ]
    );

    let stream = FixtureApiStdinInput::Stream(FixtureApiStdinInputStream::Stream);
    assert_eq!(api.stdin(stream).await.unwrap(), "stream");
    let bytes = FixtureApiStdinInput::Bytes(bytes(&[0; 4]));
    assert_eq!(api.stdin(bytes).await.unwrap(), "4 bytes");
}

#[tokio::test]
async fn pipelines_through_fields_and_capabilities() {
    let fixture = Fixture::connect().await;
    let watch = fixture.api.watch_counter(5.0);
    let counter = watch.pipeline.view();
    let incremented = counter.pipeline.increment(MaybeUndefined::Value(2.0));
    assert_eq!(incremented.await.unwrap(), 7.0);
    assert_eq!(watch.pipeline.label().await.unwrap(), "from 5");
    assert_eq!(counter.await.unwrap().value().await.unwrap(), 7.0);
}

#[tokio::test]
async fn maps_results_where_they_are() {
    let fixture = Fixture::connect().await;
    let api = &fixture.api;
    let sizes = api.sizes().map(|item| item.pipeline.size());
    assert_eq!(sizes.await.unwrap(), [1.0, 2.0]);
    assert_eq!(api.sizes().await.unwrap()[1].id, "b");
    let bumped = api.make_counter(2.0).map(|counter| api.bump(counter));
    assert_eq!(bumped.await.unwrap(), 3.0);
}

#[tokio::test]
async fn reads_properties_and_calls_escaped_names() {
    let fixture = Fixture::connect().await;
    let counter = fixture.api.make_counter(3.0).await.unwrap();
    let copy = counter.clone_().await.unwrap();
    counter.increment(MaybeUndefined::Undefined).await.unwrap();
    assert_eq!(counter.value().await.unwrap(), 4.0);
    assert_eq!(copy.value().await.unwrap(), 3.0);
}

#[tokio::test]
async fn serves_capabilities_passed_as_arguments() {
    let fixture = Fixture::connect().await;
    let api = &fixture.api;

    struct Recorder(Arc<Mutex<Vec<String>>>);
    impl ListenerServer for Recorder {
        async fn notify(&self, event: String) -> Result<()> {
            self.0.lock().unwrap().push(event);
            Ok(())
        }
    }
    let events = Arc::default();
    let listener = Listener::new(Recorder(Arc::clone(&events)));
    let names = vec!["start".to_owned(), "stop".to_owned()];
    api.listen(listener, names.clone()).await.unwrap();
    assert_eq!(*events.lock().unwrap(), names);

    // Counter is both called (from make_counter) and served (here).
    let served = Counter::new(RustCounter(Mutex::new(1.0)));
    assert_eq!(api.bump(served).await.unwrap(), 2.0);
    assert_eq!(api.bump(api.make_counter(10.0)).await.unwrap(), 11.0);

    let limited = FixtureApiBumpLimitedCounter::new(RustCounter(Mutex::new(1.0)));
    assert_eq!(api.bump_limited(limited).await.unwrap(), 11.0);
}

#[tokio::test]
async fn calls_and_serves_functions() {
    let fixture = Fixture::connect().await;

    struct Squarer;
    impl SquareServer for Squarer {
        async fn call(&self, n: f64) -> Result<f64> {
            Ok(n * n)
        }
    }
    let served = Square::new(Squarer);
    assert_eq!(fixture.api.call_square(served, 4.0).await.unwrap(), 16.0);

    let square = fixture.api.squarer().await.unwrap();
    assert_eq!(square.call(5.0).await.unwrap(), 25.0);
}

#[tokio::test]
async fn serves_the_server_root() {
    let fixture = Fixture::connect().await;
    assert_eq!(
        fixture.api.ask_rust("Ryan").await.unwrap(),
        "hello, Ryan (1.0)"
    );
    assert!(fixture.api.rust_finds_undefined("unknown").await.unwrap());
    assert!(!fixture.api.rust_finds_undefined("known").await.unwrap());
}

#[tokio::test]
async fn reads_streams() {
    let fixture = Fixture::connect().await;
    let numbers: Vec<Value> = fixture
        .api
        .numbers(3.0)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(numbers, [0.0, 1.0, 2.0].map(Value::Number));
}

#[tokio::test]
async fn dropping_a_disposable_disposes_it() {
    let fixture = Fixture::connect().await;
    let lease = fixture.api.lease().await.unwrap();
    assert!(!fixture.api.lease_released().await.unwrap());
    drop(lease);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !fixture.api.lease_released().await.unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the lease is released");
}

#[tokio::test]
async fn rejections_carry_the_error() {
    let fixture = Fixture::connect().await;
    let err = fixture.api.fail("boom").await.unwrap_err();
    assert_eq!(
        (err.name.as_str(), err.message.as_str()),
        ("RangeError", "boom")
    );
}

#[test]
fn bool_tags_select_the_variant() {
    let outcome = Outcome::True { value: 1.0 };
    let value = to_value(&outcome).unwrap();
    assert_eq!(
        value,
        Value::Object(IndexMap::from([
            ("ok".to_owned(), Value::Bool(true)),
            ("value".to_owned(), Value::Number(1.0)),
        ]))
    );
    assert_eq!(
        cgamesplay_capnweb::from_value::<Outcome<f64>>(value).unwrap(),
        outcome
    );

    let mismatched: Result<Outcome<f64>> =
        cgamesplay_capnweb::from_value(Value::Object(IndexMap::from([
            ("ok".to_owned(), Value::Bool(true)),
            ("error".to_owned(), Value::String("e".to_owned())),
        ])));
    let message = mismatched.unwrap_err().message;
    assert!(message.contains("value"), "{message}");

    let untagged: Result<Outcome<f64>> =
        cgamesplay_capnweb::from_value(Value::Object(IndexMap::new()));
    let message = untagged.unwrap_err().message;
    assert!(message.contains("`ok`"), "{message}");
}

#[tokio::test]
async fn js_types_round_trip() {
    let fixture = Fixture::connect().await;
    let blob_body = ReadableStream::new(futures::stream::iter([Ok(Value::Bytes(bytes(b"hi")))]));
    let values = JsTypes {
        big: "-12345678901234567890".parse().unwrap(),
        at: js::Date(1234.0),
        pattern: js::RegExp {
            source: "a+".to_owned(),
            flags: "g".to_owned(),
        },
        url: js::Url("https://example.com/".to_owned()),
        error: cgamesplay_capnweb::Error::type_error("bad"),
        scores: js::Map(vec![("a".to_owned(), 1.0), ("b".to_owned(), 2.0)]),
        tags: js::Set(vec!["x".to_owned()]),
        blob: js::Blob {
            kind: "text/plain".to_owned(),
            body: blob_body,
        },
        headers: js::Headers(vec![("x-a".to_owned(), "1".to_owned())]),
        request: js::Request {
            url: "https://example.com/".to_owned(),
            method: "GET".to_owned(),
            headers: vec![],
            body: None,
            init: Default::default(),
        },
        response: js::Response {
            status: 404,
            status_text: "Not Found".to_owned(),
            headers: vec![],
            body: None,
            init: Default::default(),
        },
        anything: Value::Bool(true),
    };
    let echoed = fixture.api.echo_js_types(values.clone()).await.unwrap();

    let chunks: Vec<Value> = echoed.blob.body.clone().try_collect().await.unwrap();
    assert_eq!(chunks, vec![Value::Bytes(bytes(b"hi"))]);
    assert_eq!(echoed.blob.kind, "text/plain");
    assert_eq!(echoed.request.url, values.request.url);
    assert_eq!(echoed.response.status, 404);
    assert_eq!(
        (
            echoed.big,
            echoed.at,
            echoed.pattern,
            echoed.url,
            echoed.scores,
            echoed.tags,
            echoed.headers,
            echoed.anything
        ),
        (
            values.big,
            values.at,
            values.pattern,
            values.url,
            values.scores,
            values.tags,
            values.headers,
            values.anything
        ),
    );
    assert_eq!(
        (echoed.error.name.as_str(), echoed.error.message.as_str()),
        ("TypeError", "bad")
    );
}
