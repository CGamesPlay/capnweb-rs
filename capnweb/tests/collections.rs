//! Promises, Blobs and stubs inside Sets and Maps, ported from the "promises,
//! Blobs, and stubs inside a Set" and "promises, Blobs, and stubs inside a
//! Map" blocks of `__tests__/index.test.ts` in
//! https://github.com/cloudflare/capnweb at capnweb@0.13.1. Each test names
//! the `it` case it ports.
//!
//! A promise is delivered by substituting its result where it sits, which is
//! not possible for a Set element or a Map key, so calls reject such
//! arguments before sending them. JS throws synchronously; here the returned
//! promise rejects. A JS receiver gets a Blob behind a promise, so a Blob
//! cannot be sent there either, though a local object accepts it.

mod common;

use cgamesplay_capnweb::js;
use cgamesplay_capnweb::{Promise, ReadableStream, Ref, Result, Stub, Target, Value, pipe};
use common::*;

const SET_ERROR: &str = "Cannot pass a promise as an element of a Set.";
const MAP_ERROR: &str = "Cannot pass a promise as a key of a Map.";
const BLOB_SET_ERROR: &str = "Cannot serialize a Blob as an element of a Set.";
const BLOB_MAP_ERROR: &str = "Cannot serialize a Blob as a key of a Map.";

/// Port of `SetTarget` and `MapTarget`, for both kinds of container.
struct ContainerTarget;

impl Target for ContainerTarget {
    async fn call(&self, method: &str, mut args: Vec<Value>) -> Result<Value> {
        match method {
            "square" => {
                let i = expect_num(&args[0]);
                Ok(num(i * i))
            }
            // Returns the container as it arrived, so the caller can see
            // whether promises were substituted.
            "inspect" => Ok(args.remove(0)),
            // Returns a promise inside a Set, which cannot be sent.
            "makePromiseSet" => {
                let square = Stub::new(ContainerTarget).call("square", (3.0,));
                Ok(Value::Set(js::Set(vec![promise_value(&square)])))
            }
            // Both ends of a pipe, so the caller can write to one.
            "makePipe" => {
                let (writable, readable) = pipe();
                Ok(Value::Array(vec![
                    Value::Ref(Ref::Writable(writable)),
                    Value::Ref(Ref::Readable(readable)),
                ]))
            }
            "makeBlobKeyMap" => Ok(Value::Map(js::Map(vec![(blob(), text("value"))]))),
            "makeCounter" => Ok(stub_value(&Stub::new(Counter::new(expect_num(&args[0]))))),
            // Returns the stub inside a Set and as a Map key.
            "bounce" => Ok(Value::Array(vec![
                Value::Set(js::Set(vec![args[0].clone()])),
                Value::Map(js::Map(vec![(
                    args[0].clone(),
                    Value::String("counter".into()),
                )])),
            ])),
            // Increments every Set element or Map key.
            "incrementAll" => {
                let counters = match args.remove(0) {
                    Value::Set(js::Set(elements)) => elements,
                    Value::Map(js::Map(entries)) => {
                        entries.into_iter().map(|(key, _)| key).collect()
                    }
                    other => panic!("expected a Set or Map, got {other:?}"),
                };
                let mut results = Vec::new();
                for counter in counters {
                    results.push(expect_stub(counter).call("increment", ()).await?);
                }
                Ok(Value::Array(results))
            }
            _ => panic!("unexpected method {method}"),
        }
    }
}

fn promise_value(promise: &Promise) -> Value {
    Value::Ref(Ref::Promise(promise.clone()))
}

fn text(s: &str) -> Value {
    Value::String(s.into())
}

fn object(key: &str, value: Value) -> Value {
    Value::Object([(key.to_owned(), value)].into_iter().collect())
}

fn blob() -> Value {
    Value::Blob(js::Blob {
        kind: String::new(),
        body: ReadableStream::new(futures::stream::empty()),
    })
}

/// The error message `promise` rejects with.
async fn rejection(promise: Promise) -> String {
    promise.await.unwrap_err().message
}

// Set: "rejects a promise sent inside a Set"
#[test]
fn rejects_a_promise_sent_inside_a_set() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let promise = harness.stub.call("square", (3.0,));
        let set = Value::Set(js::Set(vec![
            text("alpha"),
            promise_value(&promise),
            text("omega"),
        ]));
        let rejected = harness.stub.call("inspect", (set,));
        assert_eq!(rejection(rejected).await, SET_ERROR);

        // The session still works, and the failed call was never sent:
        // the only pushes are `square` and the call below.
        let set = Value::Set(js::Set(vec![text("alpha"), text("omega")]));
        let result = harness.stub.call("inspect", (set.clone(),)).await;
        assert_eq!(result, Ok(set));
        assert_eq!(harness.logged("c>s", "push").len(), 2);
    });
}

// Set: "rejects a promise in a Set passed to a local stub"
#[test]
fn rejects_a_promise_in_a_set_passed_to_a_local_stub() {
    run(|_| async move {
        let drops = DropCount::default();
        let stub = Stub::new(ContainerTarget);
        let promise = stub.call("square", (3.0,));
        let counter = Stub::new(Counter::counted(5.0, drops.clone()));
        let set = Value::Set(js::Set(vec![stub_value(&counter), promise_value(&promise)]));
        let rejected = stub.call("inspect", (set,));
        assert_eq!(rejection(rejected).await, SET_ERROR);

        // The rejected call kept no reference to the counter.
        drop(counter);
        assert_eq!(drops.get(), 1);
    });
}

// Set: "rejects a Blob in a Set returned to the caller", with a promise
// standing in for the Blob, which arrives as a promise in JS.
#[test]
fn rejects_a_promise_in_a_set_returned_to_the_caller() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let rejected = harness.stub.call("makePromiseSet", ());
        assert_eq!(rejection(rejected).await, SET_ERROR);

        // The session still works.
        let result = harness.stub.call("square", (2.0,)).await;
        assert_eq!(result, Ok(num(4.0)));
    });
}

// Set: "rejects a Blob sent inside a Set"
// Map: "rejects a Blob sent as a Map key"
#[test]
fn rejects_a_blob_sent_inside_a_set_or_as_a_map_key() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let stream = Value::Ref(Ref::Readable(ReadableStream::new(futures::stream::empty())));
        let set = Value::Set(js::Set(vec![stream, blob()]));
        let rejected = harness.stub.call("inspect", (set,));
        assert_eq!(rejection(rejected).await, BLOB_SET_ERROR);
        let map = Value::Map(js::Map(vec![(blob(), text("value"))]));
        let rejected = harness.stub.call("inspect", (map,));
        assert_eq!(rejection(rejected).await, BLOB_MAP_ERROR);

        // Neither call was sent, and neither opened a pipe for its streams.
        assert_eq!(harness.stub.call("square", (2.0,)).await, Ok(num(4.0)));
        assert_eq!(harness.logged("c>s", "push").len(), 1);
        assert!(harness.logged("c>s", "pipe").is_empty());
    });
}

// Not upstream: a call made on a local promise before it resolves to a
// remote stub is forwarded once it does, and its arguments are checked like
// those of a direct call.
#[test]
fn rejects_a_blob_in_a_set_forwarded_to_the_peer() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let remote = stub_value(&harness.stub);
        let forwarder = Stub::from_fn(move |_args: Vec<Value>| {
            let remote = remote.clone();
            async move { Ok(remote) }
        });
        let rejected = forwarder
            .apply(())
            .call("inspect", (Value::Set(js::Set(vec![blob()])),));
        assert_eq!(rejection(rejected).await, BLOB_SET_ERROR);
        assert!(harness.logged("c>s", "push").is_empty());
    });
}

// Not upstream: a stream chunk goes to the peer like a call argument.
#[test]
fn rejects_a_blob_in_a_set_written_to_a_remote_stream() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let Ok(Value::Array(ends)) = harness.stub.call("makePipe", ()).await else {
            panic!("expected both ends of a pipe");
        };
        let Value::Ref(Ref::Writable(writable)) = &ends[0] else {
            panic!("expected a writable stream, got {:?}", ends[0]);
        };
        let error = writable
            .write(Value::Set(js::Set(vec![blob()])))
            .await
            .unwrap_err();
        assert_eq!(error.message, BLOB_SET_ERROR);
        assert!(harness.logged("c>s", "stream").is_empty());
    });
}

// Map: "rejects a Blob key in a Map returned to the caller"
#[test]
fn rejects_a_blob_key_in_a_map_returned_to_the_caller() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let rejected = harness.stub.call("makeBlobKeyMap", ());
        assert_eq!(rejection(rejected).await, BLOB_MAP_ERROR);
    });
}

// Set: "accepts a Blob in a Set passed to a local stub"
#[test]
fn accepts_a_blob_in_a_set_passed_to_a_local_stub() {
    run(|_| async move {
        let set = Value::Set(js::Set(vec![blob()]));
        let result = Stub::new(ContainerTarget)
            .call("inspect", (set.clone(),))
            .await;
        assert_eq!(result, Ok(set));
    });
}

// Set: "accepts a promise nested inside a Set element"
#[test]
fn accepts_a_promise_nested_inside_a_set_element() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let promise = harness.stub.call("square", (4.0,));
        let set = Value::Set(js::Set(vec![object("value", promise_value(&promise))]));
        let result = harness.stub.call("inspect", (set,)).await;
        assert_eq!(
            result,
            Ok(Value::Set(js::Set(vec![object("value", num(16.0))])))
        );
    });
}

/// Checks that `stub` can increment `counter`, a counter stub, sent inside a
/// Set and then as a Map key.
async fn increments_in_a_set_and_as_a_map_key(stub: &Stub, counter: Value) {
    let set = Value::Set(js::Set(vec![counter.clone()]));
    let result = stub.call("incrementAll", (set,)).await;
    assert_eq!(result, Ok(Value::Array(vec![num(6.0)])));

    let map = Value::Map(js::Map(vec![(counter, text("counter"))]));
    let result = stub.call("incrementAll", (map,)).await;
    assert_eq!(result, Ok(Value::Array(vec![num(7.0)])));
}

// Set: "accepts a stub sent inside a Set"
// Map: "accepts a stub sent as a Map key"
#[test]
fn accepts_a_stub_sent_inside_a_set_or_as_a_map_key() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let counter = stub_value(&Stub::new(Counter::new(5.0)));
        increments_in_a_set_and_as_a_map_key(&harness.stub, counter).await;
    });
}

// Set: "accepts a stub pointing back at the peer inside a Set"
// Map: "accepts a stub pointing back at the peer as a Map key"
#[test]
fn accepts_a_stub_pointing_back_at_the_peer_inside_a_set_or_as_a_map_key() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let counter = harness.stub.call("makeCounter", (5.0,)).await.unwrap();
        increments_in_a_set_and_as_a_map_key(&harness.stub, counter).await;
    });
}

// Set: "accepts a stub in a Set returned to the caller"
// Map: "accepts a stub as a Map key returned to the caller"
#[test]
fn accepts_a_stub_inside_a_set_or_as_a_map_key_returned_to_the_caller() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let counter = stub_value(&Stub::new(Counter::new(5.0)));
        let Ok(Value::Array(mut bounced)) = harness.stub.call("bounce", (counter,)).await else {
            panic!("expected an array");
        };
        let map = bounced.pop().unwrap();
        let set = bounced.pop().unwrap();

        // The returned stubs remain stubs when sent over the wire again.
        let result = harness.stub.call("incrementAll", (set,)).await;
        assert_eq!(result, Ok(Value::Array(vec![num(6.0)])));
        let result = harness.stub.call("incrementAll", (map,)).await;
        assert_eq!(result, Ok(Value::Array(vec![num(7.0)])));
    });
}

// Set: "accepts a stub in a Set passed to a local stub"
// Map: "accepts a stub as a Map key passed to a local stub"
#[test]
fn accepts_a_stub_inside_a_set_or_as_a_map_key_passed_to_a_local_stub() {
    run(|_| async move {
        let stub = Stub::new(ContainerTarget);
        let counter = stub_value(&Stub::new(Counter::new(5.0)));
        increments_in_a_set_and_as_a_map_key(&stub, counter).await;
    });
}

// Map: "substitutes a promise sent as a Map value"
// Map: "substitutes multiple promise values at their own positions"
#[test]
fn substitutes_promises_sent_as_map_values() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let first = harness.stub.call("square", (3.0,));
        let second = harness.stub.call("square", (4.0,));
        let map = Value::Map(js::Map(vec![
            (text("a"), promise_value(&first)),
            (text("b"), num(0.0)),
            (text("c"), promise_value(&second)),
            (text("d"), promise_value(&first)),
        ]));
        let result = harness.stub.call("inspect", (map,)).await;
        let expected = Value::Map(js::Map(vec![
            (text("a"), num(9.0)),
            (text("b"), num(0.0)),
            (text("c"), num(16.0)),
            (text("d"), num(9.0)),
        ]));
        assert_eq!(result, Ok(expected));
    });
}

// Map: "leaves no residue when a promise is nested inside a Map key or value"
#[test]
fn substitutes_promises_nested_inside_a_map_key_or_value() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let in_key = harness.stub.call("square", (3.0,));
        let in_value = harness.stub.call("square", (4.0,));
        let map = Value::Map(js::Map(vec![(
            object("key", promise_value(&in_key)),
            object("value", promise_value(&in_value)),
        )]));
        let result = harness.stub.call("inspect", (map,)).await;
        let expected = Value::Map(js::Map(vec![(
            object("key", num(9.0)),
            object("value", num(16.0)),
        )]));
        assert_eq!(result, Ok(expected));
    });
}

// Map: "substitutes promise values in a Map passed to a local stub"
#[test]
fn substitutes_promise_values_in_a_map_passed_to_a_local_stub() {
    run(|_| async move {
        let stub = Stub::new(ContainerTarget);
        let first = stub.call("square", (3.0,));
        let second = stub.call("square", (4.0,));
        let map = Value::Map(js::Map(vec![
            (text("alpha"), promise_value(&first)),
            (text("beta"), text("middle")),
            (text("omega"), promise_value(&second)),
        ]));
        let result = stub.call("inspect", (map,)).await;
        let expected = Value::Map(js::Map(vec![
            (text("alpha"), num(9.0)),
            (text("beta"), text("middle")),
            (text("omega"), num(16.0)),
        ]));
        assert_eq!(result, Ok(expected));
    });
}

// Map: "rejects a promise sent as a Map key"
#[test]
fn rejects_a_promise_sent_as_a_map_key() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ContainerTarget));
        let promise = harness.stub.call("square", (3.0,));
        let map = Value::Map(js::Map(vec![
            (text("alpha"), num(1.0)),
            (promise_value(&promise), num(2.0)),
        ]));
        let rejected = harness.stub.call("inspect", (map,));
        assert_eq!(rejection(rejected).await, MAP_ERROR);

        // The session still works, and the failed call was never sent:
        // the only pushes are `square` and the call below.
        let map = Value::Map(js::Map(vec![(text("alpha"), num(1.0))]));
        let result = harness.stub.call("inspect", (map.clone(),)).await;
        assert_eq!(result, Ok(map));
        assert_eq!(harness.logged("c>s", "push").len(), 2);
    });
}

// Map: "rejects a promise key in a Map passed to a local stub"
#[test]
fn rejects_a_promise_key_in_a_map_passed_to_a_local_stub() {
    run(|_| async move {
        let drops = DropCount::default();
        let stub = Stub::new(ContainerTarget);
        let promise = stub.call("square", (3.0,));
        let counter = Stub::new(Counter::counted(5.0, drops.clone()));
        let map = Value::Map(js::Map(vec![
            (text("alpha"), stub_value(&counter)),
            (promise_value(&promise), text("omega")),
        ]));
        let rejected = stub.call("inspect", (map,));
        assert_eq!(rejection(rejected).await, MAP_ERROR);

        // The rejected call kept no reference to the counter.
        drop(counter);
        assert_eq!(drops.get(), 1);
    });
}
