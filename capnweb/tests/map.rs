//! `map()`: recording a mapper function and applying a `remap` to a value.
//!
//! Wire messages marked "JS 0.13.1" were sent by the JS client for the
//! equivalent `.map()` call.

mod common;

use std::future::IntoFuture;

use cgamesplay_capnweb::js;
use cgamesplay_capnweb::{Error, ReadableStream, Result, Session, Stub, Target, Value};
use common::*;
use futures::FutureExt;
use indexmap::IndexMap;

/// A server session on a `TestTarget`, with no peer attached.
fn server() -> Session {
    let (session, _) = Session::new(Some(Stub::new(TestTarget)));
    session
}

#[test]
fn applies_a_remap_to_each_element_of_an_array() {
    run(|_| async move {
        let mut server = server();
        // JS 0.13.1: stub.generateFibonacci(4).map(i => stub.makeCounter(i).increment(3))
        server
            .receive(r#"["push",["pipeline",0,["generateFibonacci"],[4]]]"#)
            .unwrap();
        server
            .receive(
                r#"["push",["remap",1,[],[["import",0]],[["pipeline",-1,["makeCounter"],[["pipeline",0]]],["pipeline",1,["increment"],[3]],["pipeline",2]]]]"#,
            )
            .unwrap();
        server.receive(r#"["pull",2]"#).unwrap();
        assert_eq!(
            settle_session(&mut server).await,
            [
                r#"["resolve",2,[[["promise",-1],["promise",-2],["promise",-3],["promise",-4]]]]"#,
                r#"["resolve",-1,3]"#,
                r#"["resolve",-2,4]"#,
                r#"["resolve",-3,4]"#,
                r#"["resolve",-4,5]"#,
            ]
        );
    });
}

#[test]
fn applies_a_remap_once_to_a_non_array_and_not_at_all_to_null() {
    run(|_| async move {
        let mut server = server();
        // JS 0.13.1: stub.returnNull().map(_ => counter.increment(123)), where
        // `counter` is the client's own stub.
        server
            .receive(r#"["push",["pipeline",0,["returnNull"],[]]]"#)
            .unwrap();
        server
            .receive(
                r#"["push",["remap",1,[],[["export",-1]],[["pipeline",-1,["increment"],[123]],["pipeline",1]]]]"#,
            )
            .unwrap();
        server.receive(r#"["pull",2]"#).unwrap();
        assert_eq!(
            settle_session(&mut server).await,
            [r#"["release",-1,1]"#, r#"["resolve",2,null]"#]
        );

        // JS 0.13.1: stub.returnNumber(2).map(i => counter.increment(i))
        server
            .receive(r#"["push",["pipeline",0,["returnNumber"],[2]]]"#)
            .unwrap();
        server
            .receive(
                r#"["push",["remap",3,[],[["export",-1]],[["pipeline",-1,["increment"],[["pipeline",0]]],["pipeline",1]]]]"#,
            )
            .unwrap();
        server.receive(r#"["pull",4]"#).unwrap();
        // The JS server sends the same messages, with `resolve` before `pull`.
        assert_eq!(
            settle_session(&mut server).await,
            [
                r#"["push",["pipeline",-1,["increment"],[["promise",-1]]]]"#,
                r#"["push",["pipeline",1,[]]]"#,
                r#"["release",1,1]"#,
                r#"["release",-1,1]"#,
                r#"["pull",2]"#,
                r#"["resolve",-1,2]"#,
            ]
        );
    });
}

#[test]
fn applies_nested_remaps() {
    run(|_| async move {
        let mut server = server();
        // JS 0.13.1: stub.generateFibonacci(4).map(i =>
        //     stub.generateFibonacci(i).map(j => stub.generateFibonacci(j)))
        server
            .receive(r#"["push",["pipeline",0,["generateFibonacci"],[4]]]"#)
            .unwrap();
        server
            .receive(
                r#"["push",["remap",1,[],[["import",0],["import",0]],[["pipeline",-1,["generateFibonacci"],[["pipeline",0]]],["remap",1,[],[["import",-2]],[["pipeline",-1,["generateFibonacci"],[["pipeline",0]]],["pipeline",1]]],["pipeline",2]]]]"#,
            )
            .unwrap();
        server.receive(r#"["pull",2]"#).unwrap();
        assert_eq!(
            settle_session(&mut server).await,
            [
                r#"["resolve",2,[[["promise",-1],["promise",-2],["promise",-3],["promise",-4]]]]"#,
                r#"["resolve",-1,[[]]]"#,
                r#"["resolve",-2,[[["promise",-5]]]]"#,
                r#"["resolve",-3,[[["promise",-6]]]]"#,
                r#"["resolve",-4,[[["promise",-7],["promise",-8]]]]"#,
                r#"["resolve",-5,[[]]]"#,
                r#"["resolve",-6,[[]]]"#,
                r#"["resolve",-7,[[]]]"#,
                r#"["resolve",-8,[[0]]]"#,
            ]
        );
    });
}

/// Counts calls to `hang`, which never completes.
struct Hanger(DropCount);

impl Target for Hanger {
    async fn call(&self, _method: &str, _args: Vec<Value>) -> Result<Value> {
        self.0.record();
        futures::future::pending().await
    }
}

#[test]
fn runs_discarded_calls_without_waiting_for_them() {
    run(|_| async move {
        let calls = DropCount::default();
        let (mut server, _) = Session::new(Some(Stub::new(Hanger(calls.clone()))));
        server.receive(r#"["push",[[1,2,3]]]"#).unwrap();
        server
            .receive(
                r#"["push",["remap",1,[],[["import",0]],[["pipeline",-1,["hang"],[["pipeline",0]]],"done"]]]"#,
            )
            .unwrap();
        server.receive(r#"["pull",2]"#).unwrap();
        assert_eq!(
            settle_session(&mut server).await,
            [r#"["resolve",2,[["done","done","done"]]]"#]
        );
        assert_eq!(calls.get(), 3);
    });
}

#[test]
fn malformed_mappers_abort_the_session() {
    let cases = [
        (r#"[]"#, "Invalid empty mapper function."),
        (
            r#"[["export",-1]]"#,
            "A mapper function cannot refer to exports.",
        ),
        (r#"[["pipeline",1]]"#, "no such mapper variable: 1"),
        (r#"[["pipeline",-1]]"#, "no such mapper variable: -1"),
    ];
    for (instructions, message) in cases {
        run(|_| async move {
            let mut server = server();
            let remap = format!(r#"["push",["remap",0,[],[],{instructions}]]"#);
            let error = server.receive(&remap).unwrap_err();
            assert_eq!(error.message, message);
        });
    }
}

// map() over RPC: "supports map() on nulls"
#[test]
fn maps_nulls_and_single_values() {
    run(|spawner| async move {
        let counter = Stub::new(Counter::new(0.0));
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let stub = &harness.stub;

        let promise = stub.call("returnNull", ());
        let result = promise.map(|_| counter.call("increment", (123.0,)));
        assert_eq!(result.await.unwrap(), Value::Null);

        let promise = stub.call("returnUndefined", ());
        let result = promise.map(|_| counter.call("increment", (456.0,)));
        assert_eq!(result.await.unwrap(), Value::Undefined);

        let promise = stub.call("returnNumber", (2.0,));
        let result = promise.map(|i| counter.call("increment", (i,)));
        assert_eq!(result.await.unwrap(), num(2.0));

        let promise = stub.call("returnNumber", (4.0,));
        let result = promise.map(|i| counter.call("increment", (i,)));
        assert_eq!(result.await.unwrap(), num(6.0));
    });
}

// map() over RPC: "supports map() on arrays"
#[test]
fn maps_arrays() {
    run(|spawner| async move {
        let outer_counter = Stub::new(Counter::new(0.0));
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let stub = &harness.stub;

        let fib = stub.call("generateFibonacci", (6.0,));
        let counters = fib.map(|i| {
            let counter = stub.call("makeCounter", (i,));
            let val = counter.call("increment", (3.0,));
            outer_counter.call("increment", ());
            let mut fields = IndexMap::new();
            fields.insert("counter".to_owned(), counter.into());
            fields.insert("val".to_owned(), val.into());
            Value::Object(fields)
        });
        let Value::Array(counters) = counters.await.unwrap() else {
            panic!("expected an array")
        };

        let mut vals = Vec::new();
        let mut values = Vec::new();
        for entry in counters {
            let Value::Object(mut fields) = entry else {
                panic!("expected an object")
            };
            vals.push(expect_num(&fields["val"]));
            let counter = expect_stub(fields.shift_remove("counter").unwrap());
            values.push(expect_num(&counter.get("value").await.unwrap()));
        }
        assert_eq!(vals, [3.0, 4.0, 4.0, 5.0, 6.0, 8.0]);
        assert_eq!(values, [3.0, 4.0, 4.0, 5.0, 6.0, 8.0]);
        assert_eq!(outer_counter.get("value").await.unwrap(), num(6.0));
    });
}

// map() over RPC: "supports nested map()"
#[test]
fn maps_nested() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let stub = &harness.stub;

        let fib = stub.call("generateFibonacci", (7.0,));
        let result = fib.map(|i| {
            stub.call("generateFibonacci", (i,))
                .map(|j| stub.call("generateFibonacci", (j,)))
        });
        assert_eq!(
            to_json(result.await.unwrap()),
            serde_json::json!([
                [],
                [[]],
                [[]],
                [[], [0]],
                [[], [0], [0]],
                [[], [0], [0], [0, 1], [0, 1, 1]],
                [
                    [],
                    [0],
                    [0],
                    [0, 1],
                    [0, 1, 1],
                    [0, 1, 1, 2, 3],
                    [0, 1, 1, 2, 3, 5, 8, 13],
                    [0, 1, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144]
                ],
            ])
        );
    });
}

/// Plain numbers and arrays as JSON, for comparing nested results.
fn to_json(value: Value) -> serde_json::Value {
    match value {
        Value::Number(n) => serde_json::json!(n as i64),
        Value::Array(items) => items.into_iter().map(to_json).collect(),
        other => panic!("unexpected {other:?}"),
    }
}

struct Shelf(DropCount);

impl Target for Shelf {
    async fn call(&self, _method: &str, _args: Vec<Value>) -> Result<Value> {
        let item = Stub::new(Item(self.0.clone()));
        let mut fields = IndexMap::new();
        fields.insert("item".to_owned(), item.into());
        Ok(Value::Object(fields))
    }
}

struct Item(DropCount);

impl Target for Item {
    async fn call(&self, method: &str, _args: Vec<Value>) -> Result<Value> {
        Err(Error::no_such_method(method).into())
    }
}

impl Drop for Item {
    fn drop(&mut self) {
        self.0.record();
    }
}

// map() over RPC: "releases a stub passed in a call made by the callback"
#[test]
fn releases_a_stub_passed_in_a_call_made_by_the_mapper() {
    run(|spawner| async move {
        let drops = DropCount::default();
        let harness = Harness::new(&spawner, Stub::new(Shelf(drops.clone())));
        let sink = Stub::from_fn(|_| async { Ok(Value::String("taken".into())) });

        let entry = harness.stub.call("getItem", ());
        let result = entry.map(|x| sink.apply((x.get("item"),)));
        assert_eq!(result.await.unwrap(), Value::String("taken".into()));
        drop(entry);

        settle().await;
        assert_eq!(drops.get(), 1);
    });
}

// "disposes map captures when the destination hook is broken"
#[test]
fn drops_captures_when_mapping_a_rejected_promise() {
    run(|_| async move {
        let drops = DropCount::default();
        let capture = Stub::new(Counter::counted(0.0, drops.clone()));
        let fail = Stub::from_fn(|_| async { Err(Error::new("Error", "broken").into()) });

        let result = fail.apply(()).map(|x| capture.call("increment", (x,)));
        drop(capture);
        assert_eq!(result.await.unwrap_err().message, "broken");
        assert_eq!(drops.get(), 1);
    });
}

#[test]
fn sends_the_same_remap_as_js() {
    run(|_| async move {
        let (mut client, stub) = Session::new(None);
        let outer = Stub::new(Counter::new(0.0));

        let fib = stub.call("generateFibonacci", (3.0,));
        let counters = fib.map(|i| {
            let counter = stub.call("makeCounter", (i,));
            let val = counter.call("increment", (3.0,));
            outer.call("increment", ());
            let mut fields = IndexMap::new();
            fields.insert("counter".to_owned(), counter.into());
            fields.insert("val".to_owned(), val.into());
            Value::Object(fields)
        });
        let mut counters = counters.into_future();
        assert!((&mut counters).now_or_never().is_none());

        // JS 0.13.1 sends these for the equivalent `.map()` and `await`.
        assert_eq!(
            settle_session(&mut client).await,
            [
                r#"["push",["pipeline",0,["generateFibonacci"],[3]]]"#,
                r#"["push",["remap",1,[],[["import",0],["export",-1]],[["pipeline",-1,["makeCounter"],[["pipeline",0]]],["pipeline",1,["increment"],[3]],["pipeline",-2,["increment"],[]],{"counter":["pipeline",1],"val":["pipeline",2]}]]]"#,
                r#"["pull",2]"#,
            ]
        );
    });
}

#[test]
fn placeholders_cannot_be_used_after_the_mapper_returns() {
    run(|_| async move {
        let stub = Stub::new(TestTarget);
        let mut leaked = None;
        let result = stub.call("returnNumber", (1.0,)).map(|i| {
            leaked = Some(i);
            Value::Null
        });
        assert_eq!(result.await.unwrap(), Value::Null);
        assert_eq!(
            leaked.unwrap().await.unwrap_err().message,
            "Attempted to use an abstract placeholder from a mapper function. Please make sure \
             your map function has no side effects."
        );
    });
}

#[test]
fn a_panicking_mapper_stops_recording() {
    run(|_| async move {
        let stub = Stub::new(TestTarget);
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            stub.call("returnNumber", (1.0,))
                .map(|_| -> Value { panic!("mapper failed") })
        }));
        assert!(panicked.is_err());
        let result = stub.call("square", (3.0,)).await;
        assert_eq!(result.unwrap(), num(9.0));
    });
}

// JS refuses in MapBuilder.createPipe.
#[test]
fn a_stream_inside_a_mapper_fails_the_map() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let stub = &harness.stub;
        let stream = || ReadableStream::new(futures::stream::empty());

        let result = stub.call("returnNumber", (1.0,)).map(|i| {
            let blob = Value::Blob(js::Blob {
                kind: String::new(),
                body: stream(),
            });
            stub.call("makeCounter", (i, blob))
        });
        assert_eq!(
            result.await.unwrap_err().message,
            "Cannot send ReadableStream inside a mapper function."
        );

        let fib = stub.call("generateFibonacci", (2.0,));
        // The inner map's failure fails the outer one, even though the
        // outer mapper drops the inner result.
        let result = fib.map(|_| {
            drop(
                stub.call("returnNumber", (1.0,))
                    .map(|_| Value::from(stream())),
            );
            num(0.0)
        });
        assert_eq!(
            result.await.unwrap_err().message,
            "Cannot send ReadableStream inside a mapper function."
        );

        // The session is still usable.
        let result = stub.call("returnNumber", (3.0,)).await;
        assert_eq!(result, Ok(num(3.0)));
    });
}
