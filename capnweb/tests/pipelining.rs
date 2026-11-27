//! Promise pipelining, e-order, settled imports, and forwarding between
//! sessions, ported from `__tests__/index.test.ts` in
//! https://github.com/cloudflare/capnweb at capnweb@0.13.1. Each test names
//! the upstream `describe` block and `it` case it ports. Upstream cases that
//! build an `RpcPromise` from a JS promise use a call on a local stub here,
//! which also yields a promise resolved locally.

mod common;

use std::sync::{Arc, Mutex};

use std::future::IntoFuture;

use cgamesplay_capnweb::{Promise, Result, Session, Stub, Target, Value};
use common::*;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use futures::task::LocalSpawnExt;

// promise pipelining: "supports passing a promise in arguments"
#[test]
fn supports_passing_a_promise_in_arguments() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let promise = harness.stub.call("square", (2.0,));
        let result = harness.stub.call("square", (promise,));
        assert_eq!(result.await.unwrap(), num(16.0));
    });
}

// promise pipelining: "supports calling a promise"
#[test]
fn supports_calling_a_promise() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let counter = harness.stub.call("makeCounter", (4.0,));
        let first = counter.call("increment", ());
        let second = counter.call("increment", (4.0,));
        assert_eq!(first.await.unwrap(), num(5.0));
        assert_eq!(second.await.unwrap(), num(9.0));
    });
}

// promise pipelining: "supports returning a promise"
#[test]
fn supports_returning_a_promise() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let result = harness
            .stub
            .call("callSquare", (harness.stub.clone(), 3.0))
            .await
            .unwrap();
        let Value::Object(fields) = result else {
            panic!("{result:?}")
        };
        assert_eq!(fields["result"], num(9.0));
    });
}

// promise pipelining: "propagates errors to pipelined calls" and
// "propagates errors to argument-pipelined calls"
#[test]
fn propagates_errors_to_pipelined_calls() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let failed = harness.stub.call("throwError", ());
        let pipelined = failed.call("square", (5.0,));
        let as_argument = harness.stub.call("square", (failed,));
        assert_eq!(
            pipelined.await.unwrap_err().to_string(),
            "RangeError: test error"
        );
        assert_eq!(
            as_argument.await.unwrap_err().to_string(),
            "RangeError: test error"
        );
    });
}

// promise pipelining: "doesn't create an unhandled rejection when a call
// taking a promise fails"
#[test]
fn call_taking_a_local_promise_fails_cleanly() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let local = Stub::new(TestTarget).call("makeCounter", (4.0,));
        let err = harness
            .stub
            .call("noSuchMethod", (local,))
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "TypeError: 'noSuchMethod' is not a function."
        );
    });
}

/// Records the order its methods are called in.
#[derive(Clone, Default)]
struct OrderTarget(Arc<Mutex<Vec<f64>>>);

impl OrderTarget {
    fn recorder(&self) -> Stub {
        let order = self.0.clone();
        Stub::from_fn(move |args| {
            let id = expect_num(&args[0]);
            order.lock().unwrap().push(id);
            async move { Ok(num(id)) }
        })
    }
}

impl Target for OrderTarget {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        match method {
            "recordCall" => {
                let id = expect_num(&args[0]);
                self.0.lock().unwrap().push(id);
                Ok(num(id))
            }
            "getObject" => {
                let mut fields = indexmap::IndexMap::new();
                fields.insert("method1".to_owned(), stub_value(&self.recorder()));
                fields.insert("method2".to_owned(), stub_value(&self.recorder()));
                Ok(Value::Object(fields))
            }
            _ => unreachable!(),
        }
    }
}

// e-order: "maintains e-order for concurrent calls on single stub"
#[test]
fn maintains_e_order_on_a_stub() {
    run(|spawner| async move {
        let target = OrderTarget::default();
        let harness = Harness::new(&spawner, Stub::new(target.clone()));
        let calls: Vec<Promise> = (1..=4)
            .map(|i| harness.stub.call("recordCall", (i as f64,)))
            .collect();
        futures::future::try_join_all(calls.into_iter().map(IntoFuture::into_future))
            .await
            .unwrap();
        assert_eq!(*target.0.lock().unwrap(), [1.0, 2.0, 3.0, 4.0]);
    });
}

// e-order: "maintains e-order for promise-pipelined calls"
#[test]
fn maintains_e_order_on_a_promise() {
    run(|spawner| async move {
        let target = OrderTarget::default();
        let harness = Harness::new(&spawner, Stub::new(target.clone()));
        let object = harness.stub.call("getObject", ());
        let calls: Vec<Promise> = [
            ("method1", 1.0),
            ("method2", 2.0),
            ("method1", 3.0),
            ("method2", 4.0),
        ]
        .into_iter()
        .map(|(method, i)| object.get(method).apply((i,)))
        .collect();
        futures::future::try_join_all(calls.into_iter().map(IntoFuture::into_future))
            .await
            .unwrap();
        assert_eq!(*target.0.lock().unwrap(), [1.0, 2.0, 3.0, 4.0]);
    });
}

/// Returns a counter from `open` once the gate's sender is used or
/// dropped, standing in for a JS promise resolved later.
struct Gate {
    opened: Mutex<Option<oneshot::Receiver<()>>>,
    drops: DropCount,
}

impl Gate {
    fn open_later(drops: DropCount) -> (Stub, oneshot::Sender<()>) {
        let (open, opened) = oneshot::channel();
        let gate = Gate {
            opened: Mutex::new(Some(opened)),
            drops,
        };
        (Stub::new(gate), open)
    }
}

impl Target for Gate {
    async fn call(&self, method: &str, _args: Vec<Value>) -> Result<Value> {
        assert_eq!(method, "open");
        let opened = self.opened.lock().unwrap().take().expect("opened twice");
        let counter = Stub::new(Counter::counted(0.0, self.drops.clone()));
        let _ = opened.await;
        Ok(stub_value(&counter))
    }
}

// constructing RpcPromise: "disposes the eventual target when disposed before
// resolution"
#[test]
fn drops_the_eventual_target_when_dropped_before_resolution() {
    run(|spawner| async move {
        let drops = DropCount::default();
        let (gate, open) = Gate::open_later(drops.clone());
        let counter = gate.call("open", ());
        // Keep the call running after its promise is dropped.
        spawner
            .spawn_local(spawn_await(counter.clone()).map(drop))
            .unwrap();
        drop(counter);
        open.send(()).unwrap();
        settle().await;
        assert_eq!(drops.get(), 1);
    });
}

// constructing RpcPromise: "delivers a call initiated before disposal"
#[test]
fn delivers_a_call_initiated_before_the_promise_is_dropped() {
    run(|_| async move {
        let drops = DropCount::default();
        let (gate, open) = Gate::open_later(drops.clone());
        let counter = gate.call("open", ());
        let result = counter.call("increment", (2.0,));
        drop(counter);
        open.send(()).unwrap();
        assert_eq!(result.await, Ok(num(2.0)));
        settle().await;
        assert_eq!(drops.get(), 1);
    });
}

// Not upstream: a local call runs only when its result is polled, so a chain
// nobody awaits must not keep its target alive.
#[test]
fn drops_the_target_of_an_unawaited_pipelined_call() {
    run(|_| async move {
        let drops = DropCount::default();
        let listener = Stub::new(Listener(drops.clone()));
        let first = listener.call("notify", ());
        let second = first.call("notify", ());
        drop((listener, first, second));
        settle().await;
        assert_eq!(drops.get(), 1);
    });
}

// Not upstream: as in JS, a call nobody awaits still reaches the peer once
// the local promise it was made on resolves to a remote stub.
#[test]
fn sends_an_unawaited_call_made_before_a_local_promise_resolved_to_the_peer() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let remote = stub_value(&harness.stub);
        let forwarder = Stub::from_fn(move |_args: Vec<Value>| {
            let remote = remote.clone();
            async move { Ok(remote) }
        });
        let resolving = forwarder.apply(());
        drop(resolving.call("square", (3.0,)));
        resolving.await.unwrap();
        settle().await;
        assert_eq!(harness.logged("c>s", "push").len(), 1);
    });
}

// Not upstream: `on_broken` of a local call in progress.
#[test]
fn reports_a_local_call_that_rejects_as_broken() {
    run(|_| async move {
        let failing = Stub::new(TestTarget).call("throwError", ());
        let broken = failing.on_broken();
        assert!(failing.await.is_err());
        let reason = broken.now_or_never().expect("broken once rejected");
        assert_eq!(reason.to_string(), "RangeError: test error");
    });
}

// settled import references: "does not cite a released import id after the
// reference has settled"
#[test]
fn settled_promise_can_still_be_passed() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let promise = harness.stub.call("returnNumber", (7.0,));
        assert_eq!(promise.clone().await.unwrap(), num(7.0));
        let squared = harness.stub.call("square", (promise,));
        assert_eq!(squared.await.unwrap(), num(49.0));
        let later = harness.stub.call("returnNumber", (3.0,));
        assert_eq!(later.await.unwrap(), num(3.0));
    });
}

// settled import references: "does not cite a released import id via a
// property of a settled reference"
#[test]
fn settled_promise_property_can_still_be_passed() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let promise = harness.stub.call("callSquare", (harness.stub.clone(), 7.0));
        promise.clone().await.unwrap();
        let squared = harness.stub.call("square", (promise.get("result"),));
        assert_eq!(squared.await.unwrap(), num(2401.0));
    });
}

// settled import references: "still releases settled imports by id"
#[test]
fn settled_imports_are_released() {
    run(|_| async move {
        let (mut client, remote) = Session::new(None);
        let call = remote.call("returnNumber", (1.0,));
        let result = spawn_await(call);
        let sent = settle_session(&mut client).await;
        assert_eq!(
            sent,
            [
                r#"["push",["pipeline",0,["returnNumber"],[1]]]"#,
                r#"["pull",1]"#
            ]
        );
        client.receive(r#"["resolve",1,1]"#).unwrap();
        let sent = settle_session(&mut client).await;
        assert_eq!(sent, [r#"["release",1,1]"#]);
        assert_eq!(result.await, Ok(num(1.0)));
    });
}

/// Starts awaiting a promise, so its pull reaches the session.
fn spawn_await(promise: Promise) -> BoxFuture<'static, Result<Value>> {
    let mut result = promise.into_future();
    assert!((&mut result).now_or_never().is_none());
    result
}

/// Port of `Listener` and `Publisher` from "releases a forwarded stub once
/// the callee releases it".
struct Publisher(Mutex<Option<Stub>>);

impl Target for Publisher {
    async fn call(&self, method: &str, mut args: Vec<Value>) -> Result<Value> {
        match method {
            "subscribe" => {
                *self.0.lock().unwrap() = Some(expect_stub(args.remove(0)));
                Ok(Value::Undefined)
            }
            "publish" => {
                let listener = self.0.lock().unwrap().clone().unwrap();
                listener.call("notify", ()).await
            }
            "unsubscribe" => {
                self.0.lock().unwrap().take();
                Ok(Value::Undefined)
            }
            _ => unreachable!(),
        }
    }
}

struct Listener(DropCount);

impl Target for Listener {
    async fn call(&self, _method: &str, _args: Vec<Value>) -> Result<Value> {
        Ok(Value::String("notified".into()))
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.0.record();
    }
}

// forwarding calls to a stub from another session: "releases a forwarded
// stub once the callee releases it"
#[test]
fn releases_a_forwarded_stub_once_the_callee_releases_it() {
    run(|spawner| async move {
        let far = Harness::new(&spawner, Stub::new(Publisher(Mutex::new(None))));
        let near = Harness::new(&spawner, far.stub.clone());
        let drops = DropCount::default();
        let listener = Stub::new(Listener(drops.clone()));

        near.stub
            .call("subscribe", (listener.clone(),))
            .await
            .unwrap();
        drop(listener);
        let published = near.stub.call("publish", ()).await.unwrap();
        assert_eq!(published, Value::String("notified".into()));
        settle().await;
        assert_eq!(drops.get(), 0);

        near.stub.call("unsubscribe", ()).await.unwrap();
        settle().await;
        assert_eq!(drops.get(), 1);
    });
}

// forwarding calls to a stub from another session: "forwards a pipelined
// argument"
#[test]
fn forwards_a_pipelined_argument() {
    run(|spawner| async move {
        let far = Harness::new(&spawner, Stub::new(TestTarget));
        let near = Harness::new(&spawner, far.stub.clone());
        let counter = near.stub.call("makeCounter", (4.0,));
        let result = near.stub.call("incrementCounter", (counter, 2.0));
        assert_eq!(result.await.unwrap(), num(6.0));
    });
}

// forwarding calls to a stub from another session: "forwards a promise
// exported by the caller" and "doesn't reject a forwarded promise that the
// near session released while pending"
#[test]
fn forwards_a_promise_exported_by_the_caller() {
    run(|spawner| async move {
        let far = Harness::new(&spawner, Stub::new(TestTarget));
        let near = Harness::new(&spawner, far.stub.clone());
        let counter = Stub::new(TestTarget).call("makeCounter", (4.0,));
        let result = near.stub.call("incrementCounter", (counter, 2.0));
        assert_eq!(result.await.unwrap(), num(6.0));
    });
}

// forwarding calls to a stub from another session: "doesn't reject a
// forwarded promise that came from another session"
#[test]
fn forwards_a_promise_from_another_session() {
    run(|spawner| async move {
        let other = Harness::new(&spawner, Stub::new(TestTarget));
        let far = Harness::new(&spawner, Stub::new(TestTarget));
        let near = Harness::new(&spawner, far.stub.clone());
        let counter = other.stub.call("makeCounter", (4.0,));
        let result = near.stub.call("incrementCounter", (counter, 2.0));
        assert_eq!(result.await.unwrap(), num(6.0));
    });
}

// Not upstream: an HTTP batch server answers once everything the client
// pulled is resolved.
#[test]
fn drain_waits_for_pulled_results() {
    run(|_| async move {
        let (mut server, _client_main) = Session::new(Some(Stub::new(TestTarget)));
        server
            .receive(r#"["push",["pipeline",0,["square"],[3]]]"#)
            .unwrap();
        server.receive(r#"["pull",1]"#).unwrap();
        let mut drained = Box::pin(server.drain());
        assert_eq!((&mut drained).now_or_never(), None);
        let sent = settle_session(&mut server).await;
        assert_eq!(sent, [r#"["resolve",1,9]"#]);
        assert_eq!(drained.now_or_never(), Some(Ok(())));
    });
}
