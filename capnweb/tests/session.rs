//! Session behavior, ported from `__tests__/index.test.ts` in
//! https://github.com/cloudflare/capnweb at capnweb@0.13.1. Each test names
//! the upstream `describe` block and `it` case it ports. Cases that test JS
//! API details (`.then()`, Object.prototype, `dup()` on targets,
//! unserializable values) have no Rust counterpart and are not ported.

mod common;

use cgamesplay_capnweb::js;
use cgamesplay_capnweb::{Error, ErrorKind, Result, Session, Stub, Target, Value};
use common::*;

// basic rpc: "supports calls"
#[test]
fn supports_calls() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let result = harness.stub.call("square", (3.0,)).await.unwrap();
        assert_eq!(result, num(9.0));
    });
}

// basic rpc: "supports throwing errors"
#[test]
fn supports_throwing_errors() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let err = harness.stub.call("throwError", ()).await.unwrap_err();
        assert_eq!(err.to_string(), "RangeError: test error");
    });
}

/// Throws an error carrying properties, including a stub, which is not sent.
struct RichErrors;

impl Target for RichErrors {
    async fn call(&self, _method: &str, _args: Vec<Value>) -> Result<Value> {
        let mut err = Error::new("RangeError", "rich");
        err.props
            .insert("code".into(), Value::String("E_RICH".into()));
        err.props
            .insert("when".into(), Value::Date(js::Date(1234.0)));
        err.props.insert(
            "cause".into(),
            Value::Error(Box::new(Error::type_error("inner"))),
        );
        err.props
            .insert("counter".into(), stub_value(&Stub::new(Counter::new(10.0))));
        Err(err.into())
    }
}

// basic rpc: "preserves own properties on thrown errors over RPC",
// "preserves Error.cause on thrown errors over RPC", and "silently drops
// stub-valued error properties without leaking capabilities"
#[test]
fn errors_keep_plain_properties_and_drop_stubs() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(RichErrors));
        let err = harness.stub.call("throwRich", ()).await.unwrap_err();
        assert_eq!(err.to_string(), "RangeError: rich");
        assert_eq!(err.props["code"], Value::String("E_RICH".into()));
        assert_eq!(err.props["when"], Value::Date(js::Date(1234.0)));
        let Value::Error(cause) = &err.props["cause"] else {
            panic!("cause: {:?}", err.props["cause"]);
        };
        assert_eq!(cause.to_string(), "TypeError: inner");
        assert!(!err.props.contains_key("counter"));
    });
}

// basic rpc: "supports passing async functions"
#[test]
fn supports_passing_functions() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let square = Stub::from_fn(|args| async move {
            let i = expect_num(&args[0]);
            Ok(num(i * i))
        });
        let result = harness
            .stub
            .call("callFunction", (square.clone(), 3.0))
            .await
            .unwrap();
        let Value::Object(fields) = result else {
            panic!("{result:?}")
        };
        assert_eq!(fields["result"], num(9.0));
    });
}

// capability-passing: "supports returning an RpcTarget"
#[test]
fn supports_returning_a_target() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let counter = harness.stub.call("makeCounter", (4.0,)).await;
        let counter = expect_stub(counter.unwrap());
        assert_eq!(counter.call("increment", ()).await.unwrap(), num(5.0));
        assert_eq!(counter.call("increment", (4.0,)).await.unwrap(), num(9.0));
        assert_eq!(counter.get("value").await.unwrap(), num(9.0));
    });
}

// capability-passing: "supports passing a stub back over the connection"
#[test]
fn supports_passing_a_stub_back() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let counter = harness.stub.call("makeCounter", (4.0,)).await;
        let counter = expect_stub(counter.unwrap());
        let incremented = harness
            .stub
            .call("incrementCounter", (counter.clone(),))
            .await;
        assert_eq!(incremented.unwrap(), num(5.0));
        let incremented = harness
            .stub
            .call("incrementCounter", (counter.clone(), 4.0))
            .await;
        assert_eq!(incremented.unwrap(), num(9.0));
    });
}

// capability-passing: "supports three-party capability passing"
#[test]
fn supports_three_party_capability_passing() {
    run(|spawner| async move {
        let alice = Harness::new(&spawner, Stub::new(TestTarget));
        let bob = Harness::new(&spawner, Stub::new(TestTarget));
        let counter = alice.stub.call("makeCounter", (10.0,)).await;
        let counter = expect_stub(counter.unwrap());
        let result = bob
            .stub
            .call("incrementCounter", (counter.clone(), 3.0))
            .await;
        assert_eq!(result.unwrap(), num(13.0));
    });
}

/// Port of `BobTarget` from "supports proxying": forwards to Alice.
struct Proxy(Stub);

impl Target for Proxy {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        let alice = self.0.clone();
        match method {
            "getCounter" => alice.call("makeCounter", args).await,
            "getCounterPromise" => Ok(Value::Ref(cgamesplay_capnweb::Ref::Promise(
                alice.call("makeCounter", args),
            ))),
            "incrementCounter" => alice.call("incrementCounter", args).await,
            _ => unreachable!(),
        }
    }
}

// capability-passing: "supports proxying"
#[test]
fn supports_proxying() {
    run(|spawner| async move {
        let alice = Harness::new(&spawner, Stub::new(TestTarget));
        let bob = Harness::new(&spawner, Stub::new(Proxy(alice.stub.clone())));

        let counter = expect_stub(bob.stub.call("getCounter", (4.0,)).await.unwrap());
        assert_eq!(counter.call("increment", (2.0,)).await.unwrap(), num(6.0));

        let pipelined = bob.stub.call("getCounter", (4.0,));
        assert_eq!(pipelined.call("increment", (2.0,)).await.unwrap(), num(6.0));

        let pipelined = bob.stub.call("getCounterPromise", (4.0,));
        assert_eq!(pipelined.call("increment", (2.0,)).await.unwrap(), num(6.0));

        let drops = DropCount::default();
        let local = Stub::new(Counter::counted(10.0, drops.clone()));
        let result = bob
            .stub
            .call("incrementCounter", (local.clone(), 3.0))
            .await;
        assert_eq!(result.unwrap(), num(13.0));
        assert_eq!(local.call("increment", ()).await.unwrap(), num(14.0));
    });
}

/// Hands out counters that report their drops.
struct CounterFactory(DropCount);

impl Target for CounterFactory {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        let counter = || stub_value(&Stub::new(Counter::counted(0.0, self.0.clone())));
        let result = match method {
            "make" => counter(),
            "makeTwice" => {
                let stub = counter();
                let copy = match &stub {
                    Value::Ref(r) => Value::Ref(match r {
                        cgamesplay_capnweb::Ref::Stub(s) => {
                            cgamesplay_capnweb::Ref::Stub(s.clone())
                        }
                        _ => unreachable!(),
                    }),
                    _ => unreachable!(),
                };
                Value::Array(vec![stub, copy])
            }
            "keep" => {
                drop(args);
                Value::Undefined
            }
            _ => unreachable!(),
        };
        Ok(result)
    }
}

// stub disposal over RPC: "disposes remote RpcTarget when stub is disposed",
// and "disposes a returned RpcTarget for every time it appears in a result"
// (in Rust a target is dropped once, when its last reference goes)
#[test]
fn drops_remote_target_when_stub_is_dropped() {
    run(|spawner| async move {
        let drops = DropCount::default();
        let harness = Harness::new(&spawner, Stub::new(CounterFactory(drops.clone())));

        let counter = expect_stub(harness.stub.call("make", ()).await.unwrap());
        settle().await;
        assert_eq!(drops.get(), 0);
        drop(counter);
        settle().await;
        assert_eq!(drops.get(), 1);

        let pair = harness.stub.call("makeTwice", ()).await.unwrap();
        let Value::Array(mut items) = pair else {
            panic!("{pair:?}")
        };
        let second = expect_stub(items.pop().unwrap());
        drop(items);
        settle().await;
        assert_eq!(drops.get(), 1, "one reference is still held");
        drop(second);
        settle().await;
        assert_eq!(drops.get(), 2);
    });
}

// stub disposal over RPC: "disposes RpcTarget that was passed in params" and
// "only disposes remote target when all RPC dups are disposed"
#[test]
fn drops_target_passed_in_params_once_released() {
    run(|spawner| async move {
        let drops = DropCount::default();
        let harness = Harness::new(&spawner, Stub::new(CounterFactory(DropCount::default())));
        let local = Stub::new(Counter::counted(0.0, drops.clone()));
        harness
            .stub
            .call("keep", (local.clone(), local.clone()))
            .await
            .unwrap();
        drop(local);
        settle().await;
        assert_eq!(drops.get(), 1);
    });
}

// stub disposal over RPC: "disposes targets automatically on disconnect"
#[test]
fn drops_targets_on_disconnect() {
    run(|spawner| async move {
        let drops = DropCount::default();
        let mut harness = Harness::new(&spawner, Stub::new(CounterFactory(drops.clone())));
        let counter = expect_stub(harness.stub.call("make", ()).await.unwrap());
        harness.disconnect();
        settle().await;
        assert_eq!(drops.get(), 1);
        let err = counter.call("increment", ()).await.unwrap_err();
        assert_eq!(err.to_string(), "Error: RPC session was dropped.");
    });
}

// Not upstream: a call keeps the targets in its arguments alive until it is
// sent, after the caller drops its stubs.
#[test]
fn call_keeps_targets_in_params_until_sent() {
    run(|spawner| async move {
        let drops = DropCount::default();
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let counter = Stub::new(Counter::counted(0.0, drops.clone()));
        let result = harness.stub.call("incrementCounter", (counter, 5.0));
        assert_eq!(drops.get(), 0);
        assert_eq!(result.await.unwrap(), num(5.0));
        settle().await;
        assert_eq!(drops.get(), 1);
    });
}

// Not upstream: a call that is never sent releases the targets in its
// arguments.
#[test]
fn unsent_call_drops_targets_in_params() {
    run(|spawner| async move {
        let drops = DropCount::default();
        let mut harness = Harness::new(&spawner, Stub::new(TestTarget));
        let counter = Stub::new(Counter::counted(0.0, drops.clone()));
        let result = harness.stub.call("incrementCounter", (counter, 5.0));
        harness.disconnect();
        assert!(result.await.is_err());
        settle().await;
        assert_eq!(harness.logged("c>s", "push"), Vec::<String>::new());
        assert_eq!(drops.get(), 1);
    });
}

// Not upstream: JS shuts the session down when the main stub is disposed;
// here the session lives until it is dropped, and the peer's main object is
// never released.
#[test]
fn dropping_the_main_stub_keeps_the_session() {
    run(|_| async move {
        let (mut session, main) = Session::new(Some(Stub::new(TestTarget)));
        drop(main);
        assert_eq!(settle_session(&mut session).await, Vec::<String>::new());
        session
            .receive(r#"["push",["pipeline",0,["square"],[3]]]"#)
            .unwrap();
        session.receive(r#"["pull",1]"#).unwrap();
        let sent = settle_session(&mut session).await;
        assert_eq!(sent, [r#"["resolve",1,9]"#]);
    });
}

// onRpcBroken: "signals when the connection is lost"
#[test]
fn signals_when_the_connection_is_lost() {
    run(|spawner| async move {
        let mut harness = Harness::new(&spawner, Stub::new(TestTarget));
        let counter = expect_stub(harness.stub.call("makeCounter", (1.0,)).await.unwrap());
        let main_broken = harness.stub.on_broken();
        let counter_broken = counter.on_broken();
        let pending = harness.stub.call("square", (2.0,));
        let pending_broken = pending.on_broken();
        harness.disconnect();
        for err in [
            main_broken.await,
            counter_broken.await,
            pending_broken.await,
        ] {
            assert_eq!(err.to_string(), "Error: RPC session was dropped.");
            assert_eq!(err.kind(), Some(ErrorKind::Disconnected));
        }
    });
}

// deserialization and transport correctness: "delivers the unwrapped abort
// reason to onRpcBroken (not the payload wrapper)"
#[test]
fn peer_abort_reason_reaches_on_broken() {
    run(|_| async move {
        let (mut session, main) = Session::new(None);
        let broken = main.on_broken();
        settle_session(&mut session).await;
        session
            .receive(r#"["abort",["error","RangeError","peer gave up"]]"#)
            .unwrap();
        settle_session(&mut session).await;
        let reason = broken.await;
        assert_eq!(reason.to_string(), "RangeError: peer gave up");
        assert_eq!(reason.kind(), None);
    });
}

// Not upstream: malformed messages abort the session, telling the peer.
#[test]
fn bad_messages_abort_the_session() {
    run(|_| async move {
        let (mut session, _main) = Session::new(None);
        let err = session.receive(r#"["bogus"]"#).unwrap_err();
        assert!(
            err.to_string().starts_with("TypeError: bad RPC message"),
            "{err}"
        );
        let sent: Vec<String> = futures::StreamExt::collect(&mut session).await;
        assert_eq!(sent.len(), 1);
        assert!(
            sent[0].starts_with(r#"["abort",["error","TypeError","bad RPC message"#),
            "{sent:?}"
        );
        assert!(session.receive(r#"["pull",0]"#).is_err());
    });
}

/// Passes on the rejection of the promise it is given.
struct Forwarder(std::sync::Mutex<Option<cgamesplay_capnweb::Promise>>);

impl Target for Forwarder {
    async fn call(&self, _method: &str, _args: Vec<Value>) -> Result<Value> {
        let promise = self.0.lock().unwrap().take().unwrap();
        promise.await
    }
}

// Not upstream: JS can reject with a value that is not an Error. Rust sees
// an Error describing it, and forwarding that Error re-sends the original.
#[test]
fn non_error_rejections_are_forwarded_verbatim() {
    run(|_| async move {
        let (mut client, remote) = Session::new(None);
        let promise = remote.call("fail", ());
        let forwarder = Forwarder(std::sync::Mutex::new(Some(promise)));
        let (mut server, _server_main) = Session::new(Some(Stub::new(forwarder)));

        server
            .receive(r#"["push",["pipeline",0,["forward"],[]]]"#)
            .unwrap();
        server.receive(r#"["pull",1]"#).unwrap();
        settle_session(&mut server).await;
        let sent = settle_session(&mut client).await;
        assert_eq!(
            sent,
            [r#"["push",["pipeline",0,["fail"],[]]]"#, r#"["pull",1]"#]
        );

        client.receive(r#"["reject",1,"nope"]"#).unwrap();
        settle_session(&mut client).await;
        let sent = settle_session(&mut server).await;
        assert_eq!(sent, [r#"["reject",1,"nope"]"#]);
    });
}
