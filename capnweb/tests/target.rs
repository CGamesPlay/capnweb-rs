//! Writing targets and calling them: `async fn` targets, release, and
//! argument tuples.

mod common;

use cgamesplay_capnweb::{Error, Result, Stub, Target, Value};
use common::*;

/// Calls the counter it is given, then reports what it was called with.
struct Relay;

impl Target for Relay {
    async fn call(&self, method: &str, mut args: Vec<Value>) -> Result<Value> {
        if method != "relay" {
            return Err(Error::no_such_method(method).into());
        }
        let counter = expect_stub(args.remove(2));
        let amount = args.remove(1);
        let counted = counter.call("increment", (amount,)).await?;
        Ok(Value::Array(vec![
            Value::String(method.into()),
            args.remove(0),
            counted,
        ]))
    }
}

#[test]
fn async_fn_target_receives_tuple_arguments() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(Relay));
        let counter = Stub::new(Counter::new(10.0));
        let result = harness
            .stub
            .call("relay", ("label", 2.0, counter.clone()))
            .await
            .unwrap();
        assert_eq!(
            result,
            Value::Array(vec![
                Value::String("relay".into()),
                Value::String("label".into()),
                num(12.0),
            ])
        );
    });
}

/// `wait` returns only once the Waiter is released.
struct Waiter(DropCount);

impl Target for Waiter {
    async fn call(&self, method: &str, _args: Vec<Value>) -> Result<Value> {
        match method {
            "wait" => futures::future::pending().await,
            _ => Err(Error::no_such_method(method).into()),
        }
    }

    fn released(&self) {
        self.0.record();
    }
}

// Upstream disposes an RpcTarget once its stubs are disposed, even with calls
// on it still running.
#[test]
fn released_while_a_call_is_in_flight() {
    run(|_| async move {
        let releases = DropCount::default();
        let waiter = Stub::new(Waiter(releases.clone()));
        let mut waiting = waiter.call("wait", ()).into_future();
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(waiter);
        assert_eq!(releases.get(), 1);
    });
}

/// Returns its arguments: all of them from `echo`, the first from `identity`.
struct Echo;

impl Target for Echo {
    async fn call(&self, method: &str, mut args: Vec<Value>) -> Result<Value> {
        match method {
            "echo" => Ok(Value::Array(args)),
            "identity" => Ok(args.remove(0)),
            _ => Err(Error::no_such_method(method).into()),
        }
    }
}

/// An argument that counts how often it is written.
#[derive(Default)]
struct NoCopy(std::sync::atomic::AtomicUsize);

impl serde::Serialize for NoCopy {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        s.serialize_str("written")
    }
}

#[test]
fn remote_calls_write_arguments_without_copying_them() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(Echo));
        let arg = NoCopy::default();
        let result = harness.stub.call("echo", (&arg,)).await;
        assert_eq!(
            result,
            Ok(Value::Array(vec![Value::String("written".into())]))
        );
        assert_eq!(arg.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    });
}

#[test]
fn local_destinations_receive_copies_of_borrowed_arguments() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(Echo));
        let local = Stub::new(Echo);
        let counter = Stub::new(Counter::new(0.0));
        let text = String::from("text");

        let returned = harness.stub.call("identity", (&local,));
        returned.clone().await.unwrap();
        let results = [
            local.call("echo", (&text, &counter)),
            local
                .call("identity", (&local,))
                .call("echo", (&text, &counter)),
            returned.call("echo", (&text, &counter)),
        ];
        for (i, result) in results.into_iter().enumerate() {
            let Value::Array(mut items) = result.await.unwrap() else {
                panic!("echo returns an array")
            };
            assert_eq!(items[0], Value::String("text".into()));
            let counted = expect_stub(items.remove(1)).call("increment", ()).await;
            assert_eq!(counted, Ok(num(i as f64 + 1.0)));
        }
    });
}
