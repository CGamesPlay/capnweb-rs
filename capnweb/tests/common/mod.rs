//! An in-memory transport and test targets for session tests.

#![allow(dead_code, unreachable_pub)]

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use cgamesplay_capnweb::{Error, Result, Session, Stub, Target, Value};
use futures::channel::oneshot;
use futures::executor::{LocalPool, LocalSpawner};
use futures::task::LocalSpawnExt;
use futures::{FutureExt, StreamExt};

/// Runs a test on a single-threaded executor that also runs its connections.
pub fn run<Fut: Future<Output = ()>>(test: impl FnOnce(LocalSpawner) -> Fut) {
    let mut pool = LocalPool::new();
    let spawner = pool.spawner();
    pool.run_until(test(spawner));
}

/// A client and server session connected in memory.
pub struct Harness {
    /// The client's stub on the server's main object.
    pub stub: Stub,
    /// Every message sent, prefixed with `c>s ` or `s>c `.
    pub log: Arc<Mutex<Vec<String>>>,
    disconnect: Option<oneshot::Sender<()>>,
}

impl Harness {
    pub fn new(spawner: &LocalSpawner, main: Stub) -> Harness {
        let (client, stub) = Session::new(None);
        let (server, _) = Session::new(Some(main));
        let (disconnect, stop) = oneshot::channel();
        let log = Arc::default();
        spawner
            .spawn_local(pump(client, server, stop, Arc::clone(&log)))
            .expect("spawn pump");
        Harness {
            stub,
            log,
            disconnect: Some(disconnect),
        }
    }

    /// Drops both sessions, as when the connection is lost.
    pub fn disconnect(&mut self) {
        let _ = self
            .disconnect
            .take()
            .expect("already disconnected")
            .send(());
    }

    /// The logged messages sent in the direction `prefix` (`c>s` or `s>c`)
    /// whose type is `kind`.
    pub fn logged(&self, prefix: &str, kind: &str) -> Vec<String> {
        let start = format!("{prefix} [\"{kind}\"");
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|m| m.starts_with(&start))
            .cloned()
            .collect()
    }
}

async fn pump(
    mut a: Session,
    mut b: Session,
    stop: oneshot::Receiver<()>,
    log: Arc<Mutex<Vec<String>>>,
) {
    let mut stop = stop.fuse();
    loop {
        futures::select_biased! {
            stopped = stop => if stopped.is_ok() { break },
            message = a.next().fuse() => match message {
                Some(message) => {
                    log.lock().unwrap().push(format!("c>s {message}"));
                    let _ = b.receive(&message);
                }
                None => break,
            },
            message = b.next().fuse() => match message {
                Some(message) => {
                    log.lock().unwrap().push(format!("s>c {message}"));
                    let _ = a.receive(&message);
                }
                None => break,
            },
        }
    }
}

/// Lets queued work on the executor run.
pub async fn settle() {
    for _ in 0..20 {
        let mut yielded = false;
        futures::future::poll_fn(|cx| {
            if yielded {
                std::task::Poll::Ready(())
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        })
        .await;
    }
}

/// Polls a session that is not connected to anything until it is idle,
/// returning the messages it sent.
pub async fn settle_session(session: &mut Session) -> Vec<String> {
    let mut sent = Vec::new();
    loop {
        settle().await;
        let before = sent.len();
        futures::future::poll_fn(|cx| {
            while let std::task::Poll::Ready(Some(message)) =
                futures::Stream::poll_next(std::pin::Pin::new(&mut *session), cx)
            {
                sent.push(message);
            }
            std::task::Poll::Ready(())
        })
        .await;
        if sent.len() == before {
            return sent;
        }
    }
}

pub fn num(n: f64) -> Value {
    Value::Number(n)
}

pub fn stub_value(stub: &Stub) -> Value {
    Value::Ref(cgamesplay_capnweb::Ref::Stub(stub.clone()))
}

pub fn expect_stub(value: Value) -> Stub {
    match value {
        Value::Ref(cgamesplay_capnweb::Ref::Stub(stub)) => stub,
        other => panic!("expected a stub, got {other:?}"),
    }
}

pub fn expect_num(value: &Value) -> f64 {
    match value {
        Value::Number(n) => *n,
        other => panic!("expected a number, got {other:?}"),
    }
}

/// Counts drops of the targets that hold it.
#[derive(Clone, Default)]
pub struct DropCount(Arc<AtomicUsize>);

impl DropCount {
    pub fn record(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    pub fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

/// Port of `Counter` from `__tests__/test-util.ts`.
pub struct Counter {
    value: std::sync::Mutex<f64>,
    drops: DropCount,
}

impl Counter {
    pub fn new(i: f64) -> Counter {
        Counter::counted(i, DropCount::default())
    }

    pub fn counted(i: f64, drops: DropCount) -> Counter {
        Counter {
            value: std::sync::Mutex::new(i),
            drops,
        }
    }
}

impl Drop for Counter {
    fn drop(&mut self) {
        self.drops.record();
    }
}

impl Target for Counter {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        match method {
            "increment" => {
                let amount = args.first().map_or(1.0, expect_num);
                let mut value = self.value.lock().unwrap();
                *value += amount;
                Ok(num(*value))
            }
            _ => Err(Error::no_such_method(method).into()),
        }
    }

    async fn get(&self, property: &str) -> Result<Value> {
        Ok(match property {
            "value" => num(*self.value.lock().unwrap()),
            _ => Value::Undefined,
        })
    }
}

/// Port of `TestTarget` from `__tests__/test-util.ts`.
pub struct TestTarget;

impl Target for TestTarget {
    async fn call(&self, method: &str, mut args: Vec<Value>) -> Result<Value> {
        match method {
            "square" => {
                let i = expect_num(&args[0]);
                Ok(num(i * i))
            }
            "callSquare" => {
                let target = expect_stub(args.remove(0));
                let result = target.call("square", (args.remove(0),));
                let mut fields = indexmap::IndexMap::new();
                fields.insert(
                    "result".to_owned(),
                    Value::Ref(cgamesplay_capnweb::Ref::Promise(result)),
                );
                Ok(Value::Object(fields))
            }
            "callFunction" => {
                let f = expect_stub(args.remove(0));
                let result = f.apply((args.remove(0),)).await?;
                let mut fields = indexmap::IndexMap::new();
                fields.insert("result".to_owned(), result);
                Ok(Value::Object(fields))
            }
            "throwError" => Err(Error::new("RangeError", "test error").into()),
            "makeCounter" => Ok(stub_value(&Stub::new(Counter::new(expect_num(&args[0]))))),
            "incrementCounter" => {
                let counter = expect_stub(args.remove(0));
                let amount = args.first().map_or(1.0, expect_num);
                counter.call("increment", (amount,)).await
            }
            "generateFibonacci" => {
                let n = expect_num(&args[0]) as usize;
                let mut fib = vec![0.0, 1.0];
                while fib.len() < n {
                    fib.push(fib[fib.len() - 1] + fib[fib.len() - 2]);
                }
                fib.truncate(n);
                Ok(Value::Array(fib.into_iter().map(num).collect()))
            }
            "returnNull" => Ok(Value::Null),
            "returnUndefined" => Ok(Value::Undefined),
            "returnNumber" => Ok(args.remove(0)),
            _ => Err(Error::no_such_method(method).into()),
        }
    }
}
