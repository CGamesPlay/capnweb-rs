//! A server for transport tests, and the targets it offers.

#![allow(dead_code, unreachable_pub)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router;
use axum::extract::Request;
use axum::routing::any;
use cgamesplay_capnweb::{Error, Ref, Result, Stub, Target, Value};

/// A running server with the endpoint at `/rpc`, offering [`Api`].
pub struct Server {
    /// The server's base URL, such as `http://127.0.0.1:1234`.
    pub url: String,
    requests: Arc<AtomicUsize>,
    counters: Arc<AtomicUsize>,
}

impl Server {
    pub async fn start() -> Server {
        Server::start_with(cgamesplay_capnweb_axum::Options::default()).await
    }

    pub async fn start_with(options: cgamesplay_capnweb_axum::Options) -> Server {
        let requests = Arc::new(AtomicUsize::new(0));
        let counters = Arc::new(AtomicUsize::new(0));
        let counter = requests.clone();
        let live = counters.clone();
        let app = Router::new().route(
            "/rpc",
            any(move |request: Request| {
                counter.fetch_add(1, Ordering::SeqCst);
                let api = Api {
                    counters: live.clone(),
                };
                cgamesplay_capnweb_axum::handle_with(request, Stub::new(api), options.clone())
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Server {
            url,
            requests,
            counters,
        }
    }

    /// The number of requests the endpoint has received.
    pub fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }

    /// The endpoint's WebSocket URL.
    pub fn ws_url(&self) -> String {
        format!("{}/rpc", self.url.replacen("http", "ws", 1))
    }

    /// The number of counters the server holds.
    pub fn counters(&self) -> usize {
        self.counters.load(Ordering::SeqCst)
    }
}

pub fn num(n: f64) -> Value {
    Value::Number(n)
}

fn expect_num(value: &Value) -> f64 {
    match value {
        Value::Number(n) => *n,
        other => panic!("expected a number, got {other:?}"),
    }
}

/// The server's main object.
pub struct Api {
    counters: Arc<AtomicUsize>,
}

impl Target for Api {
    async fn call(&self, method: &str, mut args: Vec<Value>) -> Result<Value> {
        match method {
            "square" => Ok(num(expect_num(&args[0]).powi(2))),
            "makeCounter" => {
                self.counters.fetch_add(1, Ordering::SeqCst);
                let counter = Counter(expect_num(&args[0]), self.counters.clone());
                Ok(Stub::new(counter).into())
            }
            "squareWith" => {
                let Value::Ref(Ref::Stub(callback)) = args.remove(0) else {
                    panic!("expected a stub");
                };
                callback.call("square", args).await
            }
            _ => Err(Error::type_error("no such method").into()),
        }
    }
}

/// Adds to its starting value, for pipelining. Counted while it lives.
pub struct Counter(f64, Arc<AtomicUsize>);

impl Drop for Counter {
    fn drop(&mut self) {
        self.1.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Target for Counter {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        assert_eq!(method, "plus");
        let sum = self.0 + expect_num(&args[0]);
        Ok(num(sum))
    }
}

/// Squares numbers, as a client-side object the server calls.
pub struct Squarer;

impl Target for Squarer {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        assert_eq!(method, "square");
        let n = expect_num(&args[0]);
        Ok(num(n * n))
    }
}
