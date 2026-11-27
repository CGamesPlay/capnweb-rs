//! The Rust clients against the JS peer and the Rust peer, over HTTP batch
//! and WebSocket. Scenarios that need the server to call the client run over
//! WebSocket only, because a batch cannot answer the server.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use cgamesplay_capnweb::js::{Blob, Body, Bytes, Request};
use cgamesplay_capnweb::{Error, Promise, ReadableStream, Ref, Result, Stub, Target, Value};
use cgamesplay_capnweb_interop::{JsPeer, RustPeer, body_text};
use futures::TryStreamExt;

/// A running peer serving the test API.
enum Peer {
    Js(JsPeer),
    Rust(RustPeer),
}

impl Peer {
    // Async only so that the test macro can treat both peers alike.
    async fn js() -> Peer {
        Peer::Js(JsPeer::spawn())
    }

    async fn rust() -> Peer {
        Peer::Rust(RustPeer::start().await)
    }

    fn url(&self, scheme: &str) -> String {
        let port = match self {
            Peer::Js(peer) => peer.port,
            Peer::Rust(peer) => peer.port,
        };
        format!("{scheme}://127.0.0.1:{port}/api")
    }

    /// Runs `scenario` in an HTTP batch.
    async fn batch<F: Future<Output = ()>>(&self, scenario: impl FnOnce(Stub) -> F) {
        let request = reqwest::Client::new().post(self.url("http"));
        cgamesplay_capnweb_reqwest::batch(request, scenario).await;
    }

    /// Runs `scenario` in a WebSocket session.
    async fn websocket<F: Future<Output = ()>>(&self, scenario: impl FnOnce(Stub) -> F) {
        let url = self.url("ws");
        let (api, _connection) = cgamesplay_capnweb_tungstenite::connect(url, None)
            .await
            .unwrap();
        scenario(api).await;
    }
}

fn num(n: f64) -> Value {
    Value::Number(n)
}

async fn calls(api: Stub) {
    assert_eq!(api.call("square", (3.0,)).await, Ok(num(9.0)));
}

async fn pipelining(api: Stub) {
    let counter = api.call("makeCounter", (5.0,));
    assert_eq!(counter.call("plus", (2.0,)).await, Ok(num(7.0)));
}

async fn map(api: Stub) {
    let sums = api
        .call("range", (3.0,))
        .map(|i| api.call("makeCounter", (i,)).call("plus", (10.0,)));
    let expected = Value::Array(vec![num(10.0), num(11.0), num(12.0)]);
    assert_eq!(sums.await, Ok(expected));
}

async fn errors(api: Stub) {
    let error = api.call("fail", ("bad input",)).await.unwrap_err();
    assert_eq!(
        (error.name.as_str(), error.message.as_str()),
        ("RangeError", "bad input")
    );
}

/// Squares numbers, refusing negative ones, as a client-side object the
/// server calls.
struct Squarer;

impl Target for Squarer {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        match (method, &args[..]) {
            ("square", [Value::Number(n)]) if *n < 0.0 => {
                Err(Error::new("RangeError", "not today").into())
            }
            ("square", [Value::Number(n)]) => Ok(num(n * n)),
            _ => Err(Error::type_error(format!("unexpected call: {method}{args:?}")).into()),
        }
    }
}

async fn callbacks(api: Stub) {
    let squarer = Stub::new(Squarer);
    let result = api.call("callBack", (squarer.clone(), 4.0)).await;
    assert_eq!(result, Ok(num(16.0)));
    // The server passes back the callback's error.
    let error = api.call("callBack", (squarer, -1.0)).await.unwrap_err();
    assert_eq!(
        (error.name.as_str(), error.message.as_str()),
        ("RangeError", "not today")
    );
}

/// Squares numbers, and counts itself in `live` until dropped.
struct WatchedSquarer(Arc<AtomicUsize>);

impl WatchedSquarer {
    fn stub() -> (Stub, Arc<AtomicUsize>) {
        let live = Arc::new(AtomicUsize::new(1));
        (Stub::new(WatchedSquarer(live.clone())), live)
    }
}

impl Drop for WatchedSquarer {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Target for WatchedSquarer {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        Squarer.call(method, args).await
    }
}

/// Waits until the object counted by `live` is dropped, which requires the
/// server to release every reference it held.
async fn assert_released(api: &Stub, live: &AtomicUsize) {
    for _ in 0..100 {
        if live.load(Ordering::SeqCst) == 0 {
            return;
        }
        api.call("square", (1.0,)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the client's object was not released");
}

async fn as_stub(promise: Promise) -> Stub {
    match promise.await {
        Ok(Value::Ref(Ref::Stub(stub))) => stub,
        other => panic!("expected a stub, got {other:?}"),
    }
}

/// The server returns a client capability as is (`mirror`) or behind a
/// forwarder of its own (`wrap`), and the client calls through it.
async fn mirrored_capabilities(api: Stub) {
    for method in ["mirror", "wrap"] {
        let (squarer, live) = WatchedSquarer::stub();
        let mirrored = as_stub(api.call(method, (squarer,))).await;
        assert_eq!(mirrored.call("square", (3.0,)).await, Ok(num(9.0)));
        assert_eq!(api.call("callBack", (mirrored, 4.0)).await, Ok(num(16.0)));
        assert_released(&api, &live).await;

        let (squarer, live) = WatchedSquarer::stub();
        let nested = api.call(method, (api.call(method, (squarer,)),));
        assert_eq!(nested.call("square", (5.0,)).await, Ok(num(25.0)));
        drop(nested);
        assert_released(&api, &live).await;
    }
}

/// The client sends a capability the server already holds, which reuses its
/// export ID.
async fn reintroduced_capabilities(api: Stub) {
    let (squarer, live) = WatchedSquarer::stub();
    let wrapped = as_stub(api.call("wrap", (squarer.clone(),))).await;
    assert_eq!(api.call("callBack", (squarer, 2.0)).await, Ok(num(4.0)));
    drop(wrapped);
    assert_released(&api, &live).await;
}

async fn capabilities_sent_back(api: Stub) {
    let counter = api.call("makeCounter", (5.0,)).await.unwrap();
    assert_eq!(api.call("addTo", (counter, 2.0)).await, Ok(num(7.0)));
}

async fn streams_from_the_server(api: Stub) {
    let Ok(Value::Ref(Ref::Readable(stream))) = api.call("numbers", (3.0,)).await else {
        panic!("expected a ReadableStream");
    };
    let numbers: Vec<Value> = stream.try_collect().await.unwrap();
    assert_eq!(numbers, vec![num(0.0), num(1.0), num(2.0)]);
}

async fn streams_to_the_server(api: Stub) {
    let numbers = [1.0, 2.0, 3.0].map(|n| Ok::<_, Box<Error>>(num(n)));
    let stream = ReadableStream::new(futures::stream::iter(numbers));
    assert_eq!(api.call("sum", (stream,)).await, Ok(num(6.0)));
}

fn text(s: &str) -> Value {
    Value::String(s.into())
}

fn byte_chunks(chunks: &[&str]) -> ReadableStream {
    let chunks: Vec<_> = chunks
        .iter()
        .map(|chunk| {
            Ok(Value::Bytes(Bytes {
                data: chunk.as_bytes().to_vec(),
                kind: None,
            }))
        })
        .collect();
    ReadableStream::new(futures::stream::iter(chunks))
}

async fn blobs(api: Stub) {
    let blob = Value::Blob(Blob {
        kind: "text/plain".into(),
        body: byte_chunks(&["hello ", "blob"]),
    });
    assert_eq!(
        api.call("blobText", (blob,)).await,
        Ok(Value::Array(vec![text("text/plain"), text("hello blob")]))
    );
}

async fn requests(api: Stub) {
    for body in [
        Body::Text("payload".into()),
        Body::Bytes(b"payload".to_vec()),
        Body::Stream(byte_chunks(&["pay", "load"])),
    ] {
        let request = Request {
            url: "https://example.com/x".into(),
            method: "POST".into(),
            headers: vec![("x-a".into(), "1".into())],
            body: Some(body),
            init: Default::default(),
        };
        let Ok(Value::Array(summary)) = api
            .call("requestSummary", (Value::Request(Box::new(request)),))
            .await
        else {
            panic!("expected a summary");
        };
        assert_eq!(summary[..2], [text("POST"), text("https://example.com/x")]);
        // A JS Request may add a content-type of its own.
        let Value::Array(headers) = &summary[2] else {
            panic!("expected headers, got {:?}", summary[2]);
        };
        assert!(
            headers.contains(&Value::Array(vec![text("x-a"), text("1")])),
            "{headers:?}"
        );
        assert_eq!(summary[3], text("payload"));
    }
}

async fn responses(api: Stub) {
    let Ok(Value::Response(response)) = api.call("makeResponse", ("hello",)).await else {
        panic!("expected a Response");
    };
    assert_eq!(
        (response.status, response.status_text.as_str()),
        (201, "Created")
    );
    // JS adds a content-type for a text body.
    assert!(
        response
            .headers
            .contains(&("x-test".to_owned(), "1".to_owned())),
        "{:?}",
        response.headers
    );
    assert_eq!(body_text(response.body).await, Ok("hello".to_owned()));
}

async fn disposal(api: Stub) {
    let live = async || api.call("liveCounters", ()).await;
    let counter = api.call("makeCounter", (1.0,)).await.unwrap();
    assert_eq!(live().await, Ok(num(1.0)));
    drop(counter);
    // The release message is sent asynchronously.
    for _ in 0..100 {
        if live().await == Ok(num(0.0)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the counter was not released");
}

/// Defines one test per scenario, against the peer `$start` returns.
macro_rules! suite {
    ($peer:ident, $start:expr) => {
        mod $peer {
            use super::*;

            mod batch {
                use super::*;
                suite!(@tests $start, batch: calls, pipelining, map, errors);
            }

            mod websocket {
                use super::*;
                suite!(@tests $start, websocket: calls, pipelining, map, errors, callbacks,
                    capabilities_sent_back, streams_from_the_server, streams_to_the_server,
                    blobs, requests, responses, disposal, mirrored_capabilities);
            }
        }
    };
    (@tests $start:expr, $transport:ident: $($scenario:ident),*) => {
        $(
            #[tokio::test]
            async fn $scenario() {
                $start.await.$transport(super::super::$scenario).await;
            }
        )*
    };
}

suite!(js, Peer::js());
suite!(rust, Peer::rust());

#[tokio::test]
async fn reintroduced_capabilities_are_released_by_the_rust_peer() {
    Peer::rust()
        .await
        .websocket(reintroduced_capabilities)
        .await;
}

#[tokio::test]
#[ignore = "capnweb 0.13.1 importStub does not count re-introduced export IDs"]
async fn reintroduced_capabilities_are_released_by_the_js_peer() {
    Peer::js().await.websocket(reintroduced_capabilities).await;
}
