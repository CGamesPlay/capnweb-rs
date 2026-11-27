//! Interop test harness: the JS capnweb implementation as a peer, and a
//! Rust peer serving the same test API.

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router;
use axum::extract::Request;
use axum::routing::any;
use cgamesplay_capnweb::io::{ByteReader, ByteWriter};
use cgamesplay_capnweb::js::{self, Body, Bytes, Response};
use cgamesplay_capnweb::{Error, ReadableStream, Ref, Result, Stub, Target, Value, pipe};
use futures::TryStreamExt;
use tokio::io::AsyncWriteExt;

/// A running JS capnweb peer serving the test API (`TestTarget` in
/// `js-peer.mjs`) over HTTP batch and
/// WebSocket at `/api` on `127.0.0.1:port`. The process is killed on drop.
pub struct JsPeer {
    pub port: u16,
    child: Child,
    // Held so the peer does not receive SIGPIPE when writing to stdout.
    stdout: BufReader<ChildStdout>,
}

impl JsPeer {
    /// Starts `js-peer.mjs` and waits until it is listening. Panics if the
    /// peer cannot be started; run `argc setup` first.
    pub fn spawn() -> JsPeer {
        JsPeer::spawn_script(&Path::new(env!("CARGO_MANIFEST_DIR")).join("js-peer.mjs"))
    }

    /// Starts the node script `script`, which must print `LISTENING <port>`
    /// on its first line of output once it is listening.
    pub fn spawn_script(script: &Path) -> JsPeer {
        let mut child = Command::new("node")
            .arg(script)
            .stdout(Stdio::piped())
            .spawn()
            .expect("failed to start node");
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let mut peer = JsPeer {
            port: 0,
            child,
            stdout,
        };
        let mut line = String::new();
        peer.stdout
            .read_line(&mut line)
            .expect("failed to read from JS peer");
        peer.port = line
            .strip_prefix("LISTENING ")
            .and_then(|p| p.trim().parse().ok())
            .unwrap_or_else(|| {
                panic!("unexpected output from JS peer: {line:?} (did you run `argc setup`?)")
            });
        peer
    }
}

impl Drop for JsPeer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A Rust peer serving [`TestApi`] over HTTP batch and WebSocket at `/api`
/// on `127.0.0.1:port`, on the current tokio runtime.
pub struct RustPeer {
    pub port: u16,
}

impl RustPeer {
    pub async fn start() -> RustPeer {
        let app = Router::new().route(
            "/api",
            any(|request: Request| {
                cgamesplay_capnweb_axum::handle(request, Stub::new(TestApi::default()))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        RustPeer { port }
    }
}

/// The interop test API, matching `TestTarget` in `js-peer.mjs`. Each
/// session gets its own instance, so `liveCounters` counts only the counters
/// of the session that asks.
#[derive(Default)]
pub struct TestApi {
    live: Arc<AtomicUsize>,
}

impl Target for TestApi {
    async fn call(&self, method: &str, mut args: Vec<Value>) -> Result<Value> {
        match method {
            "square" => number(&args[0]).map(|n| Value::Number(n * n)),
            "range" => number(&args[0])
                .map(|n| Value::Array((0..n as u32).map(|i| Value::Number(i.into())).collect())),
            "makeCounter" => number(&args[0]).map(|start| {
                self.live.fetch_add(1, Ordering::SeqCst);
                Stub::new(Counter {
                    start,
                    live: self.live.clone(),
                })
                .into()
            }),
            "addTo" => match args.remove(0) {
                Value::Ref(Ref::Stub(counter)) => counter.call("plus", args).await,
                _ => Err(Error::type_error("expected a counter").into()),
            },
            "liveCounters" => Ok(Value::Number(self.live.load(Ordering::SeqCst) as f64)),
            "mirror" => Ok(args.remove(0)),
            "wrap" => match args.remove(0) {
                Value::Ref(Ref::Stub(cap)) => Ok(Stub::new(Forwarder(cap)).into()),
                _ => Err(Error::type_error("expected a capability").into()),
            },
            "callBack" => match args.remove(0) {
                Value::Ref(Ref::Stub(callback)) => callback.call("square", args).await,
                _ => Err(Error::type_error("expected a callback").into()),
            },
            "fail" => match &args[0] {
                Value::String(message) => Err(Error::new("RangeError", message.clone()).into()),
                _ => Err(Error::type_error("expected a message").into()),
            },
            "numbers" => number(&args[0]).map(|n| {
                let numbers = (0..n as u32).map(|i| Ok(Value::Number(i.into())));
                ReadableStream::new(futures::stream::iter(numbers)).into()
            }),
            "sum" => match args.remove(0) {
                Value::Ref(Ref::Readable(stream)) => {
                    let numbers: Vec<Value> = stream.try_collect().await?;
                    let mut total = 0.0;
                    for value in &numbers {
                        total += number(value)?;
                    }
                    Ok(Value::Number(total))
                }
                _ => Err(Error::type_error("expected a ReadableStream").into()),
            },
            "echoBytes" => match args.remove(0) {
                Value::Ref(Ref::Readable(input)) => {
                    let (writable, output) = pipe();
                    tokio::spawn(async move {
                        let mut reader = ByteReader::from(input);
                        let mut writer = ByteWriter::from(writable);
                        // On failure, dropping the unclosed writer aborts the output.
                        tokio::io::copy(&mut reader, &mut writer).await?;
                        writer.shutdown().await
                    });
                    Ok(ReadableStream::from_async_read(ByteReader::from(output)).into())
                }
                _ => Err(Error::type_error("expected a ReadableStream").into()),
            },
            "blobText" => match args.remove(0) {
                Value::Blob(js::Blob { kind, body }) => {
                    let text = stream_text(body).await?;
                    Ok(Value::Array(vec![Value::String(kind), Value::String(text)]))
                }
                _ => Err(Error::type_error("expected a Blob").into()),
            },
            "requestSummary" => match args.remove(0) {
                Value::Request(request) => {
                    let headers = request
                        .headers
                        .into_iter()
                        .map(|(k, v)| Value::Array(vec![Value::String(k), Value::String(v)]))
                        .collect();
                    Ok(Value::Array(vec![
                        Value::String(request.method),
                        Value::String(request.url),
                        Value::Array(headers),
                        Value::String(body_text(request.body).await?),
                    ]))
                }
                _ => Err(Error::type_error("expected a Request").into()),
            },
            "makeResponse" => match args.remove(0) {
                Value::String(text) => {
                    let chunk = Value::Bytes(Bytes {
                        data: text.into_bytes(),
                        kind: None,
                    });
                    Ok(Value::Response(Box::new(Response {
                        status: 201,
                        status_text: "Created".into(),
                        headers: vec![("x-test".into(), "1".into())],
                        body: Some(Body::Stream(ReadableStream::new(futures::stream::iter([
                            Ok(chunk),
                        ])))),
                        init: Default::default(),
                    })))
                }
                _ => Err(Error::type_error("expected a string").into()),
            },
            _ => Err(Error::type_error(format!("no such method: {method}")).into()),
        }
    }
}

/// Forwards every call to a received capability.
struct Forwarder(Stub);

impl Target for Forwarder {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        self.0.call(method, args).await
    }
}

/// Adds to its starting value. Counted in `live` until dropped.
struct Counter {
    start: f64,
    live: Arc<AtomicUsize>,
}

impl Drop for Counter {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Target for Counter {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        match method {
            "plus" => number(&args[0]).map(|n| Value::Number(self.start + n)),
            _ => Err(Error::type_error(format!("no such method: {method}")).into()),
        }
    }
}

/// Reads a body as UTF-8 text.
pub async fn body_text(body: Option<Body>) -> Result<String> {
    match body {
        None => Ok(String::new()),
        Some(Body::Text(text)) => Ok(text),
        Some(Body::Bytes(data)) => utf8(data),
        Some(Body::Stream(stream)) => stream_text(stream).await,
    }
}

/// Reads a stream of byte chunks as UTF-8 text.
pub async fn stream_text(stream: ReadableStream) -> Result<String> {
    let chunks: Vec<Value> = stream.try_collect().await?;
    let mut data = Vec::new();
    for chunk in chunks {
        match chunk {
            Value::Bytes(bytes) => data.extend(bytes.data),
            _ => return Err(Error::type_error("expected byte chunks").into()),
        }
    }
    utf8(data)
}

fn utf8(data: Vec<u8>) -> Result<String> {
    String::from_utf8(data).map_err(|_| Error::type_error("expected UTF-8").into())
}

fn number(value: &Value) -> Result<f64> {
    match value {
        Value::Number(n) => Ok(*n),
        _ => Err(Error::type_error("expected a number").into()),
    }
}
