//! The Rust benchmark peer. `serve <host>` listens on `host` and prints
//! `LISTENING <port>`; `client <url> <workload> <warmup-secs> <measure-secs>`
//! runs a workload against a server and prints one JSON result line. The
//! JS peer in `peer.mjs` implements the same interface.

use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::Request;
use axum::routing::any;
use axum::serve::ListenerExt;
use cgamesplay_capnweb::io::ByteWriter;
use cgamesplay_capnweb::js::Bytes;
use cgamesplay_capnweb::{Error, Ref, Result, Stub, Target, Value, WritableStream, pipe};
use futures::{AsyncWriteExt, StreamExt};

/// How long to wait for the receiver's counts to settle after sending.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(30);
/// Calls kept in flight by the caps-call workload.
const CALLS_IN_FLIGHT: usize = 64;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["serve", host] => runtime.block_on(serve(host)),
        ["client", url, workload, warmup, measure] => {
            let phases = Phases {
                warmup: Duration::from_secs_f64(warmup.parse().expect("warmup seconds")),
                measure: Duration::from_secs_f64(measure.parse().expect("measure seconds")),
            };
            runtime.block_on(client(url, workload, phases))
        }
        _ => Err(
            "usage: bench serve <host> | bench client <url> <workload> <warmup> <measure>".into(),
        ),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

type AnyResult<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn serve(host: &str) -> AnyResult<()> {
    let app = Router::new().route(
        "/api",
        any(|request: Request| cgamesplay_capnweb_axum::handle(request, Stub::new(Api::default()))),
    );
    let listener = tokio::net::TcpListener::bind((host, 0)).await?;
    println!("LISTENING {}", listener.local_addr()?.port());
    let listener = listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });
    axum::serve(listener, app).await?;
    Ok(())
}

/// What a server has received on one connection.
#[derive(Default)]
struct Stats {
    chunks: AtomicU64,
    bytes: AtomicU64,
    gets: AtomicU64,
    live: Arc<AtomicU64>,
}

/// The server's main object. Each connection gets its own.
#[derive(Default)]
struct Api(Arc<Stats>);

impl Target for Api {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        match method {
            "sink" => Ok(sink(self.0.clone()).into()),
            "make" => Ok(Stub::new(Item::new(number(&args[0]), self.0.live.clone())).into()),
            "stats" => Ok(Value::Object(
                [
                    ("chunks", self.0.chunks.load(Ordering::SeqCst)),
                    ("bytes", self.0.bytes.load(Ordering::SeqCst)),
                    ("gets", self.0.gets.load(Ordering::SeqCst)),
                    ("live", self.0.live.load(Ordering::SeqCst)),
                ]
                .into_iter()
                .map(|(key, n)| (key.to_owned(), Value::Number(n as f64)))
                .collect(),
            )),
            _ => Err(Error::type_error(format!("no such method: {method}")).into()),
        }
    }
}

/// Returns a stream that counts what is written to it. A stub chunk has
/// `get` called on it and is then released, without waiting for the call.
fn sink(stats: Arc<Stats>) -> WritableStream {
    let (writable, mut readable) = pipe();
    tokio::spawn(async move {
        while let Some(Ok(chunk)) = readable.next().await {
            stats.chunks.fetch_add(1, Ordering::SeqCst);
            match chunk {
                Value::Bytes(bytes) => {
                    stats
                        .bytes
                        .fetch_add(bytes.data.len() as u64, Ordering::SeqCst);
                }
                Value::Ref(Ref::Stub(item)) => {
                    let get = item.call("get", ());
                    drop(item);
                    let stats = stats.clone();
                    tokio::spawn(async move {
                        if get.await.is_ok() {
                            stats.gets.fetch_add(1, Ordering::SeqCst);
                        }
                    });
                }
                _ => {}
            }
        }
    });
    writable
}

/// A capability holding a number. Counted in `live` until dropped.
struct Item {
    n: f64,
    live: Arc<AtomicU64>,
}

impl Item {
    fn new(n: f64, live: Arc<AtomicU64>) -> Item {
        live.fetch_add(1, Ordering::SeqCst);
        Item { n, live }
    }
}

impl Target for Item {
    async fn call(&self, method: &str, _args: Vec<Value>) -> Result<Value> {
        match method {
            "get" => Ok(Value::Number(self.n)),
            _ => Err(Error::type_error(format!("no such method: {method}")).into()),
        }
    }
}

impl Drop for Item {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}

fn number(value: &Value) -> f64 {
    match value {
        Value::Number(n) => *n,
        other => panic!("expected a number, got {other:?}"),
    }
}

#[derive(Clone, Copy)]
struct Phases {
    warmup: Duration,
    measure: Duration,
}

/// Operations completed during the measured phase.
struct Measured {
    ops: u64,
    seconds: f64,
}

async fn client(url: &str, workload: &str, phases: Phases) -> AnyResult<()> {
    let (api, _connection) = cgamesplay_capnweb_tungstenite::connect(url, None).await?;
    let (measured, rate, unit) = match workload {
        "bulk" => {
            let measured = stream(&api, phases, false, |_| bytes(64 * 1024)).await?;
            let rate = measured.ops as f64 * 64.0 * 1024.0 / 1e6 / measured.seconds;
            (measured, rate, "MB/s")
        }
        "small" => {
            let measured = stream(&api, phases, false, |_| bytes(64)).await?;
            let rate = measured.ops as f64 / measured.seconds;
            (measured, rate, "chunks/s")
        }
        "bytes-small" => {
            let measured = byte_stream(&api, phases, 64).await?;
            let rate = measured.ops as f64 * 64.0 / 1e6 / measured.seconds;
            (measured, rate, "MB/s")
        }
        "caps-stream" => {
            let live = Arc::new(AtomicU64::new(0));
            let item_live = live.clone();
            let measured = stream(&api, phases, true, move |i| {
                Stub::new(Item::new(i as f64, item_live.clone())).into()
            })
            .await?;
            settle("client items released", || async {
                Ok(live.load(Ordering::SeqCst) == 0)
            })
            .await?;
            let rate = measured.ops as f64 / measured.seconds;
            (measured, rate, "caps/s")
        }
        "caps-call" => {
            let measured = calls(&api, phases).await?;
            let rate = measured.ops as f64 / measured.seconds;
            (measured, rate, "caps/s")
        }
        _ => return Err(format!("unknown workload: {workload}").into()),
    };
    println!(
        "{{\"ops\":{},\"seconds\":{},\"rate\":{rate},\"unit\":\"{unit}\"}}",
        measured.ops, measured.seconds
    );
    Ok(())
}

fn bytes(len: usize) -> Value {
    Value::Bytes(Bytes {
        data: vec![0x5a; len],
        kind: None,
    })
}

/// Writes chunks into the server's sink, one after another, for the warmup
/// and measured phases. A write completes once flow control lets the next
/// one start, so chunks in flight at either end of the measured phase
/// roughly cancel out. Then it closes the stream and checks that the server
/// received every chunk, and called `get` on each one if they are stubs.
async fn stream(
    api: &Stub,
    phases: Phases,
    stub_chunks: bool,
    chunk: impl Fn(u64) -> Value,
) -> AnyResult<Measured> {
    let sink = open_sink(api).await?;
    let (written, measured) = phased(phases, async |i| Ok(sink.write(chunk(i)).await?)).await?;
    sink.close().await?;
    settle("server received every chunk", || async {
        let gets = if stub_chunks {
            stat(api, "gets").await?
        } else {
            written
        };
        Ok(stat(api, "chunks").await? == written && gets == written)
    })
    .await?;
    Ok(measured)
}

/// Writes `size`-byte chunks into the server's sink through a
/// [`ByteWriter`], one after another, for the warmup and measured phases.
/// Then it closes the stream and checks that the server received every byte.
async fn byte_stream(api: &Stub, phases: Phases, size: usize) -> AnyResult<Measured> {
    let mut writer = ByteWriter::from(open_sink(api).await?);
    let chunk = vec![0x5a; size];
    let (written, measured) = phased(phases, async |_| Ok(writer.write_all(&chunk).await?)).await?;
    writer.close().await?;
    settle("server received every byte", || async {
        Ok(stat(api, "bytes").await? == written * size as u64)
    })
    .await?;
    Ok(measured)
}

async fn open_sink(api: &Stub) -> AnyResult<WritableStream> {
    match api.call("sink", ()).await? {
        Value::Ref(Ref::Writable(sink)) => Ok(sink),
        _ => Err("sink() did not return a WritableStream".into()),
    }
}

/// Runs `op` back to back for the warmup and measured phases, passing the
/// number of runs so far. Returns the number of runs in all, and the
/// measured phase.
async fn phased(
    phases: Phases,
    mut op: impl AsyncFnMut(u64) -> AnyResult<()>,
) -> AnyResult<(u64, Measured)> {
    let start = Instant::now();
    let mut done = 0;
    while start.elapsed() < phases.warmup {
        op(done).await?;
        done += 1;
    }
    let (measure_start, measure_from) = (Instant::now(), done);
    while measure_start.elapsed() < phases.measure {
        op(done).await?;
        done += 1;
    }
    let measured = Measured {
        ops: done - measure_from,
        seconds: measure_start.elapsed().as_secs_f64(),
    };
    Ok((done, measured))
}

/// Keeps [`CALLS_IN_FLIGHT`] create-call-release cycles running for the
/// warmup and measured phases, then checks that the server released every
/// item.
async fn calls(api: &Stub, phases: Phases) -> AnyResult<Measured> {
    let completed = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let workers: Vec<_> = (0..CALLS_IN_FLIGHT)
        .map(|worker| {
            let (api, completed, stop) = (api.clone(), completed.clone(), stop.clone());
            tokio::spawn(async move {
                let mut i = worker as f64;
                while !stop.load(Ordering::SeqCst) {
                    let item = api.call("make", (i,));
                    let get = item.call("get", ());
                    drop(item);
                    let n = get.await.map_err(|e| e.to_string())?;
                    if n != Value::Number(i) {
                        return Err(format!("get() returned {n:?}, expected {i}"));
                    }
                    completed.fetch_add(1, Ordering::SeqCst);
                    i += CALLS_IN_FLIGHT as f64;
                }
                Ok::<_, String>(())
            })
        })
        .collect();
    tokio::time::sleep(phases.warmup).await;
    let (measure_start, measure_from) = (Instant::now(), completed.load(Ordering::SeqCst));
    tokio::time::sleep(phases.measure).await;
    let measured = Measured {
        ops: completed.load(Ordering::SeqCst) - measure_from,
        seconds: measure_start.elapsed().as_secs_f64(),
    };
    stop.store(true, Ordering::SeqCst);
    for worker in workers {
        worker.await??;
    }
    settle("server released every item", || async {
        Ok(stat(api, "live").await? == 0)
    })
    .await?;
    Ok(measured)
}

/// The server's count of `key`, one of the fields of its `stats()`.
async fn stat(api: &Stub, key: &str) -> AnyResult<u64> {
    match api.call("stats", ()).await? {
        Value::Object(fields) => Ok(number(&fields[key]) as u64),
        _ => Err("stats() did not return an object".into()),
    }
}

/// Polls `done` until it returns true, failing after [`SETTLE_TIMEOUT`].
async fn settle<F, Fut>(what: &str, done: F) -> AnyResult<()>
where
    F: Fn() -> Fut,
    Fut: Future<Output = AnyResult<bool>>,
{
    let start = Instant::now();
    while !done().await? {
        if start.elapsed() > SETTLE_TIMEOUT {
            return Err(format!("timed out waiting until {what}").into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}
