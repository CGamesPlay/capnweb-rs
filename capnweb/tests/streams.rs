//! Streams over RPC, ported from the "WritableStream over RPC" and
//! "ReadableStream over RPC" tests in capnweb 0.13.1's
//! `__tests__/index.test.ts`.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use cgamesplay_capnweb::js;
use cgamesplay_capnweb::{
    Error, ReadableStream, Ref, Result, Session, Stub, Target, Value, WritableStream, pipe,
};
use common::*;
use futures::StreamExt;

/// Writes to the writable streams it is given, as each test needs.
#[derive(Default)]
struct StreamReceiver {
    /// How many writes `writeMany` has started.
    writes_started: Arc<AtomicUsize>,
}

impl Target for StreamReceiver {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        let mut args = args.into_iter();
        let mut arg = move || args.next().unwrap_or(Value::Undefined);
        match method {
            "receiveStream" | "writeComplex" | "writeThree" => {
                let stream = expect_writable(arg());
                let chunks = match method {
                    "receiveStream" => vec![text("hello"), text("world")],
                    "writeComplex" => complex_chunks(),
                    _ => vec![text("first"), text("second"), text("third")],
                };
                for chunk in chunks {
                    stream.write(chunk).await?;
                }
                stream.close().await?;
                Ok(Value::Undefined)
            }
            "leaveOpen" => {
                let stream = expect_writable(arg());
                // Sent at once, though nothing waits for it.
                drop(stream.write(text("data")));
                Ok(Value::Undefined)
            }
            "abortStream" => {
                let stream = expect_writable(arg());
                stream.write(text("data")).await?;
                stream
                    .abort(Error::new("Error", "User requested abort"))
                    .await;
                Ok(Value::Undefined)
            }
            "receiveData" => {
                let Value::Object(mut data) = arg() else {
                    panic!("expected an object");
                };
                let stream = expect_writable(data.shift_remove("stream").unwrap());
                let Some(Value::String(label)) = data.shift_remove("label") else {
                    panic!("expected a label");
                };
                stream.write(text(&format!("{label}: hello"))).await?;
                stream.close().await?;
                Ok(text("done"))
            }
            "writeConcurrently" => {
                let stream = expect_writable(arg());
                let writes: Vec<_> = (0..5).map(|i| stream.write(num(i as f64))).collect();
                futures::future::try_join_all(writes).await?;
                stream.close().await?;
                Ok(Value::Undefined)
            }
            "forward" => {
                let stream = expect_writable(arg());
                let chunks = futures::stream::iter([text("a"), text("b")]).map(Ok);
                chunks.forward(stream).await?;
                Ok(Value::Undefined)
            }
            "writeMany" => {
                let stream = expect_writable(arg());
                let started = self.writes_started.clone();
                let chunk = "x".repeat(40000);
                for _ in 0..20 {
                    started.fetch_add(1, Ordering::SeqCst);
                    stream.write(text(&chunk)).await?;
                }
                stream.close().await?;
                Ok(Value::Undefined)
            }
            _ => Err(Error::type_error("no such method").into()),
        }
    }
}

fn text(s: &str) -> Value {
    Value::String(s.into())
}

fn expect_writable(value: Value) -> WritableStream {
    match value {
        Value::Ref(Ref::Writable(stream)) => stream,
        other => panic!("expected a writable stream, got {other:?}"),
    }
}

fn complex_chunks() -> Vec<Value> {
    vec![
        Value::Object([("name".into(), text("test")), ("value".into(), num(42.0))].into()),
        Value::Array(vec![num(1.0), num(2.0), num(3.0)]),
        Value::Date(js::Date(1234567890000.0)),
    ]
}

/// Calls `method` with the writable end of a new pipe, returning the
/// result and everything read from the pipe.
async fn call_with_pipe(harness: &Harness, method: &str) -> (Result<Value>, Vec<Result<Value>>) {
    let (writable, readable) = pipe();
    let call = harness.stub.call(method, (writable,));
    futures::join!(call.into_future(), readable.collect::<Vec<_>>())
}

// "can send a WritableStream and receive writes"
#[test]
fn writes_reach_the_stream_that_was_sent() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamReceiver::default()));
        let (result, chunks) = call_with_pipe(&harness, "receiveStream").await;
        assert_eq!(result, Ok(Value::Undefined));
        assert_eq!(chunks, [Ok(text("hello")), Ok(text("world"))]);
    });
}

// "supports complex chunk types"
#[test]
fn chunks_can_be_any_value() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamReceiver::default()));
        let (result, chunks) = call_with_pipe(&harness, "writeComplex").await;
        assert_eq!(result, Ok(Value::Undefined));
        let expected: Vec<_> = complex_chunks().into_iter().map(Ok).collect();
        assert_eq!(chunks, expected);
    });
}

// "propagates write errors back": the reader stops after two chunks, which
// fails the writer.
#[test]
fn a_reader_that_stops_fails_the_writer() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamReceiver::default()));
        let (writable, readable) = pipe();
        let call = harness.stub.call("writeThree", (writable,));
        let (result, chunks) =
            futures::join!(call.into_future(), readable.take(2).collect::<Vec<_>>());
        assert_eq!(chunks, [Ok(text("first")), Ok(text("second"))]);
        assert_eq!(result.unwrap_err().message, "ReadableStream was canceled.");
    });
}

// "aborts stream on disconnect without close"
#[test]
fn dropping_a_stream_without_closing_it_aborts_it() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamReceiver::default()));
        let (result, chunks) = call_with_pipe(&harness, "leaveOpen").await;
        assert_eq!(result, Ok(Value::Undefined));
        let [Ok(data), Err(e)] = &chunks[..] else {
            panic!("unexpected chunks: {chunks:?}");
        };
        assert_eq!(*data, text("data"));
        assert_eq!(
            e.message,
            "WritableStream RPC stub was disposed without calling close()"
        );
    });
}

// "handles abort() from receiver"
#[test]
fn an_abort_reaches_the_reader() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamReceiver::default()));
        let (result, chunks) = call_with_pipe(&harness, "abortStream").await;
        assert_eq!(result, Ok(Value::Undefined));
        let [Ok(data), Err(e)] = &chunks[..] else {
            panic!("unexpected chunks: {chunks:?}");
        };
        assert_eq!(*data, text("data"));
        assert_eq!(e.message, "User requested abort");
    });
}

// "can send WritableStream in nested object"
#[test]
fn a_stream_can_be_sent_inside_an_object() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamReceiver::default()));
        let (writable, readable) = pipe();
        let data = Value::Object(
            [
                ("stream".into(), writable.into()),
                ("label".into(), text("test")),
            ]
            .into(),
        );
        let call = harness.stub.call("receiveData", (data,));
        let (result, chunks) = futures::join!(call.into_future(), readable.collect::<Vec<_>>());
        assert_eq!(result, Ok(text("done")));
        assert_eq!(chunks, [Ok(text("test: hello"))]);
    });
}

// "handles multiple concurrent writes efficiently"
#[test]
fn concurrent_writes_arrive_in_order() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamReceiver::default()));
        let (result, chunks) = call_with_pipe(&harness, "writeConcurrently").await;
        assert_eq!(result, Ok(Value::Undefined));
        let expected: Vec<_> = (0..5).map(|i| Ok(num(i as f64))).collect();
        assert_eq!(chunks, expected);
    });
}

// Not upstream: a writable stream is a `Sink`.
#[test]
fn a_stream_can_be_forwarded_into() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamReceiver::default()));
        let (result, chunks) = call_with_pipe(&harness, "forward").await;
        assert_eq!(result, Ok(Value::Undefined));
        assert_eq!(chunks, [Ok(text("a")), Ok(text("b"))]);
    });
}

// "uses stream messages instead of push+pull+release"
#[test]
fn writes_use_stream_messages() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamReceiver::default()));
        let (result, _) = call_with_pipe(&harness, "receiveStream").await;
        result.unwrap();
        settle().await;
        assert_eq!(
            harness.logged("s>c", "stream"),
            [
                r#"s>c ["stream",["pipeline",-1,["write"],["hello"]]]"#,
                r#"s>c ["stream",["pipeline",-1,["write"],["world"]]]"#,
                r#"s>c ["stream",["pipeline",-1,["close"],[]]]"#,
            ]
        );
        assert_eq!(harness.logged("s>c", "push"), Vec::<String>::new());
        assert_eq!(harness.logged("c>s", "pull").len(), 1);
        // One release for the call's result, one for the stream.
        assert_eq!(
            harness.logged("s>c", "release"),
            [r#"s>c ["release",-1,1]"#]
        );
        assert_eq!(harness.logged("c>s", "release"), [r#"c>s ["release",1,1]"#]);
    });
}

/// A server whose main object is a `StreamReceiver`, connected to nothing,
/// on a clock that stands still. Returns the session and the receiver's
/// count of writes started.
fn stalled_server() -> (Session, Arc<AtomicUsize>) {
    let receiver = StreamReceiver::default();
    let started = receiver.writes_started.clone();
    let (server, _) = Session::with_clock(Some(Stub::new(receiver)), || Duration::ZERO);
    (server, started)
}

fn stream_messages(sent: &[String]) -> usize {
    sent.iter()
        .filter(|m| m.starts_with(r#"["stream""#))
        .count()
}

// "applies backpressure when window fills up": the peer does not
// acknowledge any write until the window is full.
#[test]
fn writes_wait_while_the_window_is_full() {
    run(|_| async move {
        let (mut server, started) = stalled_server();
        server
            .receive(r#"["push",["pipeline",0,["writeMany"],[["writable",-1]]]]"#)
            .unwrap();
        server.receive(r#"["pull",1]"#).unwrap();
        let sent = settle_session(&mut server).await;
        // Each write is about 40 KB, and the window starts at 256 KiB.
        assert_eq!(stream_messages(&sent), 7);
        assert_eq!(started.load(Ordering::SeqCst), 7);

        let mut sent_total = 7;
        let mut acked = 0;
        let mut finished = Vec::new();
        while acked < sent_total {
            acked += 1;
            server
                .receive(&format!(r#"["resolve",{acked},["undefined"]]"#))
                .unwrap();
            let sent = settle_session(&mut server).await;
            sent_total += stream_messages(&sent);
            finished.extend(sent.into_iter().filter(|m| m.starts_with(r#"["resolve""#)));
        }
        // 20 writes and a close.
        assert_eq!(sent_total, 21);
        assert_eq!(finished, [r#"["resolve",1,["undefined"]]"#]);
    });
}

// "unblocks a backpressure-blocked write when an in-flight write errors"
#[test]
fn a_failed_write_fails_a_write_waiting_on_the_window() {
    run(|_| async move {
        let (mut server, started) = stalled_server();
        server
            .receive(r#"["push",["pipeline",0,["writeMany"],[["writable",-1]]]]"#)
            .unwrap();
        server.receive(r#"["pull",1]"#).unwrap();
        settle_session(&mut server).await;
        assert_eq!(started.load(Ordering::SeqCst), 7);
        server
            .receive(r#"["reject",2,["error","Error","Simulated write failure"]]"#)
            .unwrap();
        let sent = settle_session(&mut server).await;
        assert_eq!(
            sent,
            [
                r#"["release",-1,1]"#,
                r#"["reject",1,["error","Error","Simulated write failure"]]"#,
            ]
        );
        assert_eq!(started.load(Ordering::SeqCst), 7);
    });
}

/// Reads, returns, and copies readable streams, as each test needs.
#[derive(Default)]
struct StreamProvider {
    /// Set once the stream `getOpenStream` returned is canceled.
    canceled: Arc<AtomicBool>,
}

impl Target for StreamProvider {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        let mut args = args.into_iter();
        let mut arg = move || args.next().unwrap_or(Value::Undefined);
        match method {
            "readAll" => {
                let stream = expect_readable(arg());
                let chunks: Vec<_> = stream.collect().await;
                let chunks = chunks.into_iter().map(|chunk| match chunk {
                    Ok(value) => value,
                    Err(e) => text(&format!("error: {}", e.message)),
                });
                Ok(Value::Array(chunks.collect()))
            }
            "readFirst" => {
                let Value::Object(mut data) = arg() else {
                    panic!("expected an object");
                };
                let mut stream = expect_readable(data.shift_remove("stream").unwrap());
                let Some(Value::String(label)) = data.shift_remove("label") else {
                    panic!("expected a label");
                };
                let Some(Ok(Value::String(first))) = stream.next().await else {
                    panic!("expected a string chunk");
                };
                Ok(text(&format!("{label}: {first}")))
            }
            "sum" => {
                let mut stream = expect_readable(arg());
                let mut total = 0.0;
                while let Some(chunk) = stream.next().await {
                    total += expect_num(&chunk?);
                }
                Ok(num(total))
            }
            "transform" => {
                let mut input = expect_readable(arg());
                let output = expect_writable(arg());
                while let Some(chunk) = input.next().await {
                    let Value::String(chunk) = chunk? else {
                        panic!("expected a string chunk");
                    };
                    output.write(text(&format!("processed: {chunk}"))).await?;
                }
                output.close().await?;
                Ok(text("done"))
            }
            "squareChunks" => {
                let mut stream = expect_readable(arg());
                let mut squares = Vec::new();
                while let Some(chunk) = stream.next().await {
                    let chunk = expect_stub(chunk?);
                    squares.push(chunk.call("square", (5.0,)).await?);
                }
                Ok(Value::Array(squares))
            }
            "getStream" => Ok(readable_of(vec![text("from"), text("server")]).into()),
            "getChunkTargets" => Ok(readable_of(vec![Stub::new(ChunkTarget).into()]).into()),
            "getOpenStream" => {
                let canceled = Guard(self.canceled.clone());
                let chunks = futures::stream::iter([text("chunk-1"), text("chunk-2")])
                    .chain(futures::stream::pending())
                    .map(move |chunk| {
                        let _ = &canceled;
                        Ok(chunk)
                    });
                Ok(ReadableStream::new(chunks).into())
            }
            "getProvider" => Ok(Stub::new(StreamProvider::default()).into()),
            _ => Err(Error::type_error("no such method").into()),
        }
    }
}

/// Sets its flag when dropped.
struct Guard(Arc<AtomicBool>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct ChunkTarget;

impl Target for ChunkTarget {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        assert_eq!(method, "square");
        let n = expect_num(&args[0]);
        Ok(num(n * n))
    }
}

fn readable_of(chunks: Vec<Value>) -> ReadableStream {
    ReadableStream::new(futures::stream::iter(chunks).map(Ok))
}

fn expect_readable(value: Value) -> ReadableStream {
    match value {
        Value::Ref(Ref::Readable(stream)) => stream,
        other => panic!("expected a readable stream, got {other:?}"),
    }
}

fn texts(chunks: &[&str]) -> Value {
    Value::Array(chunks.iter().map(|c| text(c)).collect())
}

// "can send a ReadableStream and read all chunks"
#[test]
fn a_readable_stream_can_be_sent() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let stream = readable_of(vec![text("hello"), text("world")]);
        let result = harness.stub.call("readAll", (stream,)).await;
        assert_eq!(result, Ok(texts(&["hello", "world"])));
        // The pipe's writable end, after the stream closes.
        assert_eq!(harness.logged("c>s", "pipe"), [r#"c>s ["pipe"]"#]);
        assert_eq!(
            harness.logged("c>s", "push")[0],
            r#"c>s ["push",["pipeline",0,["readAll"],[["readable",1]]]]"#
        );
    });
}

// "can return a ReadableStream from an RPC call"
#[test]
fn a_readable_stream_can_be_returned() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let stream = expect_readable(harness.stub.call("getStream", ()).await.unwrap());
        let chunks: Vec<_> = stream.collect().await;
        assert_eq!(chunks, [Ok(text("from")), Ok(text("server"))]);
    });
}

// "can send ReadableStream in nested object (partial read)"; the full read
// is covered by sending a stream on its own.
#[test]
fn a_stream_inside_an_object_can_be_read_in_part() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let data = Value::Object(
            [
                (
                    "stream".into(),
                    readable_of(vec![text("first"), text("second")]).into(),
                ),
                ("label".into(), text("test")),
            ]
            .into(),
        );
        let result = harness.stub.call("readFirst", (data,)).await;
        assert_eq!(result, Ok(text("test: first")));
    });
}

// "supports complex chunk types"
#[test]
fn readable_chunks_can_be_any_value() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let stream = readable_of(complex_chunks());
        let result = harness.stub.call("readAll", (stream,)).await;
        assert_eq!(result, Ok(Value::Array(complex_chunks())));
    });
}

// "propagates stream errors to the reader"
#[test]
fn a_stream_error_reaches_the_reader() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let stream = ReadableStream::new(futures::stream::iter([
            Ok(text("ok")),
            Err(Box::new(Error::new("Error", "Stream failed"))),
        ]));
        let result = harness.stub.call("readAll", (stream,)).await;
        assert_eq!(result, Ok(texts(&["ok", "error: Stream failed"])));
    });
}

// "handles many chunks"
#[test]
fn many_chunks_arrive() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let stream = readable_of((0..100).map(|i| num(i as f64)).collect());
        let result = harness.stub.call("sum", (stream,)).await;
        assert_eq!(result, Ok(num(4950.0)));
    });
}

// "can send both ReadableStream and WritableStream in same message"
#[test]
fn readable_and_writable_streams_can_be_sent_together() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let input = readable_of(vec![text("input")]);
        let (output, results) = pipe();
        let call = harness.stub.call("transform", (input, output));
        let (result, chunks) = futures::join!(call.into_future(), results.collect::<Vec<_>>());
        assert_eq!(result, Ok(text("done")));
        assert_eq!(chunks, [Ok(text("processed: input"))]);
    });
}

// "cancels a ReadableStream in a result when the whole result is disposed"
#[test]
fn dropping_a_received_stream_cancels_its_source() {
    run(|spawner| async move {
        let provider = StreamProvider::default();
        let canceled = provider.canceled.clone();
        let harness = Harness::new(&spawner, Stub::new(provider));
        let stream = harness.stub.call("getOpenStream", ()).await.unwrap();
        settle().await;
        assert!(!canceled.load(Ordering::SeqCst));
        drop(stream);
        settle().await;
        assert!(canceled.load(Ordering::SeqCst));
    });
}

// "can send an RpcTarget as a stream chunk and call methods on it" and "can
// send multiple RpcTargets as stream chunks"
#[test]
fn stubs_can_be_sent_as_chunks() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let stream = readable_of(vec![
            Stub::new(ChunkTarget).into(),
            Stub::new(ChunkTarget).into(),
        ]);
        let result = harness.stub.call("squareChunks", (stream,)).await;
        assert_eq!(result, Ok(Value::Array(vec![num(25.0), num(25.0)])));
    });
}

// "can return a ReadableStream containing RpcTargets and call methods on
// chunks"
#[test]
fn stubs_can_be_received_as_chunks() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let value = harness.stub.call("getChunkTargets", ()).await.unwrap();
        let mut stream = expect_readable(value);
        let chunk = expect_stub(stream.next().await.unwrap().unwrap());
        assert_eq!(chunk.call("square", (6.0,)).await, Ok(num(36.0)));
        assert!(stream.next().await.is_none());
    });
}

// "can return a ReadableStream through a stub forwarded from another session"
#[test]
fn a_returned_stream_crosses_two_sessions() {
    run(|spawner| async move {
        let far = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let near = Harness::new(&spawner, far.stub.clone());
        let stream = expect_readable(near.stub.call("getStream", ()).await.unwrap());
        let chunks: Vec<_> = stream.collect().await;
        assert_eq!(chunks, [Ok(text("from")), Ok(text("server"))]);
    });
}

// "can send a ReadableStream through a stub forwarded from another session"
#[test]
fn a_sent_stream_crosses_two_sessions() {
    run(|spawner| async move {
        let far = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let near = Harness::new(&spawner, far.stub.clone());
        let stream = readable_of(vec![text("to"), text("afar")]);
        let result = near.stub.call("readAll", (stream,)).await;
        assert_eq!(result, Ok(texts(&["to", "afar"])));
    });
}

// "can send a ReadableStream in a call made through a pending RpcPromise"
#[test]
fn a_stream_can_be_sent_through_a_promise() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(StreamProvider::default()));
        let provider = harness.stub.call("getProvider", ());
        let stream = readable_of(vec![text("queued")]);
        let result = provider.call("readAll", (stream,)).await;
        assert_eq!(result, Ok(texts(&["queued"])));
    });
}

// Not upstream: JS refuses to copy a stream that is already in use.
#[test]
fn only_one_clone_of_a_readable_stream_reads_it() {
    run(|_| async move {
        let mut first = readable_of(vec![text("only")]);
        let mut second = first.clone();
        assert_eq!(first.next().await, Some(Ok(text("only"))));
        let e = second.next().await.unwrap().unwrap_err();
        assert_eq!(e.message, "ReadableStream is already being read.");
        assert_eq!(second.next().await, None);
    });
}
