//! Blobs, headers, requests and responses passed over a session.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use cgamesplay_capnweb::js::{self, Body, Bytes, Request, Response};
use cgamesplay_capnweb::{Error, ReadableStream, Result, Stub, Target, Value};
use common::*;
use futures::StreamExt;

/// Reads the blobs and bodies it is given, or rejects them unread.
struct FetchTarget;

impl Target for FetchTarget {
    async fn call(&self, method: &str, mut args: Vec<Value>) -> Result<Value> {
        let arg = args.pop().unwrap_or(Value::Undefined);
        match method {
            "echo" => Ok(arg),
            "readBlob" => {
                let Value::Blob(js::Blob { kind, body }) = arg else {
                    panic!("expected a blob, got {arg:?}");
                };
                Ok(Value::Array(vec![
                    Value::String(kind),
                    read_all(body).await,
                ]))
            }
            "readRequest" => {
                let Value::Request(request) = arg else {
                    panic!("expected a request, got {arg:?}");
                };
                let Some(Body::Stream(body)) = request.body else {
                    panic!("expected a stream body");
                };
                Ok(read_all(body).await)
            }
            "reject" => Err(Error::type_error("not wanted").into()),
            _ => Err(Error::type_error("no such method").into()),
        }
    }
}

async fn read_all(body: ReadableStream) -> Value {
    let chunks: Vec<_> = body.collect().await;
    Value::Array(chunks.into_iter().map(|chunk| chunk.unwrap()).collect())
}

fn chunk(data: &[u8]) -> Value {
    Value::Bytes(Bytes {
        data: data.to_vec(),
        kind: None,
    })
}

fn chunks_of(data: &[&[u8]]) -> ReadableStream {
    let chunks: Vec<_> = data.iter().map(|d| Ok(chunk(d))).collect();
    ReadableStream::new(futures::stream::iter(chunks))
}

/// A stream that yields one chunk, then stays open; `canceled` is set when
/// it is dropped.
fn open_stream(canceled: &Arc<AtomicBool>) -> ReadableStream {
    let guard = Guard(canceled.clone());
    ReadableStream::new(
        futures::stream::iter([chunk(b"a")])
            .chain(futures::stream::pending())
            .map(move |chunk| {
                let _ = &guard;
                Ok(chunk)
            }),
    )
}

struct Guard(Arc<AtomicBool>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[test]
fn a_blob_body_is_streamed() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(FetchTarget));
        let blob = Value::Blob(js::Blob {
            kind: "text/plain".into(),
            body: chunks_of(&[b"he", b"llo"]),
        });
        let result = harness.stub.call("readBlob", (blob,)).await;
        assert_eq!(
            result,
            Ok(Value::Array(vec![
                Value::String("text/plain".into()),
                Value::Array(vec![chunk(b"he"), chunk(b"llo")]),
            ]))
        );
        assert_eq!(
            harness.logged("c>s", "push")[0],
            r#"c>s ["push",["pipeline",0,["readBlob"],[["blob","text/plain",["readable",1]]]]]"#
        );
    });
}

#[test]
fn a_request_stream_body_is_streamed() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(FetchTarget));
        let request = Request {
            url: "https://example.com/".into(),
            method: "POST".into(),
            headers: vec![("content-type".into(), "text/plain".into())],
            body: Some(Body::Stream(chunks_of(&[b"body"]))),
            init: Default::default(),
        };
        let result = harness
            .stub
            .call("readRequest", (Value::Request(Box::new(request)),))
            .await;
        assert_eq!(result, Ok(Value::Array(vec![chunk(b"body")])));
    });
}

#[test]
fn a_response_comes_back_unchanged() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(FetchTarget));
        let mut init = serde_json::Map::new();
        init.insert("cf".into(), serde_json::json!({"list": [1, 2]}));
        let response = Value::Response(Box::new(Response {
            status: 201,
            status_text: "Created".into(),
            headers: vec![("a".into(), "1".into()), ("a".into(), "2".into())],
            body: Some(Body::Bytes(vec![1, 2, 3])),
            init,
        }));
        let result = harness.stub.call("echo", (response.clone(),)).await;
        assert_eq!(result, Ok(response));
    });
}

#[test]
fn rejecting_a_call_cancels_the_streams_in_its_arguments() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(FetchTarget));
        let blob_canceled = Arc::new(AtomicBool::new(false));
        let body_canceled = Arc::new(AtomicBool::new(false));
        let blob = Value::Blob(js::Blob {
            kind: String::new(),
            body: open_stream(&blob_canceled),
        });
        let response = Value::Response(Box::new(Response {
            status: 200,
            status_text: String::new(),
            headers: Vec::new(),
            body: Some(Body::Stream(open_stream(&body_canceled))),
            init: Default::default(),
        }));
        let result = harness.stub.call("reject", (blob, response)).await;
        assert_eq!(result.unwrap_err().message, "not wanted");
        settle().await;
        assert!(blob_canceled.load(Ordering::SeqCst));
        assert!(body_canceled.load(Ordering::SeqCst));
    });
}
