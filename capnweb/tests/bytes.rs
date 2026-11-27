//! Byte-stream adapters over RPC streams.

mod common;

use std::io::ErrorKind;

use cgamesplay_capnweb::io::{ByteReader, ByteWriter};
use cgamesplay_capnweb::js::Bytes;
use cgamesplay_capnweb::{Error, ReadableStream, Ref, Result, Stub, Target, Value, pipe};
use common::*;
use futures::{AsyncReadExt, AsyncWriteExt, StreamExt};

/// Writes bytes through a `ByteWriter` into the writable streams it is given.
struct ByteSender;

impl Target for ByteSender {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        if method == "brokenSink" {
            // A stream whose reader is gone, so every write fails.
            let (writable, _) = pipe();
            return Ok(writable.into());
        }
        assert_eq!(method, "writeBytes");
        let mut args = args.into_iter();
        let Some(Value::Ref(Ref::Writable(stream))) = args.next() else {
            panic!("expected a writable stream");
        };
        let Some(Value::Array(sizes)) = args.next() else {
            panic!("expected an array of sizes");
        };
        let mut writer = ByteWriter::from(stream);
        let mut n = 0u8;
        for size in sizes {
            let size = expect_num(&size) as usize;
            let chunk: Vec<u8> = (0..size)
                .map(|_| {
                    n = n.wrapping_add(1);
                    n
                })
                .collect();
            writer.write_all(&chunk).await.unwrap();
        }
        writer.close().await.unwrap();
        Ok(Value::Undefined)
    }
}

/// Has a `ByteSender` write chunks of `sizes` into a pipe, checks that the
/// bytes arrive intact, and returns the size of each `stream` message's
/// chunk and the number of write messages.
fn send_bytes(sizes: &[usize]) -> Vec<usize> {
    let sizes = sizes.to_vec();
    let mut lengths = Vec::new();
    let lengths_out = &mut lengths;
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ByteSender));
        let (writable, readable) = pipe();
        let sizes_value = Value::Array(sizes.iter().map(|&s| num(s as f64)).collect());
        let call = harness.stub.call("writeBytes", (writable, sizes_value));
        let (result, chunks) = futures::join!(call.into_future(), readable.collect::<Vec<_>>());
        result.unwrap();
        let mut received = Vec::new();
        for chunk in chunks {
            let Value::Bytes(bytes) = chunk.unwrap() else {
                panic!("expected bytes");
            };
            lengths_out.push(bytes.data.len());
            received.extend(bytes.data);
        }
        let total: usize = sizes.iter().sum();
        let expected: Vec<u8> = (1..=total).map(|i| i as u8).collect();
        assert!(
            received == expected,
            "bytes arrived out of order or altered"
        );
        assert_eq!(
            harness.logged("s>c", "stream").len(),
            lengths_out.len() + 1,
            "one write message per chunk, plus the close"
        );
    });
    lengths
}

#[test]
fn small_writes_are_coalesced_into_full_messages() {
    assert_eq!(send_bytes(&[64; 2000]), [65536, 128000 - 65536]);
}

#[test]
fn large_writes_are_split() {
    assert_eq!(
        send_bytes(&[200_000]),
        [65536, 65536, 65536, 200_000 - 3 * 65536]
    );
}

#[test]
fn every_operation_after_a_failed_write_fails() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(ByteSender));
        let Value::Ref(Ref::Writable(sink)) = harness.stub.call("brokenSink", ()).await.unwrap()
        else {
            panic!("expected a writable stream");
        };
        let mut writer = ByteWriter::from(sink);
        writer.write_all(b"lost").await.unwrap();
        assert!(writer.flush().await.is_err());
        assert!(writer.write(b"more").await.is_err());
        assert!(writer.write(b"more").await.is_err());
        assert!(writer.flush().await.is_err());
    });
}

#[test]
fn a_closed_writer_stays_closed() {
    run(|_| async {
        let (writable, readable) = pipe();
        let mut writer = ByteWriter::from(writable);
        let mut reader = ByteReader::from(readable);
        let mut received = Vec::new();
        let read = reader.read_to_end(&mut received);
        let write = async {
            writer.write_all(b"done").await.unwrap();
            writer.close().await.unwrap();
        };
        let ((), read) = futures::join!(write, read);
        read.unwrap();
        writer.close().await.unwrap();
        assert!(writer.write(b"more").await.is_err());
    });
}

fn bytes(data: &[u8]) -> Value {
    Value::Bytes(Bytes {
        data: data.to_vec(),
        kind: None,
    })
}

#[test]
fn a_reader_keeps_the_rest_of_a_partly_read_chunk() {
    run(|_| async {
        let chunks = vec![Ok(bytes(b"abc")), Ok(bytes(b"defg")), Ok(Value::Undefined)];
        let mut reader = ByteReader::from(ReadableStream::new(futures::stream::iter(chunks)));
        let mut reads = Vec::new();
        let mut buf = [0u8; 2];
        let error = loop {
            match reader.read(&mut buf).await {
                Ok(n) => reads.push(buf[..n].to_vec()),
                Err(e) => break e,
            }
        };
        assert_eq!(reads, [&b"ab"[..], b"c", b"de", b"fg"]);
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    });
}

#[test]
fn a_stream_error_becomes_an_io_error() {
    run(|_| async {
        let chunks = vec![Err(Box::new(Error::new("RangeError", "boom")))];
        let mut reader = ByteReader::from(ReadableStream::new(futures::stream::iter(chunks)));
        let error = reader.read_to_end(&mut Vec::new()).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Other);
        let inner = error.into_inner().unwrap().downcast::<Error>().unwrap();
        assert_eq!(inner.message, "boom");
    });
}

#[test]
fn a_reader_is_read_in_full_chunks() {
    run(|_| async {
        let data: Vec<u8> = (0..150_000).map(|i| i as u8).collect();
        let stream = ReadableStream::from_async_read(futures::io::Cursor::new(data.clone()));
        let chunks: Vec<Vec<u8>> = stream
            .map(|chunk| match chunk.unwrap() {
                Value::Bytes(b) => b.data,
                other => panic!("expected bytes, got {other:?}"),
            })
            .collect()
            .await;
        let lengths: Vec<usize> = chunks.iter().map(Vec::len).collect();
        assert_eq!(lengths, [65536, 65536, 150_000 - 2 * 65536]);
        assert!(chunks.concat() == data);
    });
}

#[cfg(feature = "tokio")]
#[test]
fn the_adapters_work_with_tokio_io() {
    run(|_| async {
        let chunks = vec![Ok(bytes(b"tokio ")), Ok(bytes(b"bytes"))];
        let mut reader = ByteReader::from(ReadableStream::new(futures::stream::iter(chunks)));
        let (writable, readable) = pipe();
        let mut writer = ByteWriter::from(writable);
        let copy = async {
            tokio::io::copy(&mut reader, &mut writer).await.unwrap();
            tokio::io::AsyncWriteExt::shutdown(&mut writer)
                .await
                .unwrap();
        };
        let mut received = Vec::new();
        let mut output = ByteReader::from(readable);
        let read = output.read_to_end(&mut received);
        let ((), read) = futures::join!(copy, read);
        read.unwrap();
        assert_eq!(received, b"tokio bytes");
    });
}

#[cfg(feature = "tokio")]
#[test]
fn a_tokio_reader_becomes_a_stream() {
    run(|_| async {
        let stream = ReadableStream::from_tokio_read(std::io::Cursor::new(b"tokio bytes".to_vec()));
        let mut received = Vec::new();
        ByteReader::from(stream)
            .read_to_end(&mut received)
            .await
            .unwrap();
        assert_eq!(received, b"tokio bytes");
    });
}
