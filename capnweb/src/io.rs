//! Convenience adapters for streams of bytes.
//!
//! A JS byte stream is a stream of `Uint8Array` chunks. These adapters let
//! Rust code treat one as an ordinary byte stream, and choose the chunk
//! sizes automatically:
//!
//! - [`ByteWriter`] is an [`AsyncWrite`] over a [`WritableStream`]. It
//!   coalesces small writes into chunks of up to 64 KiB.
//! - [`ByteReader`] is an [`AsyncRead`] over a [`ReadableStream`].
//! - [`ReadableStream::from_async_read`] streams an [`AsyncRead`] in chunks
//!   of up to 64 KiB.
//!
//! In TypeScript, the same streams are handled chunk by chunk:
//!
//! ```ts
//! const writer = writable.getWriter();
//! await writer.write(new TextEncoder().encode("hello"));
//! await writer.close();
//!
//! for await (const chunk of readable) {
//!   // chunk is a Uint8Array
//! }
//! ```

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};

use futures::future::BoxFuture;
use futures::io::{AsyncRead, AsyncWrite};
use futures::{FutureExt, Stream, StreamExt};

use crate::js::Bytes;
use crate::stream::{ReadableStream, WritableStream};
use crate::value::{Error, Value};

/// The most bytes in one chunk, written or read.
const CHUNK_SIZE: usize = 64 * 1024;

/// An [`AsyncWrite`] that writes byte chunks to a [`WritableStream`].
///
/// Small writes are coalesced: a write that arrives before the previous
/// chunk is sent is appended to that chunk, up to 64 KiB. Buffered bytes are
/// sent without calling `flush`. Writes to a local stream, such as one end
/// of a [`pipe`](crate::pipe), are not coalesced. Closing the writer closes
/// the stream, and dropping it unclosed aborts the stream. With the `tokio`
/// feature, it is also a `tokio::io::AsyncWrite`.
pub struct ByteWriter {
    stream: WritableStream,
    /// The bytes of the last write, until the write is sent.
    open: Arc<Mutex<Option<Vec<u8>>>>,
    /// The last write, until it is sent and the stream may send more.
    sending: Option<BoxFuture<'static, crate::Result<()>>>,
    closing: Option<BoxFuture<'static, crate::Result<()>>>,
    /// How the close went, once it is done.
    closed: Option<crate::Result<()>>,
}

impl From<WritableStream> for ByteWriter {
    fn from(stream: WritableStream) -> ByteWriter {
        ByteWriter {
            stream,
            open: Arc::default(),
            sending: None,
            closing: None,
            closed: None,
        }
    }
}

impl ByteWriter {
    /// Waits for the last write to be sent. Fails once the stream has.
    fn poll_sending(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some(e) = self.stream.writer.error() {
            return Poll::Ready(Err(io_error(e)));
        }
        if let Some(sending) = &mut self.sending {
            let result = ready!(sending.poll_unpin(cx));
            self.sending = None;
            result.map_err(io_error)?;
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for ByteWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Some(e) = this.stream.writer.error() {
            return Poll::Ready(Err(io_error(e)));
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if let Some(open) = this.open.lock().unwrap().as_mut()
            && open.len() < CHUNK_SIZE
        {
            let n = buf.len().min(CHUNK_SIZE - open.len());
            open.extend_from_slice(&buf[..n]);
            return Poll::Ready(Ok(n));
        }
        ready!(this.poll_sending(cx))?;
        let n = buf.len().min(CHUNK_SIZE);
        let open = Arc::new(Mutex::new(Some(buf[..n].to_vec())));
        this.open = open.clone();
        let chunk = move || {
            let data = open.lock().unwrap().take().unwrap_or_default();
            vec![Value::Bytes(Bytes { data, kind: None })]
        };
        this.sending = Some(this.stream.write_with(Box::new(chunk)).boxed());
        // Polling once lets a write that fails at once report its error.
        if let Poll::Ready(Err(e)) = this.poll_sending(cx) {
            return Poll::Ready(Err(e));
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_sending(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.closed.is_none() {
            if this.closing.is_none() {
                ready!(this.poll_sending(cx))?;
                this.closing = Some(this.stream.close().boxed());
            }
            let closing = this.closing.as_mut().expect("closing was just set");
            this.closed = Some(ready!(closing.poll_unpin(cx)));
            this.closing = None;
        }
        let closed = this.closed.clone().expect("closed was just set");
        Poll::Ready(closed.map_err(io_error))
    }
}

/// An [`AsyncRead`] that reads the byte chunks of a [`ReadableStream`].
///
/// A chunk that is not bytes fails the read with
/// [`io::ErrorKind::InvalidData`]. With the `tokio` feature, it is also a
/// `tokio::io::AsyncRead`.
pub struct ByteReader {
    stream: ReadableStream,
    /// The unread part of the current chunk.
    chunk: Vec<u8>,
    read: usize,
}

impl From<ReadableStream> for ByteReader {
    fn from(stream: ReadableStream) -> ByteReader {
        ByteReader {
            stream,
            chunk: Vec::new(),
            read: 0,
        }
    }
}

impl AsyncRead for ByteReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        while this.read == this.chunk.len() {
            match ready!(this.stream.poll_next_unpin(cx)) {
                None => return Poll::Ready(Ok(0)),
                Some(Ok(Value::Bytes(bytes))) => {
                    this.chunk = bytes.data;
                    this.read = 0;
                }
                Some(Ok(other)) => {
                    let message = format!("expected a byte chunk, got {other:?}");
                    return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidData, message)));
                }
                Some(Err(e)) => return Poll::Ready(Err(io_error(e))),
            }
        }
        let rest = &this.chunk[this.read..];
        let n = rest.len().min(buf.len());
        buf[..n].copy_from_slice(&rest[..n]);
        this.read += n;
        Poll::Ready(Ok(n))
    }
}

impl ReadableStream {
    /// Streams the bytes of `reader` in chunks of up to 64 KiB. Each chunk
    /// holds what the reader has ready. A read error ends the stream with an
    /// error.
    pub fn from_async_read(reader: impl AsyncRead + Send + 'static) -> ReadableStream {
        ReadableStream::new(ReadChunks {
            reader: Box::pin(reader),
            buf: vec![0; CHUNK_SIZE],
            filled: 0,
            done: false,
            error: None,
        })
    }
}

struct ReadChunks {
    reader: Pin<Box<dyn AsyncRead + Send>>,
    buf: Vec<u8>,
    filled: usize,
    /// Whether the reader has ended.
    done: bool,
    /// The error the reader ended with, until the stream yields it.
    error: Option<io::Error>,
}

impl Stream for ReadChunks {
    type Item = crate::Result<Value>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        while !this.done && this.filled < CHUNK_SIZE {
            match this
                .reader
                .as_mut()
                .poll_read(cx, &mut this.buf[this.filled..])
            {
                Poll::Ready(Ok(0)) => this.done = true,
                Poll::Ready(Ok(n)) => this.filled += n,
                Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Interrupted => {}
                Poll::Ready(Err(e)) => {
                    this.done = true;
                    this.error = Some(e);
                }
                Poll::Pending if this.filled == 0 => return Poll::Pending,
                Poll::Pending => break,
            }
        }
        if this.filled == 0 {
            return Poll::Ready(this.error.take().map(|e| Err(e.into())));
        }
        let data = this.buf[..std::mem::take(&mut this.filled)].to_vec();
        Poll::Ready(Some(Ok(Value::Bytes(Bytes { data, kind: None }))))
    }
}

/// Wraps an RPC error, unboxed so that callers can downcast it to [`Error`].
#[allow(clippy::boxed_local, reason = "RPC results carry boxed errors")]
fn io_error(error: Box<Error>) -> io::Error {
    io::Error::other(*error)
}

#[cfg(feature = "tokio")]
impl tokio::io::AsyncWrite for ByteWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        AsyncWrite::poll_write(self, cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        AsyncWrite::poll_flush(self, cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        AsyncWrite::poll_close(self, cx)
    }
}

#[cfg(feature = "tokio")]
impl ReadableStream {
    /// [`from_async_read`](ReadableStream::from_async_read) for a
    /// `tokio::io::AsyncRead`.
    pub fn from_tokio_read(reader: impl tokio::io::AsyncRead + Send + 'static) -> ReadableStream {
        ReadableStream::from_async_read(TokioRead(Box::pin(reader)))
    }
}

#[cfg(feature = "tokio")]
struct TokioRead(Pin<Box<dyn tokio::io::AsyncRead + Send>>);

#[cfg(feature = "tokio")]
impl AsyncRead for TokioRead {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut buf = tokio::io::ReadBuf::new(buf);
        ready!(self.0.as_mut().poll_read(cx, &mut buf))?;
        Poll::Ready(Ok(buf.filled().len()))
    }
}

#[cfg(feature = "tokio")]
impl tokio::io::AsyncRead for ByteReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let n = ready!(AsyncRead::poll_read(self, cx, buf.initialize_unfilled()))?;
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}
