//! Streams over RPC: writable streams, readable streams, and pipes joining
//! the two.

use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures::channel::oneshot;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, Sink, Stream, StreamExt};

use crate::Result;
use crate::flow::{FlowController, SendToken};
use crate::hook::Hook;
use crate::stub::{Args, Target};
use crate::value::{Error, Value};
use crate::wire::PathKey;

/// A source of the current time, for flow control.
///
/// Only differences between times matter.
pub trait Clock: Send + Sync + 'static {
    fn now(&self) -> Duration;
}

impl<F: Fn() -> Duration + Send + Sync + 'static> Clock for F {
    fn now(&self) -> Duration {
        self()
    }
}

/// The destination of a stream of values.
///
/// Cloning a writable stream shares it. Once every clone is dropped, a
/// stream that was not closed is aborted.
///
/// Writes to a remote stream do not wait for one another: each completes
/// once it is sent, unless too much data is waiting for the peer, in which
/// case it waits for the peer to catch up. An operation on a local stream,
/// like any local call, starts when its future is first polled. If a write
/// fails, every later operation fails with its error.
pub struct WritableStream {
    pub(crate) hook: Hook,
    pub(crate) writer: Arc<Writer>,
    /// The operation started by [`Sink::start_send`] or [`Sink::poll_close`].
    /// Behind a mutex only so that the stream is `Sync`; it is reached
    /// through `&mut self`.
    sink_op: Mutex<Option<BoxFuture<'static, Result<()>>>>,
    /// Whether `sink_op` is closing the stream.
    closing: bool,
}

/// The state of a writable stream shared by its clones and by the session
/// that sends its writes.
#[derive(Default)]
pub(crate) struct Writer {
    state: Mutex<WriterState>,
}

#[derive(Default)]
struct WriterState {
    flow: FlowController,
    blocked: bool,
    error: Option<Box<Error>>,
    wakers: Vec<Waker>,
}

/// A write sent to the peer, awaiting its acknowledgement.
pub(crate) struct InFlight {
    writer: Arc<Writer>,
    token: SendToken,
}

impl Writer {
    /// Records a write of `size` bytes sent at `now` milliseconds.
    pub(crate) fn sent(self: &Arc<Self>, size: usize, now: f64) -> InFlight {
        let mut state = self.state.lock().unwrap();
        let (token, block) = state.flow.on_send(size, now);
        state.blocked |= block;
        InFlight {
            writer: self.clone(),
            token,
        }
    }

    /// Fails the stream, unless it already failed.
    pub(crate) fn fail(&self, error: Box<Error>) {
        let mut state = self.state.lock().unwrap();
        state.error.get_or_insert(error);
        state.wakers.drain(..).for_each(Waker::wake);
    }

    pub(crate) fn error(&self) -> Option<Box<Error>> {
        self.state.lock().unwrap().error.clone()
    }

    /// Waits until the stream fails or, if `unblocked`, may send more.
    fn wait(self: Arc<Self>, unblocked: bool) -> impl Future<Output = Result<()>> {
        futures::future::poll_fn(move |cx| {
            let mut state = self.state.lock().unwrap();
            if let Some(e) = &state.error {
                return Poll::Ready(Err(e.clone()));
            }
            if unblocked && !state.blocked {
                return Poll::Ready(Ok(()));
            }
            if !state.wakers.iter().any(|w| w.will_wake(cx.waker())) {
                state.wakers.push(cx.waker().clone());
            }
            Poll::Pending
        })
    }
}

impl InFlight {
    /// Records the peer's answer at `now` milliseconds.
    pub(crate) fn finish(self, result: std::result::Result<(), Box<Error>>, now: f64) {
        let mut state = self.writer.state.lock().unwrap();
        match result {
            Ok(()) => {
                if state.flow.on_ack(self.token, now) {
                    state.blocked = false;
                    state.wakers.drain(..).for_each(Waker::wake);
                }
            }
            Err(e) => {
                state.flow.on_error(self.token);
                drop(state);
                self.writer.fail(e);
            }
        }
    }
}

/// A write, close, or abort for a session to send to the peer.
pub(crate) struct StreamCall {
    pub(crate) method: &'static str,
    /// Produces the arguments when the session sends the call.
    pub(crate) args: StreamArgs,
    pub(crate) writer: Arc<Writer>,
    /// Signaled once the call is sent.
    pub(crate) sent: oneshot::Sender<()>,
    pub(crate) result: oneshot::Sender<Result<Arc<Value>>>,
}

/// The arguments of a stream call, produced when it is sent.
pub(crate) type StreamArgs = Box<dyn FnOnce() -> Vec<Value> + Send>;

/// A stream call in progress: when it is sent, and its result.
pub(crate) type Sending = (
    BoxFuture<'static, Result<()>>,
    BoxFuture<'static, Result<Value>>,
);

impl WritableStream {
    pub(crate) fn from_hook(hook: Hook) -> WritableStream {
        WritableStream {
            hook,
            writer: Arc::default(),
            sink_op: Mutex::new(None),
            closing: false,
        }
    }

    /// Writes `chunk` as one message. Writes are not coalesced, because
    /// readers see each chunk; to stream bytes, use a
    /// [`ByteWriter`](crate::io::ByteWriter).
    pub fn write(&self, chunk: Value) -> impl Future<Output = Result<()>> + Send + 'static {
        self.write_with(Box::new(move || vec![chunk]))
    }

    /// Writes the chunk `args` produces when the write is sent.
    pub(crate) fn write_with(
        &self,
        args: StreamArgs,
    ) -> impl Future<Output = Result<()>> + Send + 'static {
        let call = self.start("write", args);
        let writer = self.writer.clone();
        async move {
            let (sent, _) = call?;
            sent.await?;
            writer.wait(true).await
        }
    }

    /// Closes the stream once every earlier write is done. Fails if any
    /// write failed.
    pub fn close(&self) -> impl Future<Output = Result<()>> + Send + 'static {
        let call = self.start("close", Box::new(Vec::new));
        let writer = self.writer.clone();
        async move {
            let (_, result) = call?;
            match result.await {
                Ok(_) => Ok(()),
                // The failed write explains the failed close.
                Err(e) => Err(writer.error().unwrap_or(e)),
            }
        }
    }

    /// Aborts the stream with `reason`, which later operations fail with.
    /// Completes once the destination has been told.
    pub fn abort(&self, reason: Error) -> impl Future<Output = ()> + Send + 'static {
        let reason = Box::new(reason);
        let error = Value::Error(reason.clone());
        let call = self.start("abort", Box::new(move || vec![error]));
        self.writer.fail(reason);
        async move {
            if let Ok((_, result)) = call {
                let _ = result.await;
            }
        }
    }

    /// Completes once the stream fails.
    pub(crate) fn failed(&self) -> impl Future<Output = ()> + Send + 'static {
        self.writer.clone().wait(false).map(drop)
    }

    /// Starts a call on the stream, unless the stream has failed.
    fn start(&self, method: &'static str, args: StreamArgs) -> Result<Sending> {
        if let Some(e) = self.writer.error() {
            return Err(e);
        }
        let writer = self.writer.clone();
        Ok(match &self.hook {
            Hook::Import(token) => token.stream(method, args, writer),
            hook => {
                let result = hook
                    .call(vec![PathKey::Name(method.into())], Args::Values(args()))
                    .take()
                    .shared();
                let sent = result
                    .clone()
                    .map(move |result| result.map(drop).inspect_err(|e| writer.fail(e.clone())));
                (sent.boxed(), result.boxed())
            }
        })
    }
}

impl Clone for WritableStream {
    fn clone(&self) -> WritableStream {
        WritableStream {
            hook: self.hook.clone(),
            writer: self.writer.clone(),
            sink_op: Mutex::new(None),
            closing: false,
        }
    }
}

impl fmt::Debug for WritableStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WritableStream({:#x})", self.hook.identity())
    }
}

impl PartialEq for WritableStream {
    fn eq(&self, other: &WritableStream) -> bool {
        Arc::ptr_eq(&self.writer, &other.writer)
    }
}

impl WritableStream {
    fn poll_sink_op(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let sink_op = self.sink_op.get_mut().unwrap();
        let Some(op) = sink_op else {
            return Poll::Ready(Ok(()));
        };
        let result = std::task::ready!(op.poll_unpin(cx));
        *sink_op = None;
        Poll::Ready(result)
    }
}

impl Sink<Value> for WritableStream {
    type Error = Box<Error>;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        self.get_mut().poll_sink_op(cx)
    }

    fn start_send(self: Pin<&mut Self>, item: Value) -> Result<()> {
        let this = self.get_mut();
        *this.sink_op.get_mut().unwrap() = Some(this.write(item).boxed());
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        self.get_mut().poll_sink_op(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let this = self.get_mut();
        if !this.closing {
            let flushed = std::task::ready!(this.poll_sink_op(cx));
            this.closing = true;
            flushed?;
            *this.sink_op.get_mut().unwrap() = Some(this.close().boxed());
        }
        this.poll_sink_op(cx)
    }
}

/// A source of values.
///
/// Clones share the stream: the first clone to read it, or to be sent to a
/// peer, takes it, and other clones then yield an error. Dropping a stream
/// that is still being read cancels it.
pub struct ReadableStream {
    shared: Arc<Mutex<Option<BoxStream<'static, Result<Value>>>>>,
    /// The stream, once this clone has taken it. Behind a mutex only so that
    /// the stream is `Sync`; it is reached through `&mut self`.
    taken: Mutex<Option<BoxStream<'static, Result<Value>>>>,
}

impl ReadableStream {
    /// Wraps a stream of values. An `Err` item ends the stream with an error.
    pub fn new(stream: impl Stream<Item = Result<Value>> + Send + 'static) -> ReadableStream {
        ReadableStream {
            shared: Arc::new(Mutex::new(Some(stream.boxed()))),
            taken: Mutex::new(None),
        }
    }
}

impl Clone for ReadableStream {
    fn clone(&self) -> ReadableStream {
        ReadableStream {
            shared: self.shared.clone(),
            taken: Mutex::new(None),
        }
    }
}

impl Stream for ReadableStream {
    type Item = Result<Value>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Value>>> {
        let this = self.get_mut();
        let taken = this.taken.get_mut().unwrap();
        let stream = taken.get_or_insert_with(|| {
            this.shared.lock().unwrap().take().unwrap_or_else(|| {
                let error = Error::type_error("ReadableStream is already being read.");
                futures::stream::once(async { Err(Box::new(error)) }).boxed()
            })
        });
        stream.poll_next_unpin(cx)
    }
}

impl fmt::Debug for ReadableStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ReadableStream({:p})", Arc::as_ptr(&self.shared))
    }
}

impl PartialEq for ReadableStream {
    fn eq(&self, other: &ReadableStream) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }
}

/// Creates a connected pair of streams.
///
/// Values written to the writable end are read from the readable end, and
/// each write completes once its value is read.
///
/// Aborting the writable end, or dropping it without closing it, ends the
/// readable end with an error. Dropping the readable end makes later writes
/// fail.
pub fn pipe() -> (WritableStream, ReadableStream) {
    let shared = Arc::new(Mutex::new(PipeState::default()));
    let writer = PipeWriter(shared.clone());
    let reader = PipeReader(shared);
    (
        WritableStream::from_hook(Hook::Target(Arc::new(writer))),
        ReadableStream::new(reader),
    )
}

#[derive(Default)]
struct PipeState {
    queue: VecDeque<(Value, oneshot::Sender<()>)>,
    /// How the stream ended, once the writer closed or aborted it.
    end: Option<Result<()>>,
    reader_waker: Option<Waker>,
    reader_dropped: bool,
    /// Signaled once the reader takes the last chunk before a close.
    drained: Option<oneshot::Sender<()>>,
}

impl PipeState {
    fn end(&mut self, end: Result<()>) {
        self.end.get_or_insert(end);
        if let Some(waker) = self.reader_waker.take() {
            waker.wake();
        }
    }
}

struct PipeWriter(Arc<Mutex<PipeState>>);

impl Target for PipeWriter {
    async fn call(&self, method: &str, args: Vec<Value>) -> Result<Value> {
        if let Some(done) = self.start(method, args)? {
            done.await.map_err(|_| canceled())?;
        }
        Ok(Value::Undefined)
    }
}

impl PipeWriter {
    /// Applies the call to the pipe, returning what to wait for before the
    /// call completes.
    fn start(&self, method: &str, args: Vec<Value>) -> Result<Option<oneshot::Receiver<()>>> {
        let mut state = self.0.lock().unwrap();
        if state.reader_dropped {
            return Err(canceled());
        }
        if state.end.is_some() {
            return Err(Error::type_error("The stream is closed.").into());
        }
        match method {
            "write" => {
                let (ack, acked) = oneshot::channel();
                let chunk = args.into_iter().next().unwrap_or(Value::Undefined);
                state.queue.push_back((chunk, ack));
                if let Some(waker) = state.reader_waker.take() {
                    waker.wake();
                }
                Ok(Some(acked))
            }
            "close" => {
                state.end(Ok(()));
                if state.queue.is_empty() {
                    return Ok(None);
                }
                let (drained, done) = oneshot::channel();
                state.drained = Some(drained);
                Ok(Some(done))
            }
            "abort" => {
                let reason = match args.into_iter().next() {
                    Some(reason) => Error::from_rejection(reason),
                    None => Error::msg("WritableStream was aborted"),
                };
                state.end(Err(Box::new(reason)));
                Ok(None)
            }
            _ => Err(Error::type_error(format!("Unknown WritableStream method: {method}")).into()),
        }
    }
}

impl Drop for PipeWriter {
    fn drop(&mut self) {
        self.0.lock().unwrap().end(Err(Box::new(Error::new(
            "Error",
            "WritableStream RPC stub was disposed without calling close()",
        ))));
    }
}

fn canceled() -> Box<Error> {
    Box::new(Error::msg("ReadableStream was canceled."))
}

struct PipeReader(Arc<Mutex<PipeState>>);

impl Stream for PipeReader {
    type Item = Result<Value>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Value>>> {
        let mut state = self.0.lock().unwrap();
        if let Some((chunk, ack)) = state.queue.pop_front() {
            let _ = ack.send(());
            if state.queue.is_empty()
                && let Some(drained) = state.drained.take()
            {
                let _ = drained.send(());
            }
            return Poll::Ready(Some(Ok(chunk)));
        }
        match state.end.take() {
            Some(Ok(())) => {
                state.end = Some(Ok(()));
                Poll::Ready(None)
            }
            Some(Err(e)) => {
                state.end = Some(Ok(()));
                Poll::Ready(Some(Err(e)))
            }
            None => {
                state.reader_waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

impl Drop for PipeReader {
    fn drop(&mut self) {
        let mut state = self.0.lock().unwrap();
        state.reader_dropped = true;
        // Dropping these fails the writes and close waiting on them.
        state.queue.clear();
        state.drained = None;
    }
}
