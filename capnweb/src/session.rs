use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use futures::channel::{mpsc, oneshot};
use futures::future::{self, BoxFuture, Either};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, Sink, SinkExt, Stream, StreamExt};

use crate::Result;
use crate::encode::Encoder;
use crate::hook::{Hook, Op, Pending};
use crate::map::Mapper;
use crate::message::Message;
use crate::stream::{
    Clock, InFlight, ReadableStream, Sending, StreamArgs, StreamCall, WritableStream, Writer, pipe,
};
use crate::stub::{Args, Promise, Ref, Stub};
use crate::value::{Error, ErrorKind, Value};
use crate::wire::{Capture, Expr, ImportRef, PathKey, Remap, WireRef};

/// One end of an RPC connection.
///
/// The session does no IO. Pass it each message received from the peer
/// with [`receive`](Session::receive), and send the peer each message it
/// yields as a [`Stream`]. The stream must be polled continually, even when
/// there is nothing to send, because polling also runs the application's
/// calls. It ends once the session is aborted.
pub struct Session {
    link: Arc<SessionLink>,
    commands: mpsc::UnboundedReceiver<Command>,
    tables: Tables,
    tasks: FuturesUnordered<BoxFuture<'static, Task>>,
    outgoing: VecDeque<String>,
    waker: Option<Waker>,
    aborted: bool,
    clock: Arc<dyn Clock>,
}

#[derive(Default)]
struct Tables {
    /// Stubs and promises handed out by this session, by handle number.
    handles: HashMap<u64, Handle>,
    imports: HashMap<i64, ImportEntry>,
    next_import: i64,
    exports: HashMap<i64, ExportEntry>,
    /// Export IDs of stubs, by hook identity, so a stub sent twice reuses its ID.
    export_ids: HashMap<usize, i64>,
    next_export: i64,
    next_peer_push: i64,
}

enum Handle {
    Import(i64),
    Hook(Hook),
}

struct ImportEntry {
    /// How many times the peer has introduced this ID and not been sent a release.
    remote_refcount: u64,
    /// How many live handles refer to this entry.
    handles: usize,
    resolution: Option<Hook>,
    pulling: bool,
    pull_waiters: Vec<PullWaiter>,
    on_broken: Vec<oneshot::Sender<Box<Error>>>,
    /// For the result of a `stream` message, the write it acknowledges.
    in_flight: Option<InFlight>,
}

impl ImportEntry {
    fn new(pulling: bool) -> ImportEntry {
        ImportEntry {
            remote_refcount: 1,
            handles: 0,
            resolution: None,
            pulling,
            pull_waiters: Vec::new(),
            on_broken: Vec::new(),
            in_flight: None,
        }
    }
}

struct ExportEntry {
    hook: Hook,
    refcount: u64,
    pulling: bool,
    /// Released once resolved, as the result of a `stream` message is.
    auto_release: bool,
    /// For a pipe the peer created, the readable end, until the peer refers
    /// to it.
    pipe_readable: Option<ReadableStream>,
}

impl ExportEntry {
    /// An entry for `hook` with one reference, as when first exported.
    fn new(hook: Hook) -> ExportEntry {
        ExportEntry {
            hook,
            refcount: 1,
            pulling: false,
            auto_release: false,
            pipe_readable: None,
        }
    }
}

/// Someone waiting for an import's resolution.
struct PullWaiter {
    reply: oneshot::Sender<Result<Arc<Value>>>,
    /// Whether the waiter's handle is released once the reply is sent, so
    /// that the session no longer holds the resolution for it.
    release: bool,
}

enum Task {
    Done,
    Resolve(i64, Result<Arc<Value>>),
}

/// The part of a session that its stubs share.
pub(crate) struct SessionLink {
    commands: mpsc::UnboundedSender<Command>,
    next_handle: AtomicU64,
    abort_reason: Mutex<Option<Box<Error>>>,
    pulls: Mutex<PullCount>,
}

/// How many exports the peer is waiting on, for `Session::drain`.
#[derive(Default)]
struct PullCount {
    pending: usize,
    wakers: Vec<Waker>,
}

enum Command {
    Call {
        target: u64,
        path: Vec<PathKey>,
        op: Op,
        result: u64,
    },
    Pull {
        handle: u64,
        reply: oneshot::Sender<Result<Arc<Value>>>,
        /// Releases the handle along with replying.
        release: bool,
    },
    OnBroken {
        handle: u64,
        sender: oneshot::Sender<Box<Error>>,
    },
    Stream {
        target: u64,
        call: StreamCall,
    },
    Drop(u64),
    /// Runs a local result to completion.
    Track(Arc<Pending>),
}

impl SessionLink {
    /// Runs `pending` to completion, even if nobody awaits it.
    pub(crate) fn track(&self, pending: Arc<Pending>) {
        self.send(Command::Track(pending));
    }

    fn send(&self, command: Command) {
        // Fails only once the session is gone, when there is nothing to do.
        let _ = self.commands.unbounded_send(command);
    }

    fn new_token(self: &Arc<Self>) -> Arc<ImportToken> {
        Arc::new(ImportToken {
            link: self.clone(),
            handle: self.next_handle.fetch_add(1, Ordering::Relaxed),
        })
    }

    fn abort_reason(&self) -> Option<Box<Error>> {
        self.abort_reason.lock().unwrap().clone()
    }

    fn broken(&self) -> Box<Error> {
        self.abort_reason().unwrap_or_else(dropped)
    }
}

fn dropped() -> Box<Error> {
    Box::new(Error::msg("RPC session was dropped.").with_kind(ErrorKind::Disconnected))
}

/// A handle on a session's import table, or on whatever the session
/// resolved it to.
pub(crate) struct ImportToken {
    link: Arc<SessionLink>,
    handle: u64,
}

impl ImportToken {
    pub(crate) fn call(&self, path: Vec<PathKey>, op: Op) -> Hook {
        if let Some(e) = self.link.abort_reason() {
            return Hook::error(e);
        }
        let result = self.link.new_token();
        self.link.send(Command::Call {
            target: self.handle,
            path,
            op,
            result: result.handle,
        });
        Hook::Import(result)
    }

    /// Calls `method` on the writable stream this import refers to.
    pub(crate) fn stream(
        &self,
        method: &'static str,
        args: StreamArgs,
        writer: Arc<Writer>,
    ) -> Sending {
        let (sent, sent_rx) = oneshot::channel();
        let (result, result_rx) = oneshot::channel();
        self.link.send(Command::Stream {
            target: self.handle,
            call: StreamCall {
                method,
                args,
                writer,
                sent,
                result,
            },
        });
        let link = self.link.clone();
        let sent = async move { sent_rx.await.map_err(|_| link.broken()) }.boxed();
        let link = self.link.clone();
        let result = async move {
            let result = result_rx.await.unwrap_or_else(|_| Err(link.broken()));
            result.map(Arc::unwrap_or_clone)
        }
        .boxed();
        (sent, result)
    }

    pub(crate) fn pull(&self) -> BoxFuture<'static, Result<Arc<Value>>> {
        self.request_pull(false)
    }

    /// Pulls the resolution and releases this handle, so that the session
    /// keeps no reference to the resolution on its behalf.
    pub(crate) fn take(self) -> BoxFuture<'static, Result<Arc<Value>>> {
        // Dropping the token afterwards finds the handle already released.
        self.request_pull(true)
    }

    fn request_pull(&self, release: bool) -> BoxFuture<'static, Result<Arc<Value>>> {
        let link = self.link.clone();
        let (reply, response) = oneshot::channel();
        link.send(Command::Pull {
            handle: self.handle,
            reply,
            release,
        });
        async move { response.await.unwrap_or_else(|_| Err(link.broken())) }.boxed()
    }

    pub(crate) fn on_broken(&self, sender: oneshot::Sender<Box<Error>>) {
        if let Some(e) = self.link.abort_reason() {
            let _ = sender.send(e);
            return;
        }
        self.link.send(Command::OnBroken {
            handle: self.handle,
            sender,
        });
    }
}

impl Drop for ImportToken {
    fn drop(&mut self) {
        self.link.send(Command::Drop(self.handle));
    }
}

impl Session {
    /// Starts a session that offers `main` to the peer. Returns the session
    /// and a stub on the peer's main object. The session ends when it is
    /// dropped.
    pub fn new(main: Option<Stub>) -> (Session, Stub) {
        let start = std::time::Instant::now();
        Session::with_clock(main, move || start.elapsed())
    }

    /// Starts a session, as [`Session::new`] does, whose flow control on
    /// streams measures round trips with `clock`.
    pub fn with_clock(main: Option<Stub>, clock: impl Clock) -> (Session, Stub) {
        let (commands_tx, commands) = mpsc::unbounded();
        let link = Arc::new(SessionLink {
            commands: commands_tx,
            next_handle: AtomicU64::new(0),
            abort_reason: Mutex::new(None),
            pulls: Mutex::new(PullCount::default()),
        });
        let mut session = Session {
            link,
            commands,
            tables: Tables {
                next_import: 1,
                next_export: -1,
                next_peer_push: 1,
                ..Tables::default()
            },
            tasks: FuturesUnordered::new(),
            outgoing: VecDeque::new(),
            waker: None,
            aborted: false,
            clock: Arc::new(clock),
        };
        let main_hook = match main {
            Some(stub) => stub.hook,
            None => Hook::error(Error::msg("This connection has no main object.")),
        };
        session
            .tables
            .exports
            .insert(0, ExportEntry::new(main_hook));
        session.tables.imports.insert(0, ImportEntry::new(false));
        let token = session.link.new_token();
        session.attach(token.handle, 0);
        (session, Stub::from_hook(Hook::Import(token)))
    }

    /// Completes once every result the peer has asked for has been sent, as
    /// an HTTP batch server needs before ending its response. Fails if the
    /// session is aborted first.
    pub fn drain(&self) -> impl Future<Output = Result<()>> + Send + 'static {
        let link = self.link.clone();
        futures::future::poll_fn(move |cx| {
            if let Some(e) = link.abort_reason() {
                return Poll::Ready(Err(e));
            }
            let mut pulls = link.pulls.lock().unwrap();
            if pulls.pending == 0 {
                return Poll::Ready(Ok(()));
            }
            if !pulls.wakers.iter().any(|w| w.will_wake(cx.waker())) {
                pulls.wakers.push(cx.waker().clone());
            }
            Poll::Pending
        })
    }

    /// Ends the session, telling the peer `reason`. Calls in progress and
    /// later calls fail with it.
    pub fn abort(&mut self, reason: Error) {
        self.end(Box::new(reason), true);
    }

    /// Runs the session over a transport: receives each message from
    /// `incoming` and sends each outgoing message through `outgoing`, until
    /// the session ends. An error from either, or the end of `incoming`,
    /// aborts the session. Returns the reason the session ended.
    ///
    /// Incoming messages wait while `outgoing` is not ready.
    /// `outgoing` is flushed but not closed, so that the caller can close
    /// the connection with the reason; pass it by `&mut` to keep it.
    /// `outgoing` is not used again after it fails.
    pub async fn run(
        mut self,
        incoming: impl Stream<Item = Result<String>>,
        outgoing: impl Sink<String, Error = Box<Error>>,
    ) -> Box<Error> {
        let mut incoming = std::pin::pin!(incoming.fuse());
        let mut outgoing = std::pin::pin!(outgoing);
        // A pending flush does not hold back the next messages, so that
        // while the transport is busy they collect into one write rather
        // than each leaving as a write, and a TCP segment, of its own.
        let mut unflushed = false;
        // A message taken from the session that `outgoing` is not ready for.
        let mut next: Option<String> = None;
        // Whether the session ended because `outgoing` failed.
        let sink_failed = future::poll_fn(|cx| {
            loop {
                let blocked = loop {
                    if next.is_none() {
                        match self.poll_next_unpin(cx) {
                            Poll::Ready(Some(message)) => next = Some(message),
                            Poll::Ready(None) => return Poll::Ready(false),
                            Poll::Pending => break false,
                        }
                    }
                    match outgoing.as_mut().poll_ready(cx) {
                        Poll::Ready(Ok(())) => {
                            let message = next.take().unwrap();
                            if let Err(e) = outgoing.as_mut().start_send(message) {
                                self.end(e, false);
                                return Poll::Ready(true);
                            }
                            unflushed = true;
                        }
                        Poll::Ready(Err(e)) => {
                            self.end(e, false);
                            return Poll::Ready(true);
                        }
                        Poll::Pending => break true,
                    }
                };
                if unflushed {
                    match outgoing.as_mut().poll_flush(cx) {
                        Poll::Ready(Ok(())) => unflushed = false,
                        Poll::Ready(Err(e)) => {
                            self.end(e, false);
                            return Poll::Ready(true);
                        }
                        Poll::Pending => {}
                    }
                }
                if blocked {
                    return Poll::Pending;
                }
                match incoming.as_mut().poll_next(cx) {
                    Poll::Ready(Some(Ok(message))) => {
                        // A bad message aborts the session, which ends the loop.
                        let _ = self.receive(&message);
                    }
                    Poll::Ready(Some(Err(e))) => self.end(e, true),
                    Poll::Ready(None) => self.end(
                        Box::new(
                            Error::msg("The connection was closed.")
                                .with_kind(ErrorKind::Disconnected),
                        ),
                        true,
                    ),
                    Poll::Pending => return Poll::Pending,
                }
            }
        })
        .await;
        if !sink_failed {
            // The session has ended, so a failure to send its last messages
            // has nobody to tell.
            let _ = outgoing.flush().await;
        }
        self.link.broken()
    }

    /// Handles a message from the peer. Fails if the session is, or because
    /// of this message becomes, aborted.
    pub fn receive(&mut self, message: &str) -> Result<()> {
        if self.aborted {
            return Err(self.link.broken());
        }
        let result = message
            .parse::<Message>()
            .map_err(|e| Box::new(Error::type_error(e.to_string())))
            .and_then(|message| self.handle_message(message));
        self.wake();
        result.inspect_err(|e| self.end(e.clone(), true))
    }

    fn handle_message(&mut self, message: Message) -> Result<()> {
        match message {
            Message::Push(expr) => {
                let value = self.evaluate(expr)?;
                let id = self.tables.next_peer_push;
                self.tables.next_peer_push += 1;
                let hook = Hook::from_value(value);
                self.track(&hook);
                self.tables.exports.insert(id, ExportEntry::new(hook));
            }
            Message::Pull(id) => self.ensure_resolving(id)?,
            Message::Resolve(id, expr) => {
                let value = self.evaluate(expr)?;
                self.resolve_import(id, Hook::from_value(value));
            }
            Message::Reject(id, expr) => {
                let value = self.evaluate(expr)?;
                self.resolve_import(id, Hook::error(Error::from_rejection(value)));
            }
            Message::Release { id, refcount } => self.release_export(id, refcount)?,
            Message::Abort(expr) => {
                let value = self.evaluate(expr)?;
                self.end(Box::new(Error::from_rejection(value)), false);
            }
            Message::Stream(expr) => {
                let value = self.evaluate(expr)?;
                let id = self.tables.next_peer_push;
                self.tables.next_peer_push += 1;
                self.tables.exports.insert(
                    id,
                    ExportEntry {
                        auto_release: true,
                        ..ExportEntry::new(Hook::from_value(value))
                    },
                );
                self.ensure_resolving(id)?;
            }
            Message::Pipe => {
                let (writable, readable) = pipe();
                let id = self.tables.next_peer_push;
                self.tables.next_peer_push += 1;
                self.tables.exports.insert(
                    id,
                    ExportEntry {
                        pipe_readable: Some(readable),
                        ..ExportEntry::new(writable.hook)
                    },
                );
            }
        }
        Ok(())
    }

    /// Terminates the session, rejecting everything that depends on it.
    fn end(&mut self, reason: Box<Error>, notify_peer: bool) {
        if self.aborted {
            return;
        }
        if notify_peer {
            let message = self.message(|e| {
                e.raw(r#"["abort","#);
                e.error(&reason);
                e.raw("]");
            });
            self.send(message);
        }
        self.aborted = true;
        *self.link.abort_reason.lock().unwrap() = Some(reason.clone());
        let mut pulls = self.link.pulls.lock().unwrap();
        pulls.pending = 0;
        pulls.wakers.drain(..).for_each(Waker::wake);
        drop(pulls);
        for (_, entry) in self.tables.imports.drain() {
            for waiter in entry.pull_waiters {
                let _ = waiter.reply.send(Err(reason.clone()));
            }
            for sender in entry.on_broken {
                let _ = sender.send(reason.clone());
            }
            if let Some(in_flight) = entry.in_flight {
                in_flight.finish(Err(reason.clone()), 0.0);
            }
        }
        // Dropping these releases local objects and cancels calls in progress.
        let tables = std::mem::take(&mut self.tables);
        self.tasks.clear();
        drop(tables);
        self.wake();
    }

    fn wake(&mut self) {
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    fn send(&mut self, message: String) {
        self.outgoing.push_back(message);
    }

    /// The message that `write` writes, exporting the references in it.
    fn message(&mut self, write: impl FnOnce(&mut Encoder<'_>)) -> String {
        let mut export = |r| self.devalue_ref(r);
        let mut e = Encoder::exporting(&mut export);
        write(&mut e);
        e.finish()
    }

    /// Runs a pending local result to completion, so its side effects happen
    /// even if nobody asks for it.
    fn track(&mut self, hook: &Hook) {
        if let Hook::Pending(pending) = hook {
            let pending = pending.clone();
            self.tasks.push(
                async move {
                    pending.resolved().await;
                    Task::Done
                }
                .boxed(),
            );
        }
    }

    fn attach(&mut self, handle: u64, import: i64) {
        self.tables
            .imports
            .get_mut(&import)
            .expect("attaching to a missing import")
            .handles += 1;
        self.tables.handles.insert(handle, Handle::Import(import));
    }

    fn new_import_handle(&mut self, import: i64) -> Hook {
        let token = self.link.new_token();
        self.attach(token.handle, import);
        Hook::Import(token)
    }

    /// What a handle currently refers to.
    fn lookup(&self, handle: u64) -> Option<Handle> {
        Some(match self.tables.handles.get(&handle)? {
            Handle::Import(id) => match &self.tables.imports.get(id)?.resolution {
                Some(hook) => Handle::Hook(hook.clone()),
                None => Handle::Import(*id),
            },
            Handle::Hook(hook) => Handle::Hook(hook.clone()),
        })
    }

    fn process(&mut self, command: Command) {
        match command {
            Command::Call {
                target,
                path,
                op,
                result,
            } => {
                let handle = match self.lookup(target) {
                    None => Handle::Hook(Hook::error(self.link.broken())),
                    Some(Handle::Hook(hook)) => {
                        let hook = op.apply(&hook, path);
                        self.track(&hook);
                        Handle::Hook(hook)
                    }
                    Some(Handle::Import(_))
                        if let Op::Call(Args::Values(args)) = &op
                            && let Some(message) =
                                args.iter().find_map(|arg| arg.misplaced(true)) =>
                    {
                        Handle::Hook(Hook::error(Error::type_error(message)))
                    }
                    Some(Handle::Import(id)) => {
                        let message = self.op_message("push", id, path, op);
                        self.send(message);
                        let import = self.tables.next_import;
                        self.tables.next_import += 1;
                        self.tables.imports.insert(import, ImportEntry::new(false));
                        self.attach(result, import);
                        return;
                    }
                };
                self.tables.handles.insert(result, handle);
            }
            Command::Pull {
                handle,
                reply,
                release,
            } => match self.lookup(handle) {
                None => {
                    let _ = reply.send(Err(self.link.broken()));
                }
                Some(Handle::Hook(hook)) => {
                    if release {
                        self.release_handle(handle);
                    }
                    self.reply_with(hook, reply);
                }
                Some(Handle::Import(id)) => {
                    if release {
                        // The handle's share of the import is released once
                        // the resolution arrives.
                        self.tables.handles.remove(&handle);
                    }
                    let entry = self
                        .tables
                        .imports
                        .get_mut(&id)
                        .expect("handle without import");
                    entry.pull_waiters.push(PullWaiter { reply, release });
                    if !entry.pulling {
                        entry.pulling = true;
                        self.send(format!(r#"["pull",{id}]"#));
                    }
                }
            },
            Command::OnBroken { handle, sender } => match self.lookup(handle) {
                None => {
                    let _ = sender.send(self.link.broken());
                }
                Some(Handle::Hook(hook)) => hook.on_broken(sender),
                Some(Handle::Import(id)) => {
                    let entry = self
                        .tables
                        .imports
                        .get_mut(&id)
                        .expect("handle without import");
                    entry.on_broken.push(sender);
                }
            },
            Command::Stream { target, call } => self.stream(target, call),
            Command::Track(pending) => self.track(&Hook::Pending(pending)),
            Command::Drop(handle) => self.release_handle(handle),
        }
    }

    fn release_handle(&mut self, handle: u64) {
        if let Some(Handle::Import(id)) = self.tables.handles.remove(&handle) {
            self.release_import_handle(id);
        }
    }

    /// Replies to a pull with `hook`'s resolution, holding no reference to
    /// it once replied.
    fn reply_with(&mut self, hook: Hook, reply: oneshot::Sender<Result<Arc<Value>>>) {
        self.tasks.push(
            async move {
                let value = hook.pull().await;
                drop(hook);
                let _ = reply.send(value);
                Task::Done
            }
            .boxed(),
        );
    }

    fn stream(&mut self, target: u64, call: StreamCall) {
        let StreamCall {
            method,
            args,
            writer,
            sent,
            result,
        } = call;
        let path = vec![PathKey::Name(method.into())];
        match self.lookup(target) {
            None => writer.fail(self.link.broken()),
            Some(Handle::Hook(hook)) => {
                let hook = hook.call(path, Args::Values(args()));
                let _ = sent.send(());
                self.tasks.push(
                    async move {
                        let value = hook.pull().await;
                        drop(hook);
                        if let Err(e) = &value {
                            writer.fail(e.clone());
                        }
                        let _ = result.send(value);
                        Task::Done
                    }
                    .boxed(),
                );
            }
            Some(Handle::Import(id)) => {
                let args = args();
                if let Some(message) = args.iter().find_map(|arg| arg.misplaced(true)) {
                    let error = Box::new(Error::type_error(message));
                    writer.fail(error.clone());
                    let _ = result.send(Err(error));
                    let _ = sent.send(());
                    return;
                }
                let message = self.op_message("stream", id, path, Op::Call(Args::Values(args)));
                // UTF-8 bytes; JS counts UTF-16 code units, which differs only
                // for non-ASCII text.
                let in_flight = writer.sent(message.len(), self.now());
                self.outgoing.push_back(message);
                let import = self.tables.next_import;
                self.tables.next_import += 1;
                let mut entry = ImportEntry::new(true);
                // The peer releases the result itself once it resolves.
                entry.remote_refcount = 0;
                entry.pull_waiters.push(PullWaiter {
                    reply: result,
                    release: false,
                });
                entry.in_flight = Some(in_flight);
                self.tables.imports.insert(import, entry);
                let _ = sent.send(());
            }
        }
    }

    /// The clock's time in milliseconds, as flow control measures it.
    fn now(&self) -> f64 {
        self.clock.now().as_secs_f64() * 1000.0
    }

    fn release_import_handle(&mut self, id: i64) {
        let Some(entry) = self.tables.imports.get_mut(&id) else {
            return;
        };
        entry.handles -= 1;
        if entry.handles > 0 {
            return;
        }
        let entry = self.tables.imports.remove(&id).expect("entry just found");
        // The peer's main object stays exported for the life of the session,
        // as with JS peers, which never release it.
        if entry.remote_refcount > 0 && id != 0 {
            self.send(format!(r#"["release",{id},{}]"#, entry.remote_refcount));
        }
    }

    fn resolve_import(&mut self, id: i64, hook: Hook) {
        let now = self.now();
        let Some(entry) = self.tables.imports.get_mut(&id) else {
            // Already released; dropping the resolution releases anything in it.
            return;
        };
        if entry.resolution.is_some() {
            return;
        }
        entry.resolution = Some(hook.clone());
        let streamed = entry.in_flight.is_some();
        if let Some(in_flight) = entry.in_flight.take() {
            let result = match &hook {
                Hook::Error(e) => Err(Box::new(Error::clone(e))),
                _ => Ok(()),
            };
            in_flight.finish(result, now);
        }
        let refcount = std::mem::take(&mut entry.remote_refcount);
        let waiters = std::mem::take(&mut entry.pull_waiters);
        let on_broken = std::mem::take(&mut entry.on_broken);
        if refcount > 0 {
            self.send(format!(r#"["release",{id},{refcount}]"#));
        }
        let mut released = 0;
        for waiter in waiters {
            released += usize::from(waiter.release);
            self.reply_with(hook.clone(), waiter.reply);
        }
        for sender in on_broken {
            hook.on_broken(sender);
        }
        for _ in 0..released {
            self.release_import_handle(id);
        }
        if streamed {
            // Nothing else refers to the result of a stream message.
            self.tables.imports.remove(&id);
        }
    }

    fn ensure_resolving(&mut self, id: i64) -> Result<()> {
        let entry = self
            .tables
            .exports
            .get_mut(&id)
            .ok_or_else(|| Box::new(Error::new("Error", format!("no such export ID: {id}"))))?;
        if !entry.pulling {
            entry.pulling = true;
            self.link.pulls.lock().unwrap().pending += 1;
            let hook = entry.hook.clone();
            self.tasks
                .push(async move { Task::Resolve(id, hook.pull().await) }.boxed());
        }
        Ok(())
    }

    fn release_export(&mut self, id: i64, refcount: u64) -> Result<()> {
        let entry = self
            .tables
            .exports
            .get_mut(&id)
            .ok_or_else(|| Box::new(Error::new("Error", format!("no such export ID: {id}"))))?;
        if entry.refcount < refcount {
            let message = format!(
                "refcount would go negative: {} < {refcount}",
                entry.refcount
            );
            return Err(Error::new("Error", message).into());
        }
        entry.refcount -= refcount;
        if entry.refcount == 0 {
            let entry = self.tables.exports.remove(&id).expect("entry just found");
            let identity = entry.hook.identity();
            if self.tables.export_ids.get(&identity) == Some(&id) {
                self.tables.export_ids.remove(&identity);
            }
        }
        Ok(())
    }

    fn finish(&mut self, task: Task) {
        let Task::Resolve(id, result) = task else {
            return;
        };
        // Otherwise the peer released it and no longer wants the resolution.
        if let Some(entry) = self.tables.exports.get(&id) {
            let auto_release = entry.auto_release;
            let (tag, value) = match result {
                Ok(value) => match value.misplaced(true) {
                    Some(message) => {
                        let error = Box::new(Error::type_error(message));
                        ("reject", Arc::new(error.into_rejection()))
                    }
                    None => ("resolve", value),
                },
                Err(e) => ("reject", Arc::new(e.into_rejection())),
            };
            let message = self.message(|e| {
                e.raw("[");
                e.string(tag);
                e.raw(",");
                e.int(id);
                e.raw(",");
                e.value(&value);
                e.raw("]");
            });
            self.send(message);
            if auto_release {
                self.release_export(id, 1).expect("export just found");
            }
        }
        let mut pulls = self.link.pulls.lock().unwrap();
        pulls.pending -= 1;
        if pulls.pending == 0 {
            pulls.wakers.drain(..).for_each(Waker::wake);
        }
    }

    /// Converts a value from the peer, importing the references in it.
    fn evaluate(&mut self, value: Expr) -> Result<Value> {
        value.try_into_value(&mut |r| self.evaluate_ref(r))
    }

    fn evaluate_ref(&mut self, r: WireRef) -> Result<Ref> {
        Ok(match r {
            WireRef::Export(id) => {
                match self.tables.imports.get_mut(&id) {
                    Some(entry) => entry.remote_refcount += 1,
                    None => {
                        self.tables.imports.insert(id, ImportEntry::new(false));
                    }
                }
                Ref::Stub(Stub::from_hook(self.new_import_handle(id)))
            }
            WireRef::Promise(id) => {
                let hook = match self.tables.imports.entry(id) {
                    Entry::Occupied(_) => Hook::error(Error::new(
                        "Error",
                        "Bug in RPC system: The peer sent a promise reusing an existing export ID.",
                    )),
                    Entry::Vacant(slot) => {
                        slot.insert(ImportEntry::new(true));
                        self.new_import_handle(id)
                    }
                };
                Ref::Promise(Promise::from_hook(hook))
            }
            WireRef::Import(r) => Ref::Stub(Stub::from_hook(self.evaluate_import(r, false)?)),
            WireRef::Pipeline(r) => {
                Ref::Promise(Promise::from_hook(self.evaluate_import(r, true)?))
            }
            WireRef::Remap(remap) => {
                let Remap {
                    id,
                    path,
                    captures,
                    instructions,
                } = *remap;
                Mapper::validate(&instructions, captures.len())?;
                let subject = self.export_hook(id)?;
                let captures = captures
                    .into_iter()
                    .map(|capture| match capture {
                        Capture::Import(id) => self.export_hook(id),
                        Capture::Export(id) => match self.evaluate_ref(WireRef::Export(id))? {
                            Ref::Stub(stub) => Ok(stub.hook),
                            _ => unreachable!("exports evaluate to stubs"),
                        },
                    })
                    .collect::<Result<_>>()?;
                let mapper = Mapper {
                    captures,
                    instructions: instructions.into(),
                    session: Some(self.link.clone()),
                };
                let hook = subject.map(path, mapper);
                self.track(&hook);
                Ref::Promise(Promise::from_hook(hook))
            }
            WireRef::Writable(id) => match self.evaluate_ref(WireRef::Export(id))? {
                Ref::Stub(stub) => Ref::Writable(WritableStream::from_hook(stub.hook)),
                _ => unreachable!("exports evaluate to stubs"),
            },
            WireRef::Readable(id) => {
                let readable = self
                    .tables
                    .exports
                    .get_mut(&id)
                    .and_then(|entry| entry.pipe_readable.take())
                    .ok_or_else(|| {
                        Box::new(Error::new(
                            "Error",
                            format!("no pipe readable end on exports table: {id}"),
                        ))
                    })?;
                Ref::Readable(readable)
            }
        })
    }

    /// Evaluates a reference to one of this session's own exports.
    fn evaluate_import(&mut self, r: ImportRef, promise: bool) -> Result<Hook> {
        let hook = self.export_hook(r.id)?;
        let path = r.path.unwrap_or_default();
        let hook = match r.args {
            Some(args) => {
                let args = args
                    .into_iter()
                    .map(|v| self.evaluate(v))
                    .collect::<Result<_, _>>()?;
                hook.call(path, Args::Values(args))
            }
            None if path.is_empty() && !promise => hook,
            None => hook.get(path),
        };
        self.track(&hook);
        Ok(hook)
    }

    /// The `tag` message asking the peer to apply `op` to its export `id`.
    fn op_message(&mut self, tag: &str, id: i64, path: Vec<PathKey>, op: Op) -> String {
        let r = match op {
            Op::Get => WireRef::Pipeline(ImportRef {
                id,
                path: Some(path),
                args: None,
            }),
            Op::Call(args) => {
                return self.message(|e| {
                    e.raw("[");
                    e.string(tag);
                    e.raw(",");
                    e.pipeline_call(id, &path, |e| match args {
                        Args::Encoded(args) => args.write_to(e),
                        Args::Values(args) => {
                            e.raw("[");
                            e.items(&args, Encoder::value);
                            e.raw("]");
                        }
                    });
                    e.raw("]");
                });
            }
            Op::Map(mapper) => {
                let captures = mapper
                    .captures
                    .into_iter()
                    .map(
                        |hook| match self.devalue_ref(Ref::Stub(Stub::from_hook(hook))) {
                            WireRef::Import(r) => Capture::Import(r.id),
                            WireRef::Export(id) => Capture::Export(id),
                            _ => unreachable!("stubs devalue as imports or exports"),
                        },
                    )
                    .collect();
                WireRef::Remap(Box::new(Remap {
                    id,
                    path,
                    captures,
                    instructions: mapper.instructions.to_vec(),
                }))
            }
        };
        self.message(|e| {
            e.raw("[");
            e.string(tag);
            e.raw(",");
            e.wire_ref(&r);
            e.raw("]");
        })
    }

    fn export_hook(&self, id: i64) -> Result<Hook> {
        let entry = self.tables.exports.get(&id).ok_or_else(|| {
            Box::new(Error::new(
                "Error",
                format!("no such entry on exports table: {id}"),
            ))
        })?;
        Ok(entry.hook.clone())
    }

    fn devalue_ref(&mut self, r: Ref) -> WireRef {
        let (hook, promise) = match r {
            Ref::Stub(stub) => (stub.hook, false),
            Ref::Promise(p) => (p.into_hook(), true),
            // JS always exports a writable stream it was given, even one it
            // imported.
            Ref::Writable(stream) => return WireRef::Writable(self.export_stub(stream.hook)),
            Ref::Readable(stream) => return WireRef::Readable(self.send_through_pipe(stream)),
        };
        let hook = match self.own_import(&hook) {
            Ok(id) => {
                let r = ImportRef {
                    id,
                    path: None,
                    args: None,
                };
                return if promise {
                    WireRef::Pipeline(r)
                } else {
                    WireRef::Import(r)
                };
            }
            Err(hook) => hook,
        };
        if promise {
            WireRef::Promise(self.export_promise(hook))
        } else {
            WireRef::Export(self.export_stub(hook))
        }
    }

    /// Creates a pipe on the peer and starts copying `source` into it.
    /// Returns the pipe's import ID.
    fn send_through_pipe(&mut self, source: ReadableStream) -> i64 {
        self.send(r#"["pipe"]"#.to_owned());
        let id = self.tables.next_import;
        self.tables.next_import += 1;
        self.tables.imports.insert(id, ImportEntry::new(false));
        let destination = WritableStream::from_hook(self.new_import_handle(id));
        self.tasks.push(
            async move {
                copy(source, destination).await;
                Task::Done
            }
            .boxed(),
        );
        id
    }

    /// The import ID a hook names, if it is an unresolved import of this
    /// session; otherwise the hook to export in its place.
    fn own_import(&self, hook: &Hook) -> Result<i64, Hook> {
        if let Hook::Import(token) = hook
            && Arc::ptr_eq(&token.link, &self.link)
        {
            match self.lookup(token.handle) {
                Some(Handle::Import(id)) => return Ok(id),
                Some(Handle::Hook(resolved)) => return Err(resolved),
                None => {}
            }
        }
        Err(hook.clone())
    }

    fn export_stub(&mut self, hook: Hook) -> i64 {
        if let Some(&id) = self.tables.export_ids.get(&hook.identity()) {
            self.tables
                .exports
                .get_mut(&id)
                .expect("stale export_ids")
                .refcount += 1;
            return id;
        }
        let id = self.new_export(hook.clone());
        self.tables.export_ids.insert(hook.identity(), id);
        id
    }

    fn export_promise(&mut self, hook: Hook) -> i64 {
        let id = self.new_export(hook);
        self.ensure_resolving(id).expect("export just created");
        id
    }

    fn new_export(&mut self, hook: Hook) -> i64 {
        let id = self.tables.next_export;
        self.tables.next_export -= 1;
        self.track(&hook);
        self.tables.exports.insert(id, ExportEntry::new(hook));
        id
    }
}

/// Copies `source` into `destination`, then closes it, or aborts it if
/// `source` fails. Stops reading, which cancels `source`, if a write fails.
async fn copy(mut source: ReadableStream, destination: WritableStream) {
    let mut failed = std::pin::pin!(destination.failed());
    loop {
        let chunk = match futures::future::select(failed.as_mut(), source.next()).await {
            Either::Left(((), _)) => return,
            Either::Right((chunk, _)) => chunk,
        };
        let Some(chunk) = chunk else { break };
        match chunk {
            Ok(chunk) => {
                if destination.write(chunk).await.is_err() {
                    return;
                }
            }
            Err(e) => return destination.abort(*e).await,
        }
    }
    // As in JS, nobody is left to report a failed close to.
    let _ = destination.close().await;
}

impl Stream for Session {
    type Item = String;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<String>> {
        loop {
            while let Poll::Ready(Some(command)) = self.commands.poll_next_unpin(cx) {
                self.process(command);
            }
            if let Poll::Ready(Some(task)) = self.tasks.poll_next_unpin(cx) {
                // The task may have issued calls whose results it is about to
                // send; register them first so they are sent as references
                // to the peer's own exports.
                while let Poll::Ready(Some(command)) = self.commands.poll_next_unpin(cx) {
                    self.process(command);
                }
                self.finish(task);
                continue;
            }
            if let Some(message) = self.outgoing.pop_front() {
                return Poll::Ready(Some(message));
            }
            if self.aborted {
                return Poll::Ready(None);
            }
            // Tasks polled above may have issued commands, such as a stream
            // write whose sender is waiting for it to be sent.
            if let Poll::Ready(Some(command)) = self.commands.poll_next_unpin(cx) {
                self.process(command);
                continue;
            }
            self.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.end(dropped(), false);
        // Answer requests that raced with the abort.
        while let Ok(command) = self.commands.try_recv() {
            self.process(command);
        }
    }
}
