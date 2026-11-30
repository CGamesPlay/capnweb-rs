//! Hooks: the internal handle behind every stub and promise, local or remote.
//!
//! A hook is cheap to clone; a clone is a "dup" in the protocol's sense, and
//! the underlying object is released when the last clone is dropped.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;

use crate::Result;
use crate::js;
use crate::map::Mapper;
use crate::record::Recorder;
use crate::session::ImportToken;
use crate::stub::{Args, DynTarget, Ref, Stub};
use crate::value::{Error, Value};
use crate::wire::PathKey;

/// An operation on an object at some path.
pub(crate) enum Op {
    Get,
    Call(Args),
    Map(Mapper),
}

impl Op {
    pub(crate) fn apply(self, hook: &Hook, path: Vec<PathKey>) -> Hook {
        match self {
            Op::Get => hook.get(path),
            Op::Call(args) => hook.call(path, args),
            Op::Map(mapper) => hook.map(path, mapper),
        }
    }
}

pub(crate) type Waiter = Box<dyn FnOnce(&Hook) + Send>;

#[derive(Clone)]
pub(crate) enum Hook {
    /// A local application object.
    Target(Arc<TargetHandle>),
    /// An entry on some session's import table.
    Import(Arc<ImportToken>),
    /// A resolved local value.
    Payload(Arc<Value>),
    /// A local result that is not known yet.
    Pending(Arc<Pending>),
    /// A rejected promise.
    Error(Arc<Error>),
    /// A placeholder in a mapper function being recorded: its input (0) or
    /// the result of a recorded instruction.
    Variable(Arc<Recorder>, i64),
}

/// The reference that stubs on a local object share. Calls on the object
/// hold the object itself, so its release doesn't wait for them.
pub(crate) struct TargetHandle(Arc<dyn DynTarget>);

impl Drop for TargetHandle {
    fn drop(&mut self) {
        self.0.released();
    }
}

impl Hook {
    pub(crate) fn target(target: impl DynTarget) -> Hook {
        Hook::Target(Arc::new(TargetHandle(Arc::new(target))))
    }

    pub(crate) fn error(error: impl Into<Box<Error>>) -> Hook {
        Hook::Error(Arc::from(error.into()))
    }

    /// A stable identity for this object, shared by all clones.
    pub(crate) fn identity(&self) -> usize {
        match self {
            Hook::Target(t) => Arc::as_ptr(t) as usize,
            Hook::Import(t) => Arc::as_ptr(t) as usize,
            Hook::Payload(p) => Arc::as_ptr(p) as usize,
            Hook::Pending(p) => Arc::as_ptr(p) as usize,
            Hook::Error(e) => Arc::as_ptr(e) as usize,
            Hook::Variable(recorder, _) => Arc::as_ptr(recorder) as usize,
        }
    }

    /// The hook backing a value: a reference's own hook, or a payload.
    pub(crate) fn from_value(value: Value) -> Hook {
        match value {
            Value::Ref(Ref::Promise(p)) => p.into_hook(),
            value => Hook::Payload(Arc::new(value)),
        }
    }

    /// Calls the function at `path`, which is empty to call this object itself.
    pub(crate) fn call(&self, path: Vec<PathKey>, args: Args) -> Hook {
        match self {
            Hook::Target(handle) => call_target(handle.0.clone(), path, args),
            Hook::Import(token) => token.call(path, Op::Call(args)),
            Hook::Payload(value) => match follow(value, &path) {
                Ok(Followed::Ref(hook, rest)) => hook.call(rest, args),
                Ok(Followed::Value(Value::Ref(r))) => r.hook().call(Vec::new(), args),
                Ok(Followed::Value(_)) => Hook::error(Error::no_such_method(&display_path(&path))),
                Err(e) => Hook::error(e),
            },
            Hook::Pending(pending) => pending.then(move |hook| hook.call(path, args)),
            Hook::Error(e) => Hook::Error(e.clone()),
            Hook::Variable(..) => Hook::error(placeholder_used()),
        }
    }

    /// Whether a call to the function at `path` is sent to a peer, as far
    /// as is known now.
    pub(crate) fn sends_calls(&self, path: &[PathKey]) -> bool {
        match self {
            Hook::Import(_) => true,
            Hook::Payload(value) => match follow(value, path) {
                Ok(Followed::Ref(hook, rest)) => hook.sends_calls(&rest),
                Ok(Followed::Value(Value::Ref(r))) => r.hook().sends_calls(&[]),
                _ => false,
            },
            Hook::Pending(pending) => pending
                .resolution()
                .is_some_and(|hook| hook.sends_calls(path)),
            Hook::Target(_) | Hook::Error(_) | Hook::Variable(..) => false,
        }
    }

    /// Reads the property at `path` as a promise.
    pub(crate) fn get(&self, path: Vec<PathKey>) -> Hook {
        match self {
            Hook::Target(handle) => get_target(handle.0.clone(), path),
            Hook::Import(token) => token.call(path, Op::Get),
            Hook::Payload(value) => match follow(value, &path) {
                Ok(Followed::Ref(hook, rest)) => hook.get(rest),
                Ok(Followed::Value(v)) => Hook::from_value(v.clone()),
                Err(e) => Hook::error(e),
            },
            Hook::Pending(pending) => pending.then(move |hook| hook.get(path)),
            Hook::Error(e) => Hook::Error(e.clone()),
            Hook::Variable(..) => Hook::error(placeholder_used()),
        }
    }

    /// Applies `mapper` to the value at `path`.
    pub(crate) fn map(&self, path: Vec<PathKey>, mapper: Mapper) -> Hook {
        match self {
            Hook::Target(_) if path.is_empty() => {
                mapper.apply(Value::Ref(Ref::Stub(Stub::from_hook(self.clone()))))
            }
            Hook::Target(_) => self.get(path).map(Vec::new(), mapper),
            Hook::Import(token) => token.call(path, Op::Map(mapper)),
            Hook::Payload(value) => match follow(value, &path) {
                Ok(Followed::Ref(hook, rest)) => hook.map(rest, mapper),
                Ok(Followed::Value(Value::Ref(r))) => r.hook().map(Vec::new(), mapper),
                Ok(Followed::Value(v)) => mapper.apply(v.clone()),
                Err(e) => Hook::error(e),
            },
            Hook::Pending(pending) => pending.then(move |hook| hook.map(path, mapper)),
            Hook::Error(e) => Hook::Error(e.clone()),
            Hook::Variable(..) => Hook::error(placeholder_used()),
        }
    }

    /// Waits for the resolution. Promises inside the result are left as is.
    pub(crate) fn pull(&self) -> BoxFuture<'static, Result<Arc<Value>>> {
        match self {
            Hook::Target(_) => {
                let e = Error::new("Error", "Tried to resolve a non-promise stub.");
                async move { Err(e.into()) }.boxed()
            }
            Hook::Import(token) => token.pull(),
            Hook::Payload(value) => {
                let value = value.clone();
                async move { Ok(value) }.boxed()
            }
            Hook::Pending(pending) => {
                let pending = pending.clone();
                async move { pending.resolved().await.pull().await }.boxed()
            }
            Hook::Error(e) => {
                let e = Box::new(Error::clone(e));
                async move { Err(e) }.boxed()
            }
            Hook::Variable(..) => async { Err(placeholder_used()) }.boxed(),
        }
    }

    /// Resolves this hook and takes its value: moved out when nothing else
    /// holds it, copied otherwise.
    pub(crate) fn take(self) -> BoxFuture<'static, Result<Value>> {
        match self {
            Hook::Import(token) => match Arc::try_unwrap(token) {
                Ok(token) => async move { token.take().await.map(Arc::unwrap_or_clone) }.boxed(),
                Err(token) => Hook::Import(token).pull_copy(),
            },
            Hook::Payload(value) => async move { Ok(Arc::unwrap_or_clone(value)) }.boxed(),
            Hook::Pending(pending) => async move {
                // Resolving consumes this reference to the pending result,
                // which then no longer holds the resolution.
                let resolution = pending.resolved().await;
                resolution.take().await
            }
            .boxed(),
            hook => hook.pull_copy(),
        }
    }

    fn pull_copy(&self) -> BoxFuture<'static, Result<Value>> {
        let value = self.pull();
        async move { value.await.map(Arc::unwrap_or_clone) }.boxed()
    }

    /// Arranges for `sender` to receive the error if this object breaks.
    pub(crate) fn on_broken(&self, sender: oneshot::Sender<Box<Error>>) {
        match self {
            Hook::Import(token) => token.on_broken(sender),
            Hook::Payload(value) => {
                if let Value::Ref(r) = &**value {
                    r.hook().on_broken(sender);
                }
            }
            Hook::Pending(pending) => {
                pending.when_resolved(move |hook| hook.on_broken(sender));
            }
            Hook::Error(e) => {
                let _ = sender.send(Box::new(Error::clone(e)));
            }
            Hook::Variable(..) => {
                let _ = sender.send(placeholder_used());
            }
            Hook::Target(_) => {}
        }
    }
}

fn placeholder_used() -> Box<Error> {
    Box::new(Error::new(
        "Error",
        "Attempted to use an abstract placeholder from a mapper function. Please make sure your \
         map function has no side effects.",
    ))
}

fn call_target(target: Arc<dyn DynTarget>, mut path: Vec<PathKey>, args: Args) -> Hook {
    if path.len() > 1 {
        let first = path.remove(0);
        return get_target(target, vec![first]).call(path, args);
    }
    Pending::spawn(async move {
        let args = match args.into_values() {
            Ok(args) => args,
            Err(e) => return Hook::error(e),
        };
        let args = match resolve_all(args).await {
            Ok(args) => args,
            Err(e) => return Hook::error(e),
        };
        let result = match path.first() {
            None => target.apply(args).await,
            Some(method) => target.call(&key_name(method), args).await,
        };
        match result {
            Ok(value) => Hook::from_value(value),
            Err(e) => Hook::error(e),
        }
    })
}

fn get_target(target: Arc<dyn DynTarget>, mut path: Vec<PathKey>) -> Hook {
    if path.is_empty() {
        return Hook::error(Error::new(
            "Error",
            "Can't dup an RpcTarget stub as a promise.",
        ));
    }
    let first = path.remove(0);
    Pending::spawn(async move {
        match target.get(&key_name(&first)).await {
            Ok(value) => Hook::from_value(value).get(path),
            Err(e) => Hook::error(e),
        }
    })
}

fn key_name(key: &PathKey) -> String {
    match key {
        PathKey::Name(name) => name.clone(),
        PathKey::Index(i) => i.to_string(),
    }
}

fn display_path(path: &[PathKey]) -> String {
    path.iter().map(key_name).collect::<Vec<_>>().join(".")
}

enum Followed<'a> {
    Value(&'a Value),
    Ref(Hook, Vec<PathKey>),
}

/// Walks `path` through plain values, stopping early at a reference that
/// the rest of the path goes into.
fn follow<'a>(mut value: &'a Value, path: &[PathKey]) -> Result<Followed<'a>> {
    static UNDEFINED: Value = Value::Undefined;
    for (i, key) in path.iter().enumerate() {
        value = match (value, key) {
            (Value::Ref(r), _) => return Ok(Followed::Ref(r.hook(), path[i..].to_vec())),
            (Value::Object(fields), PathKey::Name(name)) => fields.get(name).unwrap_or(&UNDEFINED),
            (Value::Array(items), PathKey::Index(i)) => usize::try_from(*i)
                .ok()
                .and_then(|i| items.get(i))
                .unwrap_or(&UNDEFINED),
            (Value::Undefined, _) => return Err(unreadable("undefined", key)),
            (Value::Null, _) => return Err(unreadable("null", key)),
            _ => &UNDEFINED,
        };
    }
    Ok(Followed::Value(value))
}

fn unreadable(what: &str, key: &PathKey) -> Box<Error> {
    Box::new(Error::type_error(format!(
        "Cannot read properties of {what} (reading '{}')",
        key_name(key)
    )))
}

/// A local result that is not known yet, such as an application call in
/// progress. Operations on it are queued and applied, in order, to the
/// resolution once it is known.
pub(crate) struct Pending {
    state: Mutex<PendingState>,
}

struct PendingState {
    /// Produces the resolution, if this result is computed locally.
    source: Option<BoxFuture<'static, Hook>>,
    /// Set while a poller has taken `source` out to poll it.
    source_busy: bool,
    /// Pollers that found `source` busy; woken to take over when it is put back.
    contenders: Vec<Waker>,
    /// The result this one is waiting on, driven when this one is polled.
    parent: Option<Arc<Pending>>,
    resolution: Option<Hook>,
    waiters: Vec<Waiter>,
    wakers: Vec<Waker>,
}

impl Pending {
    fn new(source: Option<BoxFuture<'static, Hook>>, parent: Option<Arc<Pending>>) -> Arc<Pending> {
        Arc::new(Pending {
            state: Mutex::new(PendingState {
                source,
                source_busy: false,
                contenders: Vec::new(),
                parent,
                resolution: None,
                waiters: Vec::new(),
                wakers: Vec::new(),
            }),
        })
    }

    /// A result computed by `future`. It runs when the result is polled.
    pub(crate) fn spawn(future: impl Future<Output = Hook> + Send + 'static) -> Hook {
        Hook::Pending(Pending::new(Some(future.boxed()), None))
    }

    /// Applies `op` to the resolution: now if it is known, otherwise once it
    /// is, after any operations queued earlier.
    fn then(self: &Arc<Self>, op: impl FnOnce(&Hook) -> Hook + Send + 'static) -> Hook {
        let mut state = self.state.lock().unwrap();
        if let Some(resolution) = state.resolution.clone() {
            drop(state);
            return op(&resolution);
        }
        let child = Pending::new(None, Some(self.clone()));
        // Weak, since the child holds its parent. The operation runs even
        // if nobody holds the child, so that a call on a remote resolution
        // is still sent; a call on a local one runs only if polled anyway.
        let target = Arc::downgrade(&child);
        state.waiters.push(Box::new(move |hook| {
            let result = op(hook);
            if let Some(target) = target.upgrade() {
                target.resolve(result);
            }
        }));
        Hook::Pending(child)
    }

    /// Runs `waiter` on the resolution: now if it is known, otherwise once
    /// it is.
    fn when_resolved(&self, waiter: impl FnOnce(&Hook) + Send + 'static) {
        let mut state = self.state.lock().unwrap();
        match state.resolution.clone() {
            Some(resolution) => {
                drop(state);
                waiter(&resolution);
            }
            None => state.waiters.push(Box::new(waiter)),
        }
    }

    fn resolution(&self) -> Option<Hook> {
        self.state.lock().unwrap().resolution.clone()
    }

    fn resolve(&self, hook: Hook) {
        let mut state = self.state.lock().unwrap();
        if state.resolution.is_some() {
            return;
        }
        state.resolution = Some(hook.clone());
        state.source = None;
        state.parent = None;
        let waiters = std::mem::take(&mut state.waiters);
        let wakers = std::mem::take(&mut state.wakers);
        drop(state);
        for waiter in waiters {
            waiter(&hook);
        }
        for waker in wakers {
            waker.wake();
        }
    }

    /// Drives this result until it resolves to something other than a
    /// pending local result.
    pub(crate) fn poll_resolved(self: &Arc<Self>, cx: &mut Context<'_>) -> Poll<Hook> {
        loop {
            let mut state = self.state.lock().unwrap();
            if let Some(resolution) = state.resolution.clone() {
                drop(state);
                return match resolution {
                    Hook::Pending(next) => next.poll_resolved(cx),
                    hook => Poll::Ready(hook),
                };
            }
            if !state.wakers.iter().any(|w| w.will_wake(cx.waker())) {
                state.wakers.push(cx.waker().clone());
            }
            // The source is application code, so poll it without the lock.
            if let Some(mut source) = state.source.take() {
                state.source_busy = true;
                drop(state);
                let poll = source.as_mut().poll(cx);
                let mut state = self.state.lock().unwrap();
                state.source_busy = false;
                if let Poll::Ready(hook) = poll {
                    drop(state);
                    self.resolve(hook);
                    continue;
                }
                state.source = Some(source);
                // Only this poller's waker reached the source. Pollers that
                // found it busy must re-poll, in case this one goes away.
                std::mem::take(&mut state.contenders)
                    .into_iter()
                    .for_each(Waker::wake);
                return Poll::Pending;
            }
            if state.source_busy {
                if !state.contenders.iter().any(|w| w.will_wake(cx.waker())) {
                    state.contenders.push(cx.waker().clone());
                }
                return Poll::Pending;
            }
            let parent = state.parent.clone();
            drop(state);
            // A parent's resolution runs this result's waiter, which
            // resolves it, before returning; so the loop sees it resolved.
            match parent {
                Some(parent) if parent.poll_resolved(cx).is_ready() => continue,
                _ => return Poll::Pending,
            }
        }
    }

    pub(crate) fn resolved(self: Arc<Self>) -> impl Future<Output = Hook> + Send {
        futures::future::poll_fn(move |cx| self.poll_resolved(cx))
    }
}

/// Replaces every promise inside `value` with its resolution.
pub(crate) async fn resolve_promises(mut value: Value) -> Result<Value> {
    resolve_in_place(&mut value).await?;
    Ok(value)
}

async fn resolve_all(mut items: Vec<Value>) -> Result<Vec<Value>> {
    for item in &mut items {
        resolve_in_place(item).await?;
    }
    Ok(items)
}

fn resolve_in_place(value: &mut Value) -> BoxFuture<'_, Result<()>> {
    async move {
        match value {
            Value::Ref(Ref::Promise(_)) => {
                let Value::Ref(Ref::Promise(promise)) = std::mem::replace(value, Value::Undefined)
                else {
                    unreachable!("matched a promise")
                };
                *value = promise.into_hook().take().await?;
                resolve_in_place(value).await?;
            }
            Value::Array(items) | Value::Set(js::Set(items)) => {
                for item in items.iter_mut().filter(|item| has_promise(item)) {
                    resolve_in_place(item).await?;
                }
            }
            Value::Object(fields) => {
                for field in fields.values_mut().filter(|field| has_promise(field)) {
                    resolve_in_place(field).await?;
                }
            }
            Value::Map(js::Map(entries)) => {
                for (k, v) in entries {
                    if has_promise(k) {
                        resolve_in_place(k).await?;
                    }
                    if has_promise(v) {
                        resolve_in_place(v).await?;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
    .boxed()
}

/// Whether `value` holds a promise that [`resolve_in_place`] replaces.
fn has_promise(value: &Value) -> bool {
    match value {
        Value::Ref(Ref::Promise(_)) => true,
        Value::Array(items) | Value::Set(js::Set(items)) => items.iter().any(has_promise),
        Value::Object(fields) => fields.values().any(has_promise),
        Value::Map(js::Map(entries)) => entries
            .iter()
            .any(|(k, v)| has_promise(k) || has_promise(v)),
        _ => false,
    }
}

impl Ref {
    pub(crate) fn hook(&self) -> Hook {
        match self {
            Ref::Stub(s) => s.hook.clone(),
            Ref::Promise(p) => p.hook().clone(),
            Ref::Writable(w) => w.hook.clone(),
            Ref::Readable(_) => Hook::error(Error::type_error(
                "Cannot call methods on a ReadableStream stub",
            )),
        }
    }
}

impl Stub {
    pub(crate) fn from_hook(hook: Hook) -> Stub {
        Stub { hook }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    use super::*;

    struct CountingWaker(AtomicUsize);

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn a_late_resolution_wakes_every_poller() {
        let (open, opened) = oneshot::channel::<()>();
        let Hook::Pending(pending) = Pending::spawn(async move {
            opened.await.unwrap();
            Hook::Payload(Arc::new(Value::Null))
        }) else {
            unreachable!()
        };
        let wakers: Vec<_> = (0..2)
            .map(|_| Arc::new(CountingWaker(AtomicUsize::new(0))))
            .collect();
        for waker in &wakers {
            let waker = Waker::from(waker.clone());
            assert!(
                pending
                    .poll_resolved(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }

        open.send(()).unwrap();
        let last = Waker::from(wakers[1].clone());
        assert!(
            pending
                .poll_resolved(&mut Context::from_waker(&last))
                .is_ready()
        );
        assert_eq!(wakers[0].0.load(Ordering::SeqCst), 1, "first poller woken");
    }

    #[test]
    fn a_poller_finding_the_source_busy_is_woken_to_take_over() {
        // The source polls its own result with a second waker, standing in
        // for another thread polling while the first poller holds the source.
        let slot: Arc<Mutex<Option<Arc<Pending>>>> = Arc::default();
        let second = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let source_slot = slot.clone();
        let source_waker = Waker::from(second.clone());
        let Hook::Pending(pending) = Pending::spawn(futures::future::poll_fn(move |_| {
            let pending = source_slot.lock().unwrap().clone().unwrap();
            let mut cx = Context::from_waker(&source_waker);
            assert!(pending.poll_resolved(&mut cx).is_pending());
            Poll::<Hook>::Pending
        })) else {
            unreachable!()
        };
        *slot.lock().unwrap() = Some(pending.clone());

        // The first poller then goes away without polling again.
        let first = Waker::from(Arc::new(CountingWaker(AtomicUsize::new(0))));
        assert!(
            pending
                .poll_resolved(&mut Context::from_waker(&first))
                .is_pending()
        );
        assert_eq!(second.0.load(Ordering::SeqCst), 1, "second poller woken");
    }
}
