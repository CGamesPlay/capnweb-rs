use std::fmt;
use std::future::{Future, IntoFuture};
use std::sync::Arc;

use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;

use crate::Result;
use crate::encode::{Encoded, Encoder};
use crate::hook::{Hook, Op, resolve_promises};
use crate::record;
use crate::stream::{ReadableStream, WritableStream};
use crate::value::{Error, Value};
use crate::wire::PathKey;

/// An application object that can be called over RPC.
///
/// Implementations usually write the methods as `async fn`.
///
/// The object is dropped once no stub, local or remote, refers to it.
pub trait Target: Send + Sync + 'static {
    /// Calls the method `method`. Unknown methods should reject with
    /// [`Error::no_such_method`].
    fn call(&self, method: &str, args: Vec<Value>) -> impl Future<Output = Result<Value>> + Send;

    /// Reads the property `property`. The default has no properties.
    fn get(&self, property: &str) -> impl Future<Output = Result<Value>> + Send {
        let _ = property;
        async { Ok(Value::Undefined) }
    }

    /// Calls the object itself, as a function. The default is not callable.
    fn apply(&self, args: Vec<Value>) -> impl Future<Output = Result<Value>> + Send {
        let _ = args;
        async { Err(Error::type_error("RPC target is not a function.").into()) }
    }
}

/// Shares one object between several stubs.
impl<T: Target> Target for Arc<T> {
    fn call(&self, method: &str, args: Vec<Value>) -> impl Future<Output = Result<Value>> + Send {
        (**self).call(method, args)
    }

    fn get(&self, property: &str) -> impl Future<Output = Result<Value>> + Send {
        (**self).get(property)
    }

    fn apply(&self, args: Vec<Value>) -> impl Future<Output = Result<Value>> + Send {
        (**self).apply(args)
    }
}

/// [`Target`] with its futures boxed, so that targets can be stored as trait
/// objects.
pub(crate) trait DynTarget: Send + Sync + 'static {
    fn call<'a>(&'a self, method: &'a str, args: Vec<Value>) -> BoxFuture<'a, Result<Value>>;
    fn get<'a>(&'a self, property: &'a str) -> BoxFuture<'a, Result<Value>>;
    fn apply(&self, args: Vec<Value>) -> BoxFuture<'_, Result<Value>>;
}

impl<T: Target> DynTarget for T {
    fn call<'a>(&'a self, method: &'a str, args: Vec<Value>) -> BoxFuture<'a, Result<Value>> {
        Target::call(self, method, args).boxed()
    }

    fn get<'a>(&'a self, property: &'a str) -> BoxFuture<'a, Result<Value>> {
        Target::get(self, property).boxed()
    }

    fn apply(&self, args: Vec<Value>) -> BoxFuture<'_, Result<Value>> {
        Target::apply(self, args).boxed()
    }
}

/// The arguments of an outgoing call.
///
/// Implemented for tuples of [`Serialize`](serde::Serialize) values, with
/// `()` for no arguments, and for a slice or `Vec` of [`Value`]s when the
/// number of arguments isn't known at compile time.
pub trait IntoArgs {
    /// Writes each argument, comma-separated.
    #[doc(hidden)]
    #[allow(private_interfaces)]
    fn encode_args(&self, e: &mut Encoder<'_>);

    #[doc(hidden)]
    fn into_values(self) -> Result<Vec<Value>>;
}

impl IntoArgs for &[Value] {
    #[allow(private_interfaces)]
    fn encode_args(&self, e: &mut Encoder<'_>) {
        e.items(self, Encoder::value);
    }

    fn into_values(self) -> Result<Vec<Value>> {
        Ok(self.to_vec())
    }
}

impl IntoArgs for Vec<Value> {
    #[allow(private_interfaces)]
    fn encode_args(&self, e: &mut Encoder<'_>) {
        e.items(self, Encoder::value);
    }

    fn into_values(self) -> Result<Vec<Value>> {
        Ok(self)
    }
}

macro_rules! tuple_args {
    ($($name:ident)*) => {
        impl<$($name: serde::Serialize),*> IntoArgs for ($($name,)*) {
            #[allow(non_snake_case, private_interfaces, unused)]
            fn encode_args(&self, e: &mut Encoder<'_>) {
                let ($($name,)*) = self;
                let mut separator = "";
                $(
                    e.raw(separator);
                    separator = ",";
                    e.serialize($name);
                )*
            }

            #[allow(non_snake_case)]
            fn into_values(self) -> Result<Vec<Value>> {
                let ($($name,)*) = self;
                Ok(vec![$(crate::convert::to_value(&$name)?),*])
            }
        }
    };
}
tuple_args!();
tuple_args!(A);
tuple_args!(A B);
tuple_args!(A B C);
tuple_args!(A B C D);
tuple_args!(A B C D E);
tuple_args!(A B C D E F);
tuple_args!(A B C D E F G);
tuple_args!(A B C D E F G H);

/// A reference inside an application [`Value`].
#[derive(Debug, Clone, PartialEq)]
pub enum Ref {
    Stub(Stub),
    Promise(Promise),
    Writable(WritableStream),
    Readable(ReadableStream),
}

/// A reference to an object, local or remote.
///
/// Cloning a stub duplicates the reference; the object is released once
/// every clone is dropped.
#[derive(Clone)]
pub struct Stub {
    pub(crate) hook: Hook,
}

impl Stub {
    /// Wraps a local object.
    pub fn new(target: impl Target) -> Stub {
        Stub::from_hook(Hook::Target(Arc::new(target)))
    }

    /// Wraps a function, which peers call as `stub(args)`.
    pub fn from_fn<F, Fut>(f: F) -> Stub
    where
        F: Fn(Vec<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        Stub::new(FnTarget(f))
    }

    /// Calls `method` on the object.
    ///
    /// A call to a local object runs only once the returned promise is
    /// polled.
    pub fn call(&self, method: &str, args: impl IntoArgs) -> Promise {
        call(&self.hook, vec![PathKey::Name(method.into())], args)
    }

    /// Reads a property of the object.
    pub fn get(&self, key: impl Into<PathKey>) -> Promise {
        Promise::from_hook(record::apply(&self.hook, vec![key.into()], Op::Get))
    }

    /// Calls the object itself, as a function.
    pub fn apply(&self, args: impl IntoArgs) -> Promise {
        call(&self.hook, Vec::new(), args)
    }

    /// Applies `mapper` to the object; see [`Promise::map`].
    pub fn map<V: serde::Serialize>(&self, mapper: impl FnOnce(Promise) -> V) -> Promise {
        Promise::from_hook(record::map(&self.hook, mapper))
    }

    /// Completes with the error if the object becomes unusable, for example
    /// because its session was aborted. Never completes otherwise.
    pub fn on_broken(&self) -> impl Future<Output = Box<Error>> + Send + 'static {
        on_broken(&self.hook)
    }
}

impl fmt::Debug for Stub {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Stub({:#x})", self.hook.identity())
    }
}

/// Stubs are equal when they refer to the same object through the same
/// reference.
impl PartialEq for Stub {
    fn eq(&self, other: &Stub) -> bool {
        self.hook.identity() == other.hook.identity()
    }
}

/// The eventual result of a call or property read.
///
/// Awaiting it yields the result, with any promises inside it resolved.
/// Calls on it are pipelined: they are sent before the result is known.
/// Cloning a promise duplicates the reference.
#[derive(Clone)]
pub struct Promise {
    hook: Hook,
}

impl Promise {
    pub(crate) fn from_hook(hook: Hook) -> Promise {
        Promise { hook }
    }

    pub(crate) fn hook(&self) -> &Hook {
        &self.hook
    }

    pub(crate) fn into_hook(self) -> Hook {
        self.hook
    }

    /// Calls `method` on the result.
    ///
    /// A call to a local object runs only once the returned promise is
    /// polled.
    pub fn call(&self, method: &str, args: impl IntoArgs) -> Promise {
        call(&self.hook, vec![PathKey::Name(method.into())], args)
    }

    /// Reads a property of the result.
    pub fn get(&self, key: impl Into<PathKey>) -> Promise {
        Promise::from_hook(record::apply(&self.hook, vec![key.into()], Op::Get))
    }

    /// Calls the result, as a function.
    pub fn apply(&self, args: impl IntoArgs) -> Promise {
        call(&self.hook, Vec::new(), args)
    }

    /// Transforms the result where it is, without fetching it: to each
    /// element of an array, not at all to null or undefined, and otherwise
    /// once.
    ///
    /// `mapper` runs once, now, on a placeholder for the input. Every call
    /// it makes on any stub or promise is recorded rather than made, and the
    /// recording is replayed where the result lives. The mapper must have no
    /// other effects: it runs once, not once per element. When the result is
    /// local, a recorded call runs only if its result is used, since local
    /// calls run when polled.
    pub fn map<V: serde::Serialize>(&self, mapper: impl FnOnce(Promise) -> V) -> Promise {
        Promise::from_hook(record::map(&self.hook, mapper))
    }

    /// Completes with the error if the promise rejects or its session is
    /// aborted. Never completes otherwise.
    pub fn on_broken(&self) -> impl Future<Output = Box<Error>> + Send + 'static {
        on_broken(&self.hook)
    }
}

impl IntoFuture for Promise {
    type Output = Result<Value>;
    type IntoFuture = BoxFuture<'static, Result<Value>>;

    fn into_future(self) -> Self::IntoFuture {
        async move { resolve_promises(self.hook.take().await?).await }.boxed()
    }
}

impl fmt::Debug for Promise {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Promise({:#x})", self.hook.identity())
    }
}

impl PartialEq for Promise {
    fn eq(&self, other: &Promise) -> bool {
        self.hook.identity() == other.hook.identity()
    }
}

/// Calls the function at `path` on `hook`, unless `args` holds a promise
/// where its result cannot be substituted.
fn call(hook: &Hook, path: Vec<PathKey>, args: impl IntoArgs) -> Promise {
    let args = if !record::recording() && hook.sends_calls(&path) {
        Args::encode(&args).map_err(|message| Box::new(Error::type_error(message)))
    } else {
        args.into_values().and_then(
            |args| match args.iter().find_map(|arg| arg.misplaced(false)) {
                Some(message) => Err(Box::new(Error::type_error(message))),
                None => Ok(Args::Values(args)),
            },
        )
    };
    let hook = match args {
        Ok(args) => record::apply(hook, path, Op::Call(args)),
        Err(error) => Hook::error(*error),
    };
    Promise::from_hook(hook)
}

/// The arguments of a call: written for a peer, or values for a local
/// object.
pub(crate) enum Args {
    Encoded(Encoded),
    Values(Vec<Value>),
}

impl Args {
    /// Writes `args` for a peer, or says why they cannot be sent.
    fn encode(args: &impl IntoArgs) -> Result<Args, std::borrow::Cow<'static, str>> {
        let mut e = Encoder::deferred();
        e.raw("[");
        args.encode_args(&mut e);
        e.raw("]");
        let encoded = e.into_encoded()?;
        if let Some(message) = encoded.misplaced_for_peer {
            return Err(message.into());
        }
        Ok(Args::Encoded(encoded))
    }

    pub(crate) fn into_values(self) -> Result<Vec<Value>> {
        match self {
            Args::Encoded(encoded) => encoded
                .into_values()
                .map_err(|e| Box::new(Error::type_error(e.to_string()))),
            Args::Values(values) => Ok(values),
        }
    }
}

fn on_broken(hook: &Hook) -> impl Future<Output = Box<Error>> + Send + 'static {
    let (sender, receiver) = oneshot::channel();
    hook.on_broken(sender);
    async move {
        match receiver.await {
            Ok(error) => error,
            Err(oneshot::Canceled) => futures::future::pending().await,
        }
    }
}

struct FnTarget<F>(F);

impl<F, Fut> Target for FnTarget<F>
where
    F: Fn(Vec<Value>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value>> + Send + 'static,
{
    async fn call(&self, method: &str, _args: Vec<Value>) -> Result<Value> {
        Err(Error::no_such_method(method).into())
    }

    fn apply(&self, args: Vec<Value>) -> impl Future<Output = Result<Value>> + Send {
        (self.0)(args)
    }
}

impl From<&str> for PathKey {
    fn from(name: &str) -> PathKey {
        PathKey::Name(name.into())
    }
}

impl From<String> for PathKey {
    fn from(name: String) -> PathKey {
        PathKey::Name(name)
    }
}

impl From<i64> for PathKey {
    fn from(index: i64) -> PathKey {
        PathKey::Index(index)
    }
}

impl From<Stub> for Value {
    fn from(stub: Stub) -> Value {
        Value::Ref(Ref::Stub(stub))
    }
}

impl From<Promise> for Value {
    fn from(promise: Promise) -> Value {
        Value::Ref(Ref::Promise(promise))
    }
}

impl From<WritableStream> for Value {
    fn from(stream: WritableStream) -> Value {
        Value::Ref(Ref::Writable(stream))
    }
}

impl From<ReadableStream> for Value {
    fn from(stream: ReadableStream) -> Value {
        Value::Ref(Ref::Readable(stream))
    }
}
