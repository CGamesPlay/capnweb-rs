//! Typed promises, for code generated from an API's declaration.
//!
//! A [`Promise<T>`] wraps a [`crate::Promise`] and gives it a result type:
//! awaiting it decodes the result as `T`. Its [`pipeline`](Promise::pipeline) is the pipelined form of `T`:
//! calls and field reads on it are sent before the result is known.

use std::fmt;
use std::future::IntoFuture;
use std::marker::PhantomData;

use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use serde::de::DeserializeOwned;
use serde::de::Visitor;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::Result;
use crate::convert::MAYBE_UNDEFINED;
use crate::js::{self, BigInt, Bytes, RegExp, Request, Response};
use crate::stream::{ReadableStream, WritableStream};
use crate::stub::{Promise as UntypedPromise, Stub};
use crate::value::{Error, Value};

/// A type with a pipelined form.
pub trait Pipelined: DeserializeOwned + Send + 'static {
    /// The pipelined form, built over a promise of a `Self`: `()` if it
    /// offers nothing to pipeline on.
    type Pipeline: FromPromise;
}

/// A pipelined form, built over an unresolved promise.
pub trait FromPromise {
    /// Wraps `promise`, which resolves to the pipelined type.
    fn from_promise(promise: UntypedPromise) -> Self;
}

/// The pipeline of a type that offers nothing to pipeline on.
impl FromPromise for () {
    fn from_promise(_: UntypedPromise) {}
}

/// The eventual result of a call or property read, decoded as `T`.
///
/// Awaiting it yields the result. Serializing it, as when it is passed as an
/// argument, passes the promise itself.
pub struct Promise<T: Pipelined> {
    /// The pipelined form of the result.
    pub pipeline: T::Pipeline,
    promise: UntypedPromise,
    result: PhantomData<fn() -> T>,
}

impl<T: Pipelined> Promise<T> {
    /// Types `promise` as resolving to a `T`.
    pub fn from_promise(promise: UntypedPromise) -> Promise<T> {
        Promise {
            pipeline: T::Pipeline::from_promise(promise.clone()),
            promise,
            result: PhantomData,
        }
    }

    /// The untyped promise.
    pub fn into_promise(self) -> UntypedPromise {
        self.promise
    }
}

impl<T: Mappable> Promise<T> {
    /// Transforms the result where it is, without fetching it, as
    /// [`crate::Promise::map`] does: `f` gets each element of an array, nothing for
    /// a `None`, and otherwise the result itself.
    ///
    /// `f` runs once, now, on a placeholder for its input. Calls it makes
    /// are recorded and replayed where the result lives, so it must have no
    /// other effects.
    pub fn map<R: MapOutput>(
        &self,
        f: impl FnOnce(Promise<T::Item>) -> R,
    ) -> Promise<T::Mapped<R::Output>> {
        Promise::from_promise(self.promise.map(|input| f(Promise::from_promise(input))))
    }
}

/// A type that [`Promise::map`] can be called on.
///
/// `Item` is what the callback receives, and `Mapped<R>` is the overall
/// result when the callback returns an `R`. For a `Vec<T>`, the callback
/// gets each element and the result is a `Vec<R>`. For an `Option<T>`, the
/// callback isn't called on `None`. For any other type, the callback gets
/// the whole value and the result is an `R`.
pub trait Mappable: Pipelined {
    /// What the mapper function is applied to.
    type Item: Pipelined;
    /// The result of mapping with a function returning `R`.
    type Mapped<R: Pipelined>: Pipelined;
}

/// A value that a [`Promise::map`] callback can return.
///
/// It is either data or a [`Promise`]. `Output` is the type that each
/// mapped item becomes.
pub trait MapOutput: Serialize {
    /// What the result of the mapper decodes as.
    type Output: Pipelined;
}

impl<U: Pipelined> MapOutput for Promise<U> {
    type Output = U;
}

macro_rules! tuples {
    ($($name:ident)*) => {
        impl<$($name: Pipelined),*> Pipelined for ($($name,)*) {
            type Pipeline = ();
        }

        impl<$($name: Pipelined),*> Mappable for ($($name,)*) {
            type Item = Self;
            type Mapped<R: Pipelined> = R;
        }

        /// Each element is a promise or data.
        impl<$($name: MapOutput),*> MapOutput for ($($name,)*) {
            type Output = ($($name::Output,)*);
        }
    };
}

tuples!(A);
tuples!(A B);
tuples!(A B C);
tuples!(A B C D);
tuples!(A B C D E);
tuples!(A B C D E F);
tuples!(A B C D E F G);
tuples!(A B C D E F G H);

impl<T: Pipelined> Clone for Promise<T>
where
    T::Pipeline: Clone,
{
    fn clone(&self) -> Promise<T> {
        Promise {
            pipeline: self.pipeline.clone(),
            promise: self.promise.clone(),
            result: PhantomData,
        }
    }
}

impl<T: Pipelined> IntoFuture for Promise<T> {
    type Output = Result<T>;
    type IntoFuture = BoxFuture<'static, Result<T>>;

    fn into_future(self) -> Self::IntoFuture {
        let promise = self.promise;
        async move { crate::convert::from_value(promise.await?) }.boxed()
    }
}

impl<T: Pipelined> Serialize for Promise<T> {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        self.promise.serialize(s)
    }
}

impl<T: Pipelined> fmt::Debug for Promise<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Promise").field(&self.promise).finish()
    }
}

/// A value that can be passed for a parameter the API declares as `T`.
///
/// It is either a `T` or a [`Promise<T>`], which passes the eventual result
/// without waiting for it. A `&str` can also be passed for a `String`.
pub trait Arg<T>: Serialize {}

impl<T: Pipelined + Serialize> Arg<T> for T {}
impl<T: Pipelined> Arg<T> for Promise<T> {}
impl Arg<String> for &str {}

/// Implements the traits for data with nothing to pipeline on, which `map`
/// applies to once.
macro_rules! plain {
    ($($({$($p:ident),*})? $ty:ty),* $(,)?) => {
        $(impl$(<$($p: Pipelined),*>)? Pipelined for $ty {
            type Pipeline = ();
        }

        impl$(<$($p: Pipelined),*>)? Mappable for $ty {
            type Item = Self;
            type Mapped<R: Pipelined> = R;
        }

        impl$(<$($p: Pipelined + Serialize),*>)? MapOutput for $ty {
            type Output = Self;
        })*
    };
}

plain!(
    (),
    bool,
    f64,
    String,
    Bytes,
    BigInt,
    RegExp,
    js::Date,
    js::Url,
    js::Headers,
    js::Blob,
    Request,
    Response,
    Error,
    Value,
    Stub,
    UntypedPromise,
    ReadableStream,
    WritableStream,
    {T} IndexMap<String, T>,
    {K, V} js::Map<K, V>,
    {T} js::Set<T>,
    {T} MaybeUndefined<T>,
);

impl<T: Pipelined + Serialize> MapOutput for Option<T> {
    type Output = Self;
}

impl<T: Pipelined> Pipelined for Option<T> {
    type Pipeline = ();
}

/// A `None` is not mapped.
impl<T: Mappable> Mappable for Option<T> {
    type Item = T::Item;
    type Mapped<R: Pipelined> = Option<T::Mapped<R>>;
}

impl<T: Pipelined + Serialize> MapOutput for Vec<T> {
    type Output = Self;
}

impl<T: Pipelined> Pipelined for Vec<T> {
    type Pipeline = ();
}

/// Each element is mapped.
impl<T: Pipelined> Mappable for Vec<T> {
    type Item = T;
    type Mapped<R: Pipelined> = Vec<R>;
}

/// Used to encode values that may be `undefined` in Javascript.
///
/// This type is used to express optional object fields and optional parameters.
///
/// | Typescript | Rust |
/// | -- | -- |
/// | `T \| undefined` | `MaybeUndefined<T>` |
/// | `T \| null` | `Option<T>` |
/// | `T \| undefined \| null` | `MaybeUndefined<Option<T>>` |
///
/// ```
/// use cgamesplay_capnweb::typed::MaybeUndefined;
/// use cgamesplay_capnweb::{IndexMap, Value, from_value};
/// use serde::Deserialize;
///
/// // Typescript:
/// // interface Patch { name?: string | null }
/// #[derive(Deserialize)]
/// struct Patch {
///     #[serde(default)]
///     name: MaybeUndefined<Option<String>>,
/// }
///
/// // {} -> Undefined
/// let patch: Patch = from_value(Value::Object(IndexMap::new())).unwrap();
/// assert_eq!(patch.name, MaybeUndefined::Undefined);
///
/// // { name: null } -> Value(None)
/// let fields = [("name".into(), Value::Null)].into();
/// let patch: Patch = from_value(Value::Object(fields)).unwrap();
/// assert_eq!(patch.name, MaybeUndefined::Value(None));
///
/// // { name: "Ada" } -> Value(Some("Ada"))
/// let fields = [("name".into(), Value::String("Ada".into()))].into();
/// let patch: Patch = from_value(Value::Object(fields)).unwrap();
/// assert_eq!(patch.name, MaybeUndefined::Value(Some("Ada".into())));
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum MaybeUndefined<T> {
    Value(T),
    #[default]
    Undefined,
}

impl<T> From<Option<T>> for MaybeUndefined<T> {
    fn from(value: Option<T>) -> Self {
        match value {
            Some(value) => MaybeUndefined::Value(value),
            None => MaybeUndefined::Undefined,
        }
    }
}

impl<T> From<MaybeUndefined<T>> for Option<T> {
    fn from(value: MaybeUndefined<T>) -> Self {
        match value {
            MaybeUndefined::Value(value) => Some(value),
            MaybeUndefined::Undefined => None,
        }
    }
}

impl<T: Serialize> Serialize for MaybeUndefined<T> {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            MaybeUndefined::Value(value) => value.serialize(s),
            MaybeUndefined::Undefined => s.serialize_unit(),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for MaybeUndefined<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        d.deserialize_newtype_struct(MAYBE_UNDEFINED, MaybeUndefinedVisitor(PhantomData))
    }
}

/// Reads `()` as `Undefined` and a newtype struct as `Value`, which is how
/// capnweb's deserializer announces `undefined` and anything
/// else under the name [`MAYBE_UNDEFINED`].
struct MaybeUndefinedVisitor<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for MaybeUndefinedVisitor<T> {
    type Value = MaybeUndefined<T>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a value or undefined")
    }
    fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
        Ok(MaybeUndefined::Undefined)
    }
    fn visit_newtype_struct<D: Deserializer<'de>>(
        self,
        d: D,
    ) -> std::result::Result<Self::Value, D::Error> {
        T::deserialize(d).map(MaybeUndefined::Value)
    }
}

#[cfg(test)]
mod tests {
    use super::MaybeUndefined;
    use crate::{Value, from_value, to_value};

    #[test]
    fn maybe_undefined_keeps_undefined_distinct_from_null() {
        let cases: [(MaybeUndefined<Option<f64>>, Value); 3] = [
            (MaybeUndefined::Undefined, Value::Undefined),
            (MaybeUndefined::Value(None), Value::Null),
            (MaybeUndefined::Value(Some(1.0)), Value::Number(1.0)),
        ];
        for (typed, value) in cases {
            assert_eq!(to_value(&typed).unwrap(), value);
            assert_eq!(
                from_value::<MaybeUndefined<Option<f64>>>(value).unwrap(),
                typed
            );
        }
    }
}
