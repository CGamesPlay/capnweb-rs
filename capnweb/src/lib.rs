#![doc = include_str!("../README.md")]

mod encode;
mod fetch;
mod flow;
mod hook;
pub mod io;
pub mod js;
mod map;
mod message;
mod record;
mod session;
mod stream;
mod stub;
mod typed;
mod value;
mod wire;

pub use indexmap::IndexMap;
pub use session::Session;
pub use stream::{Clock, ReadableStream, WritableStream, pipe};
pub use stub::{IntoArgs, Promise, Ref, Stub, Target};
pub use typed::{from_args, from_value, to_value};
pub use value::{Error, ErrorKind, Value};
pub use wire::PathKey;

/// The result of an RPC operation.
///
/// Errors are boxed to keep results small.
pub type Result<T, E = Box<Error>> = std::result::Result<T, E>;
