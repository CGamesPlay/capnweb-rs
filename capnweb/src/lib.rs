#![doc = include_str!("../README.md")]

mod convert;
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
pub mod typed;
mod value;
mod wire;

pub use convert::{from_args, from_value, to_value};
pub use indexmap::IndexMap;
pub use session::Session;
pub use stream::{Clock, ReadableStream, WritableStream, pipe};
pub use stub::{IntoArgs, Promise, Ref, Stub, Target};
pub use value::{Error, ErrorKind, Value};
pub use wire::PathKey;

/// The result of an RPC operation.
///
/// Errors are boxed to keep results small.
pub type Result<T, E = Box<Error>> = std::result::Result<T, E>;

/// Entry points for the interop tests, which compare this crate's codec with
/// the JS library's. Not part of the public API.
#[doc(hidden)]
pub mod __interop {
    use serde_json::Value as Json;

    use crate::Value;
    use crate::encode::Encoder;
    use crate::wire::Expr;

    /// Decodes an expression and encodes it again.
    pub fn reencode(json: Json) -> Result<Json, String> {
        let expr = Expr::decode(json).map_err(|e| e.to_string())?;
        Ok(serde_json::from_str(&expr.to_text()).expect("the encoder writes JSON"))
    }

    /// Encodes a value that contains no references.
    pub fn encode_plain(value: &Value) -> Json {
        let mut e = Encoder::plain();
        e.value(value);
        serde_json::from_str(&e.finish()).expect("the encoder writes JSON")
    }
}
