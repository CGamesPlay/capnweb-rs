use std::str::FromStr;

use serde_json::Value as Json;

use crate::wire::{DecodeError, Expr};

/// A top-level protocol message. IDs are from the sender's perspective.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Message {
    /// Evaluate an expression as the sender's next import.
    Push(Expr),
    /// Request the resolution of an import.
    Pull(i64),
    /// Resolve an export.
    Resolve(i64, Expr),
    /// Reject an export.
    Reject(i64, Expr),
    /// Release an import that was introduced `refcount` times.
    Release { id: i64, refcount: u64 },
    /// Like `Push`, but implicitly pulled and released; not pipelinable.
    Stream(Expr),
    /// Create a pipe as the sender's next import.
    Pipe,
    /// Terminate the session with an error.
    Abort(Expr),
}

impl Message {
    /// Decodes a message from parsed JSON. Trailing elements beyond those a
    /// message type defines are ignored, as in JS.
    pub(crate) fn decode(json: Json) -> Result<Message, DecodeError> {
        let mut items = match json {
            Json::Array(items) => items,
            other => return Err(bad_message(&other)),
        };
        let tag = items
            .first()
            .and_then(Json::as_str)
            .unwrap_or("")
            .to_owned();
        let id = items.get(1).and_then(Json::as_i64);
        let refcount = items.get(2).and_then(Json::as_u64);
        let len = items.len();
        let mut operand = |i: usize| match items.get_mut(i) {
            Some(json) => Expr::decode(std::mem::take(json)),
            None => Err(DecodeError::new(format!(
                "{tag} message is missing an operand"
            ))),
        };
        let message = match (tag.as_str(), id, refcount) {
            ("pull", Some(id), _) => Message::Pull(id),
            ("pipe", _, _) => Message::Pipe,
            ("release", Some(id), Some(refcount)) => Message::Release { id, refcount },
            ("push", _, _) => Message::Push(operand(1)?),
            ("stream", _, _) => Message::Stream(operand(1)?),
            ("abort", _, _) if len == 1 => Message::Abort(Expr::Undefined),
            ("abort", _, _) => Message::Abort(operand(1)?),
            ("resolve", Some(id), _) => Message::Resolve(id, operand(2)?),
            ("reject", Some(id), _) => Message::Reject(id, operand(2)?),
            _ => return Err(bad_message(&Json::Array(items))),
        };
        Ok(message)
    }
}

fn bad_message(json: &Json) -> DecodeError {
    let text = json.to_string();
    DecodeError::new(format!("bad RPC message: {text:.200}"))
}

impl FromStr for Message {
    type Err = DecodeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let json = serde_json::from_str(s)
            .map_err(|e| DecodeError::new(format!("invalid JSON in message: {e}")))?;
        Message::decode(json)
    }
}

#[cfg(test)]
mod tests {
    // Unit tests for top-level message parsing. Message shapes follow the wire
    // spec (packages/docs/src/content/docs/reference/protocol.mdx) and the
    // message switch in src/rpc.ts (RpcSessionImpl.readLoop) of
    // https://github.com/cloudflare/capnweb at capnweb@0.13.1.
    use super::*;
    use crate::wire::{ImportRef, PathKey, WireRef};

    #[test]
    fn messages_parse() {
        for text in [
            r#"["push",["pipeline",0,["square"],[5]]]"#,
            r#"["pull",1]"#,
            r#"["resolve",-1,[["a",["export",-2]]]]"#,
            r#"["reject",-1,["error","TypeError","bad"]]"#,
            r#"["release",3,2]"#,
            r#"["stream",["pipeline",4,["write"],["chunk"]]]"#,
            r#"["pipe"]"#,
            r#"["abort",["error","Error","gone"]]"#,
        ] {
            text.parse::<Message>()
                .unwrap_or_else(|e| panic!("{text}: {e}"));
        }

        let push: Message = r#"["push",["pipeline",0,["square"],[5]]]"#.parse().unwrap();
        assert_eq!(
            push,
            Message::Push(Expr::Ref(WireRef::Pipeline(ImportRef {
                id: 0,
                path: Some(vec![PathKey::Name("square".into())]),
                args: Some(vec![Expr::Number(5.0)]),
            })))
        );
    }

    #[test]
    fn extra_trailing_elements_are_ignored_like_js() {
        let message: Message = r#"["release",3,2,"future"]"#.parse().unwrap();
        assert_eq!(message, Message::Release { id: 3, refcount: 2 });
    }

    #[test]
    fn abort_without_a_reason_is_undefined_like_js() {
        let message: Message = r#"["abort"]"#.parse().unwrap();
        assert_eq!(message, Message::Abort(Expr::Undefined));
    }

    #[test]
    fn malformed_messages_are_rejected() {
        for text in [
            "not json",
            r#"{"push":1}"#,
            r#"[]"#,
            r#"["bogus",1]"#,
            r#"["push"]"#,
            r#"["pull","1"]"#,
            r#"["resolve",1]"#,
            r#"["release",1]"#,
            r#"["release",1,-1]"#,
            r#"["push",["nope"]]"#,
        ] {
            assert!(
                text.parse::<Message>().is_err(),
                "{text} should be rejected"
            );
        }
    }
}
