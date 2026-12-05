//! A Cap'n Web RPC endpoint for axum, serving HTTP batch and WebSocket
//! sessions.

use std::pin::pin;
use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequest, FromRequestParts, Request};
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use cgamesplay_capnweb::{Error, ErrorKind, Session, Stub};
use futures::future::{self, Either};
use futures::{FutureExt, SinkExt, StreamExt};

use crate::keepalive::{Failure, Keepalive};

mod keepalive;

/// Serves one RPC session offering `main`, with default [`Options`].
///
/// A WebSocket upgrade request (over HTTP/1.1) starts a WebSocket session,
/// a POST request is an HTTP batch, and other requests are refused. Batch
/// bodies are subject to axum's request body limit.
///
/// RPC traffic is many small messages, so the listener should disable
/// Nagle's algorithm, as browsers and Node do; otherwise delayed ACKs can
/// stall each round trip:
///
/// ```no_run
/// # async fn serve(app: axum::Router) -> std::io::Result<()> {
/// use axum::serve::ListenerExt;
///
/// let listener = tokio::net::TcpListener::bind("127.0.0.1:8080")
///     .await?
///     .tap_io(|tcp| {
///         let _ = tcp.set_nodelay(true);
///     });
/// axum::serve(listener, app).await
/// # }
/// ```
pub async fn handle(request: Request, main: Stub) -> Response {
    handle_with(request, main, Options::default()).await
}

/// Settings for [`handle_with`].
#[derive(Clone, Debug, Default)]
pub struct Options {
    keepalive: Option<(Duration, Duration)>,
}

impl Options {
    /// Pings a WebSocket client after `interval` without hearing from it,
    /// and ends the session if it is still silent `timeout` later. This
    /// releases the objects of a client whose connection died without
    /// closing, which would otherwise be held until the next send fails,
    /// if ever. Off by default.
    ///
    /// Frames are not read while a send waits on a full socket, so a send
    /// blocked for `interval + timeout` also ends the session, even if the
    /// peer is alive but slow.
    ///
    /// # Panics
    ///
    /// Panics if either duration is zero.
    pub fn keepalive(mut self, interval: Duration, timeout: Duration) -> Self {
        assert!(
            !interval.is_zero() && !timeout.is_zero(),
            "keepalive durations must be nonzero"
        );
        self.keepalive = Some((interval, timeout));
        self
    }
}

/// Serves one RPC session offering `main`, like [`handle`], with `options`.
pub async fn handle_with(request: Request, main: Stub, options: Options) -> Response {
    let upgrade = request.headers().get(header::UPGRADE);
    if upgrade.is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket")) {
        let (mut parts, _) = request.into_parts();
        return match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
            Ok(upgrade) => upgrade.on_upgrade(move |socket| websocket(socket, main, options)),
            Err(rejection) => rejection.into_response(),
        };
    }
    if request.method() != Method::POST {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            "This endpoint only accepts POST requests.",
        )
            .into_response();
    }
    match String::from_request(request, &()).await {
        Ok(body) => batch(&body, main).await.into_response(),
        Err(rejection) => rejection.into_response(),
    }
}

/// Runs a session that receives the messages in `body`, one per line, and
/// returns the messages it sends in reply once it has answered everything
/// the client asked for.
async fn batch(body: &str, main: Stub) -> String {
    let (mut session, _) = Session::new(Some(main));
    if !body.is_empty() {
        for message in body.split('\n') {
            if session.receive(message).is_err() {
                break;
            }
        }
    }
    let mut drained = pin!(session.drain());
    let mut replies = Vec::new();
    loop {
        match future::select(drained.as_mut(), session.next()).await {
            Either::Left(_) => break,
            Either::Right((Some(message), _)) => replies.push(message),
            Either::Right((None, _)) => break,
        }
    }
    while let Some(Some(message)) = session.next().now_or_never() {
        replies.push(message);
    }
    replies.join("\n")
}

/// Runs a session over `socket` until it ends, then closes the socket with
/// the reason.
async fn websocket(socket: WebSocket, main: Stub, options: Options) {
    let (session, _) = Session::new(Some(main));
    let socket = Keepalive::new(socket, Message::Ping(Default::default()), options.keepalive);
    let (mut outgoing, incoming) = socket.split();
    let incoming = incoming.filter_map(|message| {
        future::ready(match message {
            Ok(Message::Text(text)) => Some(Ok(text.as_str().to_owned())),
            Ok(Message::Binary(_)) => Some(Err(Box::new(Error::type_error(
                "Received unexpected message type from WebSocket.",
            )))),
            Ok(Message::Close(frame)) => {
                let (code, reason) =
                    frame.map_or((1005, String::new()), |f| (f.code, f.reason.to_string()));
                Some(Err(Box::new(
                    Error::new("Error", format!("Peer closed WebSocket: {code} {reason}"))
                        .with_kind(ErrorKind::Disconnected),
                )))
            }
            Ok(Message::Ping(_) | Message::Pong(_)) => None,
            Err(failure) => Some(Err(failed(failure))),
        })
    });
    let sink = (&mut outgoing)
        .sink_map_err(failed)
        .with(|message: String| future::ok(Message::text(message)));
    let reason = session.run(incoming, sink).await;
    let frame = CloseFrame {
        code: 3000,
        reason: close_reason(&reason.message).into(),
    };
    let _ = outgoing.send(Message::Close(Some(frame))).await;
}

/// `message`, cut to fit in a close frame, as JS does.
fn close_reason(message: &str) -> &str {
    const MAX_BYTES: usize = 125 - 2;
    let mut end = message.len().min(MAX_BYTES);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    &message[..end]
}

/// The reason a session ends when its socket fails.
fn failed(failure: Failure<axum::Error>) -> Box<Error> {
    let message = match failure {
        Failure::Socket(_) => "WebSocket connection failed.",
        Failure::TimedOut => "WebSocket keepalive timed out",
    };
    Box::new(Error::new("Error", message).with_kind(ErrorKind::Disconnected))
}

#[cfg(test)]
mod tests {
    use super::close_reason;

    #[test]
    fn close_reasons_are_cut_between_characters() {
        let message = "\u{e9}".repeat(70);
        assert_eq!(close_reason(&message), "\u{e9}".repeat(61));
        assert_eq!(close_reason("short"), "short");
    }
}
