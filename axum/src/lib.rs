//! A Cap'n Web RPC endpoint for axum, serving HTTP batch and WebSocket
//! sessions.

use std::pin::pin;

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequest, FromRequestParts, Request};
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use cgamesplay_capnweb::{Error, ErrorKind, Session, Stub};
use futures::future::{self, Either};
use futures::{FutureExt, SinkExt, StreamExt};

/// Serves one RPC session offering `main`.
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
    let upgrade = request.headers().get(header::UPGRADE);
    if upgrade.is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket")) {
        let (mut parts, _) = request.into_parts();
        return match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
            Ok(upgrade) => upgrade.on_upgrade(move |socket| websocket(socket, main)),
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
async fn websocket(socket: WebSocket, main: Stub) {
    let (session, _) = Session::new(Some(main));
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
            Err(_) => Some(Err(connection_failed())),
        })
    });
    let sink = (&mut outgoing)
        .sink_map_err(|_| connection_failed())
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

fn connection_failed() -> Box<Error> {
    Box::new(Error::new("Error", "WebSocket connection failed.").with_kind(ErrorKind::Disconnected))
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
