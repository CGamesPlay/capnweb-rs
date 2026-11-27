//! A Cap'n Web RPC WebSocket client, using tokio-tungstenite.

use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};

use cgamesplay_capnweb::{Error, ErrorKind, Session, Stub};
use futures::future;
use futures::{SinkExt, StreamExt};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{self, Message};

/// Opens a WebSocket RPC session.
///
/// Connects to the endpoint `request`, offering `main` to the server.
/// Returns a stub on the server's main object, and the connection, which
/// runs on a tokio task until it ends or is dropped.
///
/// When the connection ends, pending calls fail with an [`Error`] whose
/// message is the [`ConnectionError`]'s text. If the WebSocket failed or
/// the peer closed it, the error's kind is [`ErrorKind::Disconnected`].
///
/// # Panics
///
/// Panics if called outside a tokio runtime.
pub async fn connect(
    request: impl IntoClientRequest + Unpin,
    main: Option<Stub>,
) -> Result<(Stub, Connection), ConnectionError> {
    // Disable Nagle's algorithm, as browsers do: RPC traffic is many small
    // messages, which it would delay.
    let (socket, _) = tokio_tungstenite::connect_async_with_config(request, None, true)
        .await
        .map_err(ConnectionError::WebSocket)?;
    let (session, stub) = Session::new(main);
    let reason = Arc::new(OnceLock::new());
    // Dropped when the task ends, including by panicking.
    let (ended, ended_rx) = watch::channel(());
    // The first transport failure. It is the reason the connection ended
    // only if the session ended with it, rather than ending first and then
    // failing to send its abort.
    let failure = Arc::new(Mutex::new(None::<ConnectionError>));
    let fail = {
        let failure = failure.clone();
        move |error: ConnectionError| {
            let reason =
                Box::new(Error::new("Error", error.to_string()).with_kind(ErrorKind::Disconnected));
            failure.lock().unwrap().get_or_insert(error);
            reason
        }
    };
    let task = tokio::spawn({
        let reason_slot = reason.clone();
        let fail_incoming = fail.clone();
        async move {
            let (mut outgoing, incoming) = socket.split();
            let incoming = incoming.filter_map(|message| {
                future::ready(match message {
                    Ok(Message::Text(text)) => Some(Ok(text.as_str().to_owned())),
                    Ok(Message::Binary(_)) => Some(Err(Box::new(Error::type_error(
                        "Received unexpected message type from WebSocket.",
                    )))),
                    Ok(Message::Close(frame)) => {
                        let (code, reason) = frame.map_or((1005, String::new()), |f| {
                            (u16::from(f.code), f.reason.as_str().to_owned())
                        });
                        Some(Err(fail_incoming(ConnectionError::Closed { code, reason })))
                    }
                    Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_)) => None,
                    Err(e) => Some(Err(fail_incoming(ConnectionError::WebSocket(e)))),
                })
            });
            let sink = (&mut outgoing)
                .sink_map_err(|e| fail(ConnectionError::WebSocket(e)))
                .with(|message: String| future::ok(Message::text(message)));
            let reason = session.run(incoming, sink).await;
            let frame = CloseFrame {
                code: CloseCode::from(3000),
                reason: close_reason(&reason.message).into(),
            };
            let _ = outgoing.send(Message::Close(Some(frame))).await;
            let error = match failure.lock().unwrap().take() {
                Some(failure) if failure.to_string() == reason.message => failure,
                _ => ConnectionError::Session(reason),
            };
            let _ = reason_slot.set(error);
            drop(ended);
        }
    });
    Ok((
        stub,
        Connection {
            task,
            reason,
            ended: ended_rx,
        },
    ))
}

/// A running connection.
///
/// Dropping it ends the session and drops the socket without a close frame.
///
/// A client that reconnects holds the connection for as long as it uses
/// the server, and waits on [`closed`](Connection::closed) to learn when to
/// try again:
///
/// ```no_run
/// # async fn example(url: &str) {
/// loop {
///     match cgamesplay_capnweb_tungstenite::connect(url, None).await {
///         Ok((server, connection)) => {
///             let _registration = server.call("register", ()).await;
///             eprintln!("connection lost: {}", connection.closed().await);
///         }
///         Err(e) => eprintln!("could not connect: {e}"),
///     }
///     tokio::time::sleep(std::time::Duration::from_secs(1)).await;
/// }
/// # }
/// ```
#[must_use = "dropping the Connection closes it"]
pub struct Connection {
    task: JoinHandle<()>,
    reason: Arc<OnceLock<ConnectionError>>,
    ended: watch::Receiver<()>,
}

impl Connection {
    /// Resolves with the reason the connection ended.
    ///
    /// # Panics
    ///
    /// Panics if the connection's task panicked or was cancelled (as when
    /// the runtime shuts down).
    pub async fn closed(&self) -> &ConnectionError {
        let mut ended = self.ended.clone();
        while ended.changed().await.is_ok() {}
        self.reason
            .get()
            .expect("the connection task panicked or was cancelled")
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Why a connection could not be made, or why it ended.
#[derive(Debug)]
#[non_exhaustive]
pub enum ConnectionError {
    /// The WebSocket failed, while connecting or afterwards.
    WebSocket(tungstenite::Error),
    /// The peer closed the WebSocket.
    Closed { code: u16, reason: String },
    /// The RPC session ended: the peer aborted it, or a message broke the
    /// protocol.
    Session(Box<Error>),
}

impl fmt::Display for ConnectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectionError::WebSocket(e) => write!(f, "WebSocket connection failed: {e}"),
            ConnectionError::Closed { code, reason } => {
                write!(f, "Peer closed WebSocket: {code} {reason}")
            }
            ConnectionError::Session(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for ConnectionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ConnectionError::WebSocket(e) => Some(e),
            ConnectionError::Closed { .. } => None,
            ConnectionError::Session(e) => Some(e),
        }
    }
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
