//! WebSocket sessions between the tungstenite client and the axum endpoint.

mod common;

use std::time::Duration;

use cgamesplay_capnweb::{ErrorKind, Result, Stub, Target, Value};
use cgamesplay_capnweb_tungstenite::{ConnectionError, connect};
use common::*;
use futures::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

#[tokio::test]
async fn calls_go_both_ways() {
    let server = Server::start().await;
    let (api, _connection) = connect(server.ws_url(), None).await.unwrap();
    let squarer = Stub::new(Squarer);
    let result = api.call("squareWith", (squarer, 4.0)).await;
    assert_eq!(result, Ok(num(16.0)));
}

#[tokio::test]
async fn dropping_the_connection_releases_server_objects() {
    let server = Server::start().await;
    let (api, connection) = connect(server.ws_url(), None).await.unwrap();
    let counter = api.call("makeCounter", (1.0,));
    assert_eq!(counter.call("plus", (1.0,)).await, Ok(num(2.0)));
    assert_eq!(server.counters(), 1);
    let pending = api.call("square", (3.0,));
    drop(connection);
    let error = pending.await.unwrap_err();
    assert_eq!(error.kind(), Some(ErrorKind::Disconnected), "{error:?}");
    for _ in 0..100 {
        if server.counters() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the server still holds the counter");
}

struct Panicker;

impl Target for Panicker {
    async fn call(&self, _method: &str, _args: Vec<Value>) -> Result<Value> {
        panic!("a bug in a target");
    }
}

#[tokio::test]
async fn closed_panics_when_the_connection_task_panics() {
    let server = Server::start().await;
    let (api, connection) = connect(server.ws_url(), None).await.unwrap();
    let call = api.call("squareWith", (Stub::new(Panicker), 4.0));
    let closed = tokio::spawn(async move {
        connection.closed().await;
    });
    let _ = call.await;
    let outcome = tokio::time::timeout(Duration::from_secs(5), closed)
        .await
        .expect("closed() hung");
    assert!(outcome.unwrap_err().is_panic());
}

/// Sends `message` to the endpoint on a bare socket, and returns the
/// message the server replies with and the reason it closes the socket.
async fn rejected(server: &Server, message: Message) -> (String, String) {
    let (mut socket, _) = tokio_tungstenite::connect_async(server.ws_url())
        .await
        .unwrap();
    socket.send(message).await.unwrap();
    let Some(Ok(Message::Text(abort))) = socket.next().await else {
        panic!("expected the abort message");
    };
    let Some(Ok(Message::Close(Some(frame)))) = socket.next().await else {
        panic!("expected a close frame");
    };
    assert_eq!(u16::from(frame.code), 3000);
    (abort.to_string(), frame.reason.to_string())
}

#[tokio::test]
async fn a_bad_message_closes_the_socket_with_the_reason() {
    let server = Server::start().await;
    let (abort, reason) = rejected(&server, Message::text("[\"bogus\"]")).await;
    assert!(abort.starts_with("[\"abort\","), "{abort}");
    assert!(reason.starts_with("bad RPC message"), "{reason}");
}

#[tokio::test]
async fn a_binary_message_closes_the_socket() {
    let server = Server::start().await;
    let (_, reason) = rejected(&server, Message::binary(vec![1, 2, 3])).await;
    assert_eq!(reason, "Received unexpected message type from WebSocket.");
}

#[tokio::test]
async fn a_failed_handshake_is_a_websocket_error() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    drop(listener);
    let Err(error) = connect(url, None).await else {
        panic!("expected the connection to fail");
    };
    assert!(matches!(error, ConnectionError::WebSocket(_)), "{error:?}");
    let text = error.to_string();
    assert!(text.starts_with("WebSocket connection failed: "), "{text}");
}

#[tokio::test]
async fn the_peer_closing_ends_the_connection() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        // Wait for the call, so that it is pending when the socket closes.
        socket.next().await.unwrap().unwrap();
        let frame = CloseFrame {
            code: CloseCode::from(3000),
            reason: "going away".into(),
        };
        socket.close(Some(frame)).await.unwrap();
    });
    let (api, connection) = connect(url, None).await.unwrap();
    let call = api.call("square", (3.0,)).await.unwrap_err();
    let reason = connection.closed().await;
    let ConnectionError::Closed { code, reason: text } = reason else {
        panic!("expected a close frame, got {reason:?}");
    };
    assert_eq!((*code, text.as_str()), (3000, "going away"));
    assert_eq!(call.message, reason.to_string());
    assert_eq!(call.kind(), Some(ErrorKind::Disconnected));
}
