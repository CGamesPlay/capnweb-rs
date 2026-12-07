//! A Cap'n Web RPC HTTP batch client, using reqwest.
//!
//! # Features
//!
//! `https://` URLs need one of these TLS features; without one, requests
//! to them fail.
//!
//! | Feature | TLS library | Trusted roots |
//! |---|---|---|
//! | `rustls` | rustls | The OS trust store (rustls-platform-verifier) |
//! | `native-tls` | The platform's (OpenSSL, Secure Transport, SChannel) | The OS trust store |
//!
//! If both are enabled, `native-tls` is used.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use cgamesplay_capnweb::{Error, Result, Session, Stub};
use futures::future::BoxFuture;
use futures::task::{ArcWake, AtomicWaker};
use futures::{FutureExt, StreamExt};

/// Runs one HTTP batch session.
///
/// `request` is sent with the batch as its body, replacing any body already
/// set. `f` receives a stub on the server's main object, and the batch
/// returns what `f` does.
///
/// The batch is sent once `f` and the session have nothing left to run, so
/// it holds every call `f` makes before it first waits on something that
/// needs the server, such as a call's result. Pipelining lets those calls
/// depend on one another. A call made after the batch was sent fails. As
/// with JS's batch client, waiting on anything else, such as a timer, also
/// sends the batch.
pub async fn batch<F, Fut>(request: reqwest::RequestBuilder, f: F) -> Fut::Output
where
    F: FnOnce(Stub) -> Fut,
    Fut: Future,
{
    let (mut session, stub) = Session::new(None);
    let mut app = pin!(f(stub));
    let mut output = None;
    let mut messages = Vec::new();
    let mut request = Some(request);
    let mut sending: Option<BoxFuture<'static, Result<Vec<String>>>> = None;
    let mut replied = false;
    // Whether the previous poll found nothing to run.
    let mut idle = false;
    let flag = Arc::new(WakeFlag::default());
    futures::future::poll_fn(|outer| {
        flag.waker.register(outer.waker());
        // A wake since the last poll, including one deferred until the
        // poll returned, as tokio defers some, means work remains.
        if flag.woken.swap(false, Ordering::SeqCst) {
            idle = false;
        }
        let waker = futures::task::waker(flag.clone());
        let mut cx = Context::from_waker(&waker);
        if output.is_none()
            && let Poll::Ready(value) = app.as_mut().poll(&mut cx)
        {
            output = Some(value);
        }
        while let Poll::Ready(Some(message)) = session.poll_next_unpin(&mut cx) {
            // After the batch is sent, there is no way to send more; the
            // calls behind these messages fail once the batch ends.
            if request.is_some() {
                messages.push(message);
            }
        }
        if let Some(response) = sending.as_mut()
            && let Poll::Ready(response) = response.as_mut().poll(&mut cx)
        {
            sending = None;
            match response {
                Ok(replies) => {
                    for reply in replies {
                        // A bad reply aborts the session, failing every call.
                        if session.receive(&reply).is_err() {
                            break;
                        }
                    }
                    // The session ends once the replies are delivered.
                    replied = true;
                }
                Err(e) => session.abort(*e),
            }
            idle = false;
            outer.waker().wake_by_ref();
            return Poll::Pending;
        }
        if flag.woken.load(Ordering::SeqCst) {
            // The executor polls again; the flag's waker passed the wake on.
            idle = false;
            return Poll::Pending;
        }
        if !idle {
            // Confirm on the next poll that no deferred wake follows.
            idle = true;
            outer.waker().wake_by_ref();
            return Poll::Pending;
        }
        if let Some(request) = request.take() {
            if output.is_some() && messages.is_empty() {
                session.abort(ended());
            } else {
                sending = Some(send(request, std::mem::take(&mut messages)).boxed());
            }
            idle = false;
            outer.waker().wake_by_ref();
            return Poll::Pending;
        }
        if replied {
            replied = false;
            session.abort(ended());
            idle = false;
            outer.waker().wake_by_ref();
            return Poll::Pending;
        }
        match (sending.is_none(), output.take()) {
            (true, Some(value)) => Poll::Ready(value),
            (_, value) => {
                output = value;
                Poll::Pending
            }
        }
    })
    .await
}

fn ended() -> Error {
    Error::new("Error", "Batch RPC request ended.")
}

/// Sends `messages` and returns the server's replies.
async fn send(request: reqwest::RequestBuilder, messages: Vec<String>) -> Result<Vec<String>> {
    let failed =
        |e: reqwest::Error| Box::new(Error::new("Error", format!("RPC request failed: {e}")));
    let response = request
        .body(messages.join("\n"))
        .send()
        .await
        .map_err(failed)?;
    let status = response.status();
    if !status.is_success() {
        return Err(Box::new(Error::new(
            "Error",
            format!("RPC request failed: {status}"),
        )));
    }
    let body = response.text().await.map_err(failed)?;
    Ok(match body.as_str() {
        "" => Vec::new(),
        body => body.split('\n').map(str::to_owned).collect(),
    })
}

/// A waker that records whether it was woken, so that the batch can tell
/// when the application and the session have run out of work.
#[derive(Default)]
struct WakeFlag {
    woken: AtomicBool,
    waker: AtomicWaker,
}

impl ArcWake for WakeFlag {
    fn wake_by_ref(this: &Arc<Self>) {
        this.woken.store(true, Ordering::SeqCst);
        this.waker.wake();
    }
}
