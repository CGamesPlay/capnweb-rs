//! Running a session over a message transport, and aborting it.

mod common;

use cgamesplay_capnweb::{Error, ErrorKind, Result, Session, Stub};
use common::*;
use futures::channel::mpsc;
use futures::{Sink, SinkExt, StreamExt};
use std::cell::{Cell, RefCell};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

/// Runs `session` over `incoming`, sending through `outgoing`.
async fn run(
    session: Session,
    incoming: mpsc::UnboundedReceiver<Result<String>>,
    outgoing: mpsc::UnboundedSender<Result<String>>,
) -> Box<Error> {
    let outgoing = outgoing
        .sink_map_err(|e| Box::new(Error::new("Error", e.to_string())))
        .with(|message: String| async move { Ok::<_, Box<Error>>(Ok(message)) });
    session.run(incoming, Box::pin(outgoing)).await
}

#[test]
fn a_transport_error_aborts_both_ends() {
    common::run(|spawner| async move {
        use futures::task::LocalSpawnExt;
        let (to_server, server_incoming) = mpsc::unbounded();
        let (to_client, client_incoming) = mpsc::unbounded();
        let (client, stub) = Session::new(None);
        let (server, _) = Session::new(Some(Stub::new(TestTarget)));
        let server = spawner
            .spawn_local_with_handle(run(server, server_incoming, to_client.clone()))
            .unwrap();
        let client = spawner
            .spawn_local_with_handle(run(client, client_incoming, to_server))
            .unwrap();

        assert_eq!(stub.call("square", (3.0,)).await, Ok(num(9.0)));

        let reason = Error::new("Error", "connection reset");
        to_client
            .unbounded_send(Err(Box::new(reason.clone())))
            .unwrap();
        assert_eq!(*client.await, reason);
        assert_eq!(*server.await, reason);
        let call = stub.call("square", (3.0,)).await;
        assert_eq!(call.unwrap_err().message, "connection reset");
    });
}

#[test]
fn a_closed_transport_aborts_the_session() {
    common::run(|_| async move {
        let (to_session, incoming) = mpsc::unbounded();
        let (outgoing, _sent) = mpsc::unbounded();
        let (session, _) = Session::new(None);
        drop(to_session);
        let reason = run(session, incoming, outgoing).await;
        assert_eq!(reason.message, "The connection was closed.");
        assert_eq!(reason.kind(), Some(ErrorKind::Disconnected));
    });
}

#[test]
fn an_aborted_session_tells_the_peer_why() {
    let (mut session, _) = Session::new(None);
    session.abort(Error::new("RangeError", "shutting down"));
    let sent = futures::executor::block_on(session.collect::<Vec<_>>());
    assert_eq!(
        sent,
        [r#"["abort",["error","RangeError","shutting down"]]"#]
    );
}

#[test]
fn a_failed_send_ends_the_session() {
    common::run(|_| async move {
        let (_to_session, incoming) = mpsc::unbounded::<Result<String>>();
        let reason = Error::new("Error", "send failed");
        let (outgoing, closed) = mpsc::unbounded::<String>();
        drop(closed);
        let failing = outgoing.sink_map_err({
            let reason = reason.clone();
            move |_| Box::new(reason.clone())
        });
        let (session, stub) = Session::new(None);
        let call = stub.call("square", (3.0,));
        assert_eq!(*session.run(incoming, failing).await, reason);
        assert_eq!(call.await.unwrap_err().message, "send failed");
    });
}

/// A sink whose every flush fails, counting the flushes.
struct FailingFlush {
    flushes: Rc<Cell<usize>>,
}

impl Sink<String> for FailingFlush {
    type Error = Box<Error>;

    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, _: String) -> Result<(), Self::Error> {
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.flushes.set(self.flushes.get() + 1);
        Poll::Ready(Err(Box::new(Error::new("Error", "flush failed"))))
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
}

#[test]
fn a_failed_sink_is_not_used_again() {
    common::run(|_| async move {
        let (_to_session, incoming) = mpsc::unbounded::<Result<String>>();
        let flushes = Rc::new(Cell::new(0));
        let sink = FailingFlush {
            flushes: flushes.clone(),
        };
        let (session, stub) = Session::new(None);
        let _call = stub.call("square", (3.0,));
        let reason = session.run(incoming, sink).await;
        assert_eq!(reason.message, "flush failed");
        assert_eq!(flushes.get(), 1);
    });
}

/// What a [`Transport`] has sent: the messages written before each
/// completed flush.
#[derive(Default)]
struct Sent {
    batches: Vec<Vec<String>>,
    /// While set, flushes wait, as on a connection whose send buffer is full.
    busy: bool,
    flush_waker: Option<Waker>,
}

/// A sink whose flushes complete when [`Sent::busy`] is clear.
#[derive(Default)]
struct Transport {
    unflushed: Vec<String>,
    sent: Rc<RefCell<Sent>>,
}

impl Sink<String> for Transport {
    type Error = Box<Error>;

    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(mut self: Pin<&mut Self>, message: String) -> Result<()> {
        self.unflushed.push(message);
        Ok(())
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let mut sent = self.sent.borrow_mut();
        if sent.busy {
            sent.flush_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        drop(sent);
        let batch = std::mem::take(&mut self.unflushed);
        if !batch.is_empty() {
            self.sent.borrow_mut().batches.push(batch);
        }
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        self.poll_flush(cx)
    }
}

#[test]
fn messages_queued_during_a_flush_go_out_together() {
    use futures::task::LocalSpawnExt;
    let mut pool = futures::executor::LocalPool::new();
    let (_to_session, incoming) = mpsc::unbounded::<Result<String>>();
    let outgoing = Transport::default();
    let sent = outgoing.sent.clone();
    sent.borrow_mut().busy = true;
    let (session, stub) = Session::new(None);
    pool.spawner()
        .spawn_local(async move {
            session.run(incoming, outgoing).await;
        })
        .unwrap();
    let _first = stub.call("square", (1.0,));
    pool.run_until_stalled();
    let _rest: Vec<_> = (2..4).map(|n| stub.call("square", (n as f64,))).collect();
    pool.run_until_stalled();

    let waker = {
        let mut sent = sent.borrow_mut();
        sent.busy = false;
        sent.flush_waker.take().expect("the first flush is waiting")
    };
    waker.wake();
    pool.run_until_stalled();
    let sizes: Vec<_> = sent.borrow().batches.iter().map(Vec::len).collect();
    assert_eq!(sizes, [3]);
}
