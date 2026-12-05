//! A WebSocket wrapper that pings a quiet peer and fails once the peer stays
//! silent for too long.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::{Sink, Stream};
use tokio::time::{Instant, Sleep};

/// Why a [`Keepalive`] failed.
pub(crate) enum Failure<E> {
    Socket(E),
    TimedOut,
}

/// `socket`, which sends `ping` after `interval` without receiving a frame
/// and fails with [`Failure::TimedOut`] if nothing arrives within `timeout`
/// after that. Without settings, it only forwards.
///
/// The timeout applies while either side waits on the socket, so a session
/// blocked on sending to a dead peer also ends. Both sides register the
/// same socket wakers, so one task must drive both.
pub(crate) struct Keepalive<S, M> {
    socket: S,
    ping: M,
    timer: Option<Timer>,
}

struct Timer {
    interval: Duration,
    timeout: Duration,
    sleep: Pin<Box<Sleep>>,
    pinged: bool,
    /// The ping waits to be sent, or has been sent and waits to be flushed.
    sending: Option<Sending>,
}

enum Sending {
    Unsent,
    Unflushed,
}

impl Timer {
    /// Advances the timer, which is ready once the peer has been silent past
    /// the timeout.
    fn poll_expired(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.sleep.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        if self.pinged {
            return Poll::Ready(());
        }
        self.pinged = true;
        self.sending = Some(Sending::Unsent);
        self.sleep.as_mut().reset(Instant::now() + self.timeout);
        let _ = self.sleep.as_mut().poll(cx);
        Poll::Pending
    }
}

impl<S, M> Keepalive<S, M> {
    pub(crate) fn new(socket: S, ping: M, settings: Option<(Duration, Duration)>) -> Self {
        let timer = settings.map(|(interval, timeout)| Timer {
            interval,
            timeout,
            sleep: Box::pin(tokio::time::sleep(interval)),
            pinged: false,
            sending: None,
        });
        Keepalive {
            socket,
            ping,
            timer,
        }
    }
}

impl<S, M> Keepalive<S, M>
where
    S: Sink<M> + Unpin,
{
    /// Checks the timer after `socket` was not ready for writing.
    fn poll_blocked<T>(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, Failure<S::Error>>> {
        match &mut self.timer {
            Some(timer) => timer.poll_expired(cx).map(|()| Err(Failure::TimedOut)),
            None => Poll::Pending,
        }
    }
}

impl<S, M, E> Stream for Keepalive<S, M>
where
    S: Stream<Item = Result<M, E>> + Sink<M, Error = E> + Unpin,
    M: Clone + Unpin,
{
    type Item = Result<M, Failure<E>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        match Pin::new(&mut this.socket).poll_next(cx) {
            Poll::Ready(Some(Ok(message))) => {
                if let Some(timer) = &mut this.timer {
                    timer.pinged = false;
                    timer.sleep.as_mut().reset(Instant::now() + timer.interval);
                }
                return Poll::Ready(Some(Ok(message)));
            }
            Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(Failure::Socket(e)))),
            Poll::Ready(None) => return Poll::Ready(None),
            Poll::Pending => {}
        }
        let Some(timer) = &mut this.timer else {
            return Poll::Pending;
        };
        if timer.poll_expired(cx).is_ready() {
            return Poll::Ready(Some(Err(Failure::TimedOut)));
        }
        if let Some(Sending::Unsent) = timer.sending {
            match Pin::new(&mut this.socket).poll_ready(cx) {
                Poll::Ready(Ok(())) => {
                    if let Err(e) = Pin::new(&mut this.socket).start_send(this.ping.clone()) {
                        return Poll::Ready(Some(Err(Failure::Socket(e))));
                    }
                    timer.sending = Some(Sending::Unflushed);
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Some(Err(Failure::Socket(e)))),
                Poll::Pending => {}
            }
        }
        if let Some(Sending::Unflushed) = timer.sending {
            match Pin::new(&mut this.socket).poll_flush(cx) {
                Poll::Ready(Ok(())) => timer.sending = None,
                Poll::Ready(Err(e)) => return Poll::Ready(Some(Err(Failure::Socket(e)))),
                Poll::Pending => {}
            }
        }
        Poll::Pending
    }
}

impl<S, M> Sink<M> for Keepalive<S, M>
where
    S: Sink<M> + Unpin,
    M: Unpin,
{
    type Error = Failure<S::Error>;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match Pin::new(&mut self.socket).poll_ready(cx) {
            Poll::Ready(result) => Poll::Ready(result.map_err(Failure::Socket)),
            Poll::Pending => self.poll_blocked(cx),
        }
    }

    fn start_send(mut self: Pin<&mut Self>, item: M) -> Result<(), Self::Error> {
        Pin::new(&mut self.socket)
            .start_send(item)
            .map_err(Failure::Socket)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match Pin::new(&mut self.socket).poll_flush(cx) {
            Poll::Ready(result) => Poll::Ready(result.map_err(Failure::Socket)),
            Poll::Pending => self.poll_blocked(cx),
        }
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.socket)
            .poll_close(cx)
            .map_err(Failure::Socket)
    }
}
