//! Response stream whose producer can end it with a terminal gRPC status.
//!
//! A bounded channel that is full cannot take a terminal error, and dropping the sender instead
//! makes the consumer see a clean end of stream, which a client reads as a complete result. The
//! producer stores its terminal status in a [`TerminalSlot`] before dropping the sender, and
//! [`TerminatingReceiverStream`] yields it once the buffered messages are drained.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::sync::mpsc;
use tonic::Status;

pub type TerminalSlot = Arc<parking_lot::Mutex<Option<Status>>>;

pub struct TerminatingReceiverStream<T> {
    rx: mpsc::Receiver<Result<T, Status>>,
    terminal: TerminalSlot,
    done: bool,
}

impl<T> TerminatingReceiverStream<T> {
    pub fn new(rx: mpsc::Receiver<Result<T, Status>>, terminal: TerminalSlot) -> Self {
        Self {
            rx,
            terminal,
            done: false,
        }
    }

    pub fn into_inner(self) -> mpsc::Receiver<Result<T, Status>> {
        self.rx
    }

    /// An already finished stream that ends cleanly.
    pub fn closed() -> Self {
        let (_tx, rx) = mpsc::channel(1);
        Self::new(rx, TerminalSlot::default())
    }
}

impl<T> tokio_stream::Stream for TerminatingReceiverStream<T> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(None) => {
                self.done = true;
                Poll::Ready(self.terminal.lock().take().map(Err))
            }
            other => other,
        }
    }
}
