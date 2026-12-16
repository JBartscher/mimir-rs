//! Ported from github.com/grafana/dskit/timeutil/variable_ticker.go.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, Notify};

/// Idempotent stop handle for a variable ticker.
/// Holding a clone of the sender ensures the receiver channel is NOT closed on `stop()`,
/// matching Go's `time.Ticker.Stop()` semantics.
#[derive(Clone)]
pub struct VariableTickerStop {
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
    _keep_open: mpsc::Sender<Instant>,
}

impl VariableTickerStop {
    pub fn stop(&self) {
        if !self.stopped.swap(true, Ordering::AcqRel) {
            self.notify.notify_one();
        }
    }
}

/// Wraps a ticker that changes its period after each tick according to `durations`,
/// preserving the last configured duration once earlier ones have fired.
///
/// Panics if `durations` is empty.
pub fn new_variable_ticker(
    durations: &[Duration],
) -> (VariableTickerStop, mpsc::Receiver<Instant>) {
    assert!(!durations.is_empty(), "at least 1 duration required");

    let (tx, rx) = mpsc::channel(1);
    let stopped = Arc::new(AtomicBool::new(false));
    let notify = Arc::new(Notify::new());

    let stop_handle = VariableTickerStop {
        stopped: Arc::clone(&stopped),
        notify: Arc::clone(&notify),
        _keep_open: tx.clone(),
    };

    let durs = durations.to_vec();
    tokio::spawn(async move {
        let (first, remaining) = durs.split_at(1);
        let variable = !remaining.is_empty();
        let mut remaining = remaining.iter();
        let interval = |period| {
            let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker
        };
        let mut ticker = interval(first[0]);

        loop {
            if stopped.load(Ordering::Acquire) {
                return;
            }
            tokio::select! {
                biased;
                _ = notify.notified() => {
                    return;
                }
                ts = ticker.tick() => {
                    if let Some(&period) = remaining.next() {
                        ticker = interval(period);
                    }
                    if variable {
                        tokio::select! {
                            biased;
                            _ = notify.notified() => return,
                            result = tx.send(ts.into_std()) => {
                                if result.is_err() {
                                    return;
                                }
                            }
                        }
                    } else if let Err(mpsc::error::TrySendError::Closed(_)) = tx.try_send(ts.into_std()) {
                        return;
                    }
                }
            }
        }
    });

    (stop_handle, rx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn slow_receiver_keeps_second_variable_tick() {
        let (stop, mut rx) = new_variable_ticker(&[
            Duration::from_millis(1),
            Duration::from_millis(1),
            Duration::from_secs(60),
        ]);
        // Leave the first tick in the one-slot channel while the second is due.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let first = rx.recv().await.unwrap();
        let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(second > first);
        stop.stop();
    }
}
