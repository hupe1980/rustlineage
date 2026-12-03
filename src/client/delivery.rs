//! Retry policy, statistics and the ordered, bounded `spawn_emit` queue.

use crate::{Error, Event, Result, Transport};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tokio::time::Instant;

/// How the client retries a failed send. One policy for every transport; only failures the
/// transport marks retryable (timeouts, 408, 429, 5xx) are retried.
///
/// ```
/// use rustlineage::RetryPolicy;
/// use std::time::Duration;
///
/// let policy = RetryPolicy::default().attempts(3).max_elapsed(Duration::from_secs(10));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    attempts: u32,
    backoff: Duration,
    max_delay: Duration,
    max_elapsed: Duration,
}

impl Default for RetryPolicy {
    /// Six attempts, 300 ms doubling backoff, at most 30 s between attempts, 60 s in total —
    /// the Python client's defaults with a hard total bound.
    fn default() -> Self {
        Self {
            attempts: 6,
            backoff: Duration::from_millis(300),
            max_delay: Duration::from_secs(30),
            max_elapsed: Duration::from_secs(60),
        }
    }
}

impl RetryPolicy {
    /// One attempt, no retries.
    pub fn none() -> Self {
        Self {
            attempts: 1,
            ..Self::default()
        }
    }

    /// Total attempts including the first (at least 1).
    pub fn attempts(mut self, attempts: u32) -> Self {
        self.attempts = attempts.max(1);
        self
    }

    /// Delay before the first retry; doubles after each attempt.
    pub fn backoff(mut self, backoff: Duration) -> Self {
        self.backoff = backoff;
        self
    }

    /// Longest wait between attempts, also the cap on a backend's `Retry-After`.
    pub fn max_delay(mut self, max_delay: Duration) -> Self {
        self.max_delay = max_delay;
        self
    }

    /// Upper bound for one emit including every retry.
    pub fn max_elapsed(mut self, max_elapsed: Duration) -> Self {
        self.max_elapsed = max_elapsed;
        self
    }

    fn delay(&self, attempt: u32, error: &Error) -> Duration {
        let exponential = self.backoff.saturating_mul(2u32.saturating_pow(attempt));
        error
            .retry_after()
            .unwrap_or(exponential)
            .min(self.max_delay)
    }
}

/// Cumulative delivery counters of a client.
///
/// ```
/// let client = rustlineage::Client::disabled();
/// let stats = client.stats();
/// assert_eq!((stats.sent, stats.failed, stats.dropped, stats.retried), (0, 0, 0, 0));
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Events the transport accepted.
    pub sent: u64,
    /// Events that failed after all attempts.
    pub failed: u64,
    /// Events dropped because the queue was full.
    pub dropped: u64,
    /// Retries made.
    pub retried: u64,
}

/// What [`Client::flush`](crate::Client::flush) and [`Client::shutdown`](crate::Client::shutdown)
/// observed.
///
/// ```
/// # async fn stop(client: rustlineage::Client) {
/// let report = client.shutdown(std::time::Duration::from_secs(5)).await;
/// if !report.is_complete() {
///     eprintln!("{} lineage events not delivered", report.pending);
/// }
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct FlushReport {
    /// Counters at the end of the call.
    pub stats: Stats,
    /// Events still queued or in flight when the call returned.
    pub pending: u64,
}

impl FlushReport {
    /// Whether everything queued before the call was settled (sent or failed).
    pub fn is_complete(&self) -> bool {
        self.pending == 0
    }
}

#[derive(Debug, Default)]
pub(crate) struct Counters {
    sent: AtomicU64,
    failed: AtomicU64,
    dropped: AtomicU64,
    retried: AtomicU64,
}

impl Counters {
    pub(crate) fn snapshot(&self) -> Stats {
        Stats {
            sent: self.sent.load(Relaxed),
            failed: self.failed.load(Relaxed),
            dropped: self.dropped.load(Relaxed),
            retried: self.retried.load(Relaxed),
        }
    }

    /// Count a dropped event; returns the total so far.
    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.fetch_add(1, Relaxed) + 1
    }
}

/// The transport, its policy and the counters: everything a send needs.
#[derive(Debug)]
pub(crate) struct Delivery {
    pub(crate) transport: Arc<dyn Transport>,
    pub(crate) policy: RetryPolicy,
    pub(crate) counters: Counters,
}

impl Delivery {
    /// Send with retries, within `max_elapsed`; updates the counters.
    pub(crate) async fn send(&self, event: &Event) -> Result<()> {
        let deadline = Instant::now() + self.policy.max_elapsed;
        let result = match tokio::time::timeout_at(deadline, self.attempts(event, deadline)).await {
            Ok(result) => result,
            Err(_) => Err(Error::Timeout(self.policy.max_elapsed)),
        };
        match &result {
            Ok(()) => self.counters.sent.fetch_add(1, Relaxed),
            Err(error) => {
                tracing::warn!(%error, "lineage event not delivered");
                self.counters.failed.fetch_add(1, Relaxed)
            }
        };
        result
    }

    async fn attempts(&self, event: &Event, deadline: Instant) -> Result<()> {
        let mut attempt = 0;
        loop {
            let error = match self.transport.send(event).await {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            attempt += 1;
            if attempt >= self.policy.attempts || !error.is_retryable() {
                return Err(error);
            }
            let wait = self.policy.delay(attempt - 1, &error);
            if Instant::now() + wait >= deadline {
                return Err(error);
            }
            tracing::debug!(%error, attempt, ?wait, "retrying lineage event");
            self.counters.retried.fetch_add(1, Relaxed);
            tokio::time::sleep(wait).await;
        }
    }
}

/// The `spawn_emit` queue: one worker, first in first out, bounded.
#[derive(Debug)]
pub(crate) struct Queue {
    tx: std::sync::Mutex<Option<mpsc::Sender<Event>>>,
    progress: Arc<Progress>,
    worker: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

#[derive(Debug, Default)]
struct Progress {
    queued: AtomicU64,
    settled: AtomicU64,
    notify: Notify,
}

impl Queue {
    /// Start the worker on the current runtime.
    pub(crate) fn start(delivery: Arc<Delivery>, capacity: usize) -> Result<Self> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::NoRuntime)?;
        let (tx, mut rx) = mpsc::channel::<Event>(capacity.max(1));
        let progress = Arc::new(Progress::default());
        let worker_progress = Arc::clone(&progress);
        let worker = runtime.spawn(async move {
            while let Some(event) = rx.recv().await {
                let _ = delivery.send(&event).await;
                worker_progress.settled.fetch_add(1, Relaxed);
                worker_progress.notify.notify_waiters();
            }
        });
        Ok(Self {
            tx: std::sync::Mutex::new(Some(tx)),
            progress,
            worker: std::sync::Mutex::new(Some(worker)),
        })
    }

    /// Queue without waiting; a full queue drops the event.
    pub(crate) fn push(&self, event: Event) -> Result<()> {
        let tx = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tx) = tx.as_ref() else {
            return Err(Error::Closed);
        };
        match tx.try_send(event) {
            Ok(()) => {
                self.progress.queued.fetch_add(1, Relaxed);
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(_)) => Err(Error::QueueFull),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(Error::Closed),
        }
    }

    /// Wait until everything queued so far is settled, at most `timeout`; returns what is pending.
    pub(crate) async fn flush(&self, timeout: Duration) -> u64 {
        let target = self.progress.queued.load(Relaxed);
        let deadline = Instant::now() + timeout;
        loop {
            let notified = self.progress.notify.notified();
            let settled = self.progress.settled.load(Relaxed);
            if settled >= target || tokio::time::timeout_at(deadline, notified).await.is_err() {
                return target.saturating_sub(self.progress.settled.load(Relaxed));
            }
        }
    }

    /// Stop accepting, drain within `timeout`, stop the worker; returns what is pending.
    pub(crate) async fn shutdown(&self, timeout: Duration) -> u64 {
        drop(self.tx.lock().unwrap_or_else(|e| e.into_inner()).take());
        let worker = self.worker.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(mut worker) = worker
            && tokio::time::timeout(timeout, &mut worker).await.is_err()
        {
            worker.abort();
        }
        self.progress
            .queued
            .load(Relaxed)
            .saturating_sub(self.progress.settled.load(Relaxed))
    }
}
