//! Delivery: retries within bounds, the bounded queue, flush and shutdown, refused events.
#![cfg(feature = "client")]

mod common;

use common::{Backend, Reply};
use rustlineage::{
    Client, Error, Event, HttpTransport, Job, Result, RetryPolicy, RunEvent, Transport,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use uuid::Uuid;

fn event() -> RunEvent {
    RunEvent::start(Uuid::now_v7(), Job::new("ns", "job"))
}

fn fast() -> RetryPolicy {
    RetryPolicy::default()
        .backoff(Duration::from_millis(10))
        .max_delay(Duration::from_millis(50))
}

#[tokio::test]
async fn server_errors_are_retried_until_success() {
    let backend = Backend::start(vec![
        Reply::status(503),
        Reply::status(503),
        Reply::status(201),
    ])
    .await;
    let client = Client::builder()
        .url(&backend.url)
        .retry(fast())
        .build()
        .unwrap();
    client.emit(event()).await.unwrap();
    assert_eq!(backend.requests().len(), 3);
    let stats = client.stats();
    assert_eq!((stats.sent, stats.retried, stats.failed), (1, 2, 0));
}

#[tokio::test]
async fn retry_after_is_honoured_but_capped() {
    let backend = Backend::start(vec![
        Reply::Status(429, vec![("retry-after", "86400".into())], vec![]),
        Reply::status(201),
    ])
    .await;
    let policy = RetryPolicy::default().max_delay(Duration::from_millis(200));
    let client = Client::builder()
        .url(&backend.url)
        .retry(policy)
        .build()
        .unwrap();
    let started = Instant::now();
    client.emit(event()).await.unwrap();
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_millis(200) && waited < Duration::from_secs(2),
        "{waited:?}"
    );
}

#[tokio::test]
async fn attempts_are_bounded() {
    let backend = Backend::start(vec![Reply::status(500)]).await;
    let client = Client::builder()
        .url(&backend.url)
        .retry(fast().attempts(3))
        .build()
        .unwrap();
    let error = client.emit(event()).await.unwrap_err();
    assert!(
        matches!(error, Error::Http { status: 500, .. }),
        "{error:?}"
    );
    assert_eq!(backend.requests().len(), 3);
    assert_eq!(client.stats().failed, 1);
}

#[tokio::test]
async fn a_backend_that_never_answers_is_given_up_on_in_time() {
    let backend = Backend::start(vec![Reply::Hang]).await;
    let http = HttpTransport::builder(&backend.url)
        .timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let client = Client::builder()
        .transport(http)
        .retry(fast().attempts(3))
        .build()
        .unwrap();
    let started = Instant::now();
    client.emit(event()).await.unwrap_err();
    // 3 × 100 ms timeouts + 10 ms + 20 ms backoff, with slack for a loaded machine.
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn max_elapsed_bounds_the_whole_emit() {
    let backend = Backend::start(vec![Reply::Hang]).await;
    let http = HttpTransport::builder(&backend.url)
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let policy = fast().max_elapsed(Duration::from_millis(200));
    let client = Client::builder()
        .transport(http)
        .retry(policy)
        .build()
        .unwrap();
    let started = Instant::now();
    let error = client.emit(event()).await.unwrap_err();
    assert!(matches!(error, Error::Timeout(_)), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[tokio::test]
async fn a_token_endpoint_that_never_answers_is_bounded_too() {
    let tokens = Backend::start(vec![Reply::Hang]).await;
    let backend = Backend::start(vec![Reply::status(201)]).await;
    let http = HttpTransport::builder(&backend.url)
        .oauth2("id", "secret", &tokens.url)
        .build()
        .unwrap();
    let policy = fast().max_elapsed(Duration::from_millis(300));
    let client = Client::builder()
        .transport(http)
        .retry(policy)
        .build()
        .unwrap();
    let started = Instant::now();
    client.emit(event()).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(1));
}

/// Accepts one event per permit; counts what it accepted.
#[derive(Debug)]
struct Gate {
    permits: Arc<Semaphore>,
    sent: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Transport for Gate {
    async fn send(&self, _event: &Event) -> Result<()> {
        self.permits.acquire().await.expect("open").forget();
        self.sent.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn gated(capacity: usize) -> (Client, Arc<Semaphore>, Arc<AtomicUsize>) {
    let permits = Arc::new(Semaphore::new(0));
    let sent = Arc::new(AtomicUsize::new(0));
    let gate = Gate {
        permits: Arc::clone(&permits),
        sent: Arc::clone(&sent),
    };
    let client = Client::builder()
        .transport(gate)
        .queue_capacity(capacity)
        .build()
        .unwrap();
    (client, permits, sent)
}

#[tokio::test]
async fn a_full_queue_drops_without_blocking() {
    let (client, permits, sent) = gated(8);
    let mut accepted = 0;
    let mut latencies = Vec::new();
    for _ in 0..100 {
        let started = Instant::now();
        match client.spawn_emit(event()) {
            Ok(()) => accepted += 1,
            Err(Error::QueueFull) => {}
            Err(other) => panic!("{other:?}"),
        }
        latencies.push(started.elapsed());
        tokio::task::yield_now().await;
    }
    // The first call starts the worker; every later one, accepted or dropped, must not wait. The
    // backend never answers here, so a call that waited would take far longer than these bounds,
    // which leave room for a busy CI runner.
    assert!(
        latencies[0] < Duration::from_millis(100),
        "first call {:?}",
        latencies[0]
    );
    let slowest = latencies[1..].iter().max().unwrap();
    assert!(
        *slowest < Duration::from_millis(50),
        "a spawn_emit took {slowest:?}"
    );
    assert!(
        (8..=9).contains(&accepted),
        "capacity 8 plus at most one in flight, got {accepted}"
    );
    assert_eq!(client.stats().dropped, 100 - accepted as u64);

    permits.add_permits(100);
    let report = client.flush(Duration::from_secs(5)).await;
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(sent.load(Ordering::SeqCst), accepted);
    assert_eq!(report.stats.sent, accepted as u64);
}

#[tokio::test]
async fn flush_reports_what_is_still_pending() {
    let (client, permits, _) = gated(16);
    for _ in 0..5 {
        client.spawn_emit(event()).unwrap();
    }
    let report = client.flush(Duration::from_millis(50)).await;
    assert_eq!(report.pending, 5);
    assert!(!report.is_complete());
    permits.add_permits(2);
    let report = client.flush(Duration::from_millis(50)).await;
    assert_eq!(report.pending, 3);
}

#[tokio::test]
async fn shutdown_delivers_what_is_queued_then_refuses_more() {
    let (client, permits, sent) = gated(16);
    for _ in 0..5 {
        client.spawn_emit(event()).unwrap();
    }
    permits.add_permits(5);
    let report = client.shutdown(Duration::from_secs(5)).await;
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(sent.load(Ordering::SeqCst), 5);
    assert!(matches!(client.spawn_emit(event()), Err(Error::Closed)));
    assert!(matches!(client.emit(event()).await, Err(Error::Closed)));
}

#[tokio::test]
async fn shutdown_gives_up_on_a_stuck_backend() {
    let (client, _permits, _) = gated(16);
    client.spawn_emit(event()).unwrap();
    let started = Instant::now();
    let report = client.shutdown(Duration::from_millis(100)).await;
    assert_eq!(report.pending, 1);
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[test]
fn spawn_emit_outside_a_runtime_is_a_typed_error() {
    let client = Client::builder()
        .transport(rustlineage::ConsoleTransport::new())
        .build()
        .unwrap();
    assert!(matches!(client.spawn_emit(event()), Err(Error::NoRuntime)));
}

#[tokio::test]
async fn a_disabled_client_sends_nothing() {
    let client = Client::disabled();
    client.emit(event()).await.unwrap();
    client.spawn_emit(event()).unwrap();
    client
        .run("ns", "job")
        .start()
        .await
        .unwrap()
        .complete()
        .await
        .unwrap();
    assert_eq!(client.stats(), rustlineage::Stats::default());
}
