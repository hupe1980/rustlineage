//! File, composite and custom transports.
#![cfg(feature = "client")]

mod common;

use common::Logs;
use rustlineage::{
    Client, CompositeTransport, Error, Event, FileTransport, Job, Result, RetryPolicy, RunEvent,
    Transport, async_trait,
};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

fn event(name: &str) -> RunEvent {
    RunEvent::start(Uuid::now_v7(), Job::new("ns", name))
}

fn client(transport: impl Transport + 'static) -> Client {
    Client::builder()
        .transport(transport)
        .retry(RetryPolicy::none())
        .build()
        .unwrap()
}

#[tokio::test]
async fn file_append_writes_one_json_line_per_event() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.jsonl");
    let client = client(FileTransport::append(&path));
    client.emit(event("a")).await.unwrap();
    client.emit(event("b")).await.unwrap();

    let text = std::fs::read_to_string(&path).unwrap();
    let names: Vec<String> = text
        .lines()
        .map(|line| serde_json::from_str::<Event>(line).unwrap())
        .map(|e| match e {
            Event::Run(run) => run.job.name,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(names, ["a", "b"]);
}

#[tokio::test]
async fn file_per_event_writes_separate_files() {
    let dir = tempfile::tempdir().unwrap();
    let client = client(FileTransport::per_event(dir.path().join("event")));
    for name in ["a", "b", "c"] {
        client.emit(event(name)).await.unwrap();
    }
    let mut files: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(files.len(), 3, "{files:?}");
    for file in &files {
        assert!(
            file.starts_with("event-") && file.ends_with(".json"),
            "{file}"
        );
        let text = std::fs::read_to_string(dir.path().join(file)).unwrap();
        serde_json::from_str::<Event>(&text).unwrap();
    }
}

#[tokio::test]
async fn a_file_in_a_missing_directory_is_an_io_error() {
    let dir = tempfile::tempdir().unwrap();
    let error = client(FileTransport::append(
        dir.path().join("missing/lineage.jsonl"),
    ))
    .emit(event("a"))
    .await
    .unwrap_err();
    assert!(matches!(error, Error::Io(_)), "{error:?}");
}

/// Records the job names it sees, or fails.
#[derive(Debug, Clone, Default)]
struct Probe {
    seen: Arc<Mutex<Vec<String>>>,
    fail: Option<bool>,
}

impl Probe {
    fn failing(retryable: bool) -> Self {
        Self {
            fail: Some(retryable),
            ..Self::default()
        }
    }

    fn seen(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}

#[async_trait]
impl Transport for Probe {
    async fn send(&self, event: &Event) -> Result<()> {
        if let Event::Run(run) = event {
            self.seen.lock().unwrap().push(run.job.name.clone());
        }
        match self.fail {
            None => Ok(()),
            Some(true) => Err(Error::retryable("unavailable")),
            Some(false) => Err(Error::permanent("refused")),
        }
    }
}

#[tokio::test]
async fn composite_succeeds_when_one_child_does_and_names_the_failing_one() {
    let logs = Logs::capture();
    let (good, bad) = (Probe::default(), Probe::failing(false));
    let composite = CompositeTransport::new()
        .with("primary", bad.clone())
        .with("backup", good.clone());
    client(composite).emit(event("a")).await.unwrap();
    assert_eq!((bad.seen(), good.seen()), (1, 1));
    assert!(
        logs.text().contains("primary") && logs.text().contains("refused"),
        "{}",
        logs.text()
    );
}

#[tokio::test]
async fn composite_fails_naming_every_child_when_none_succeeds() {
    let composite = CompositeTransport::new()
        .with("one", Probe::failing(false))
        .with("two", Probe::failing(true));
    let error = client(composite).emit(event("a")).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "no transport accepted the event; one: refused; two: unavailable"
    );
    assert!(!error.is_retryable(), "one child refused for good");
}

#[tokio::test]
async fn composite_of_retryable_failures_is_retried() {
    let flaky = Probe::failing(true);
    let composite = CompositeTransport::new().with("flaky", flaky.clone());
    let client = Client::builder()
        .transport(composite)
        .retry(
            RetryPolicy::default()
                .attempts(3)
                .backoff(std::time::Duration::from_millis(1)),
        )
        .build()
        .unwrap();
    client.emit(event("a")).await.unwrap_err();
    assert_eq!(flaky.seen(), 3);
}

#[tokio::test]
async fn composite_can_stop_on_first_success_or_failure() {
    let (first, second) = (Probe::default(), Probe::default());
    let fallback = CompositeTransport::new()
        .with("first", first.clone())
        .with("second", second.clone())
        .stop_on_success();
    client(fallback).emit(event("a")).await.unwrap();
    assert_eq!((first.seen(), second.seen()), (1, 0));

    let after = Probe::default();
    let strict = CompositeTransport::new()
        .with("bad", Probe::failing(false))
        .with("after", after.clone())
        .stop_on_failure();
    client(strict).emit(event("a")).await.unwrap_err();
    assert_eq!(after.seen(), 0);
}

#[tokio::test]
async fn composite_never_resends_to_a_transport_that_took_the_event() {
    let (took, flaky) = (Probe::default(), Probe::failing(true));
    let strict = CompositeTransport::new()
        .with("took", took.clone())
        .with("flaky", flaky.clone())
        .stop_on_failure();
    let client = Client::builder()
        .transport(strict)
        .retry(
            RetryPolicy::default()
                .attempts(3)
                .backoff(std::time::Duration::from_millis(1)),
        )
        .build()
        .unwrap();
    let error = client.emit(event("a")).await.unwrap_err();
    assert!(!error.is_retryable(), "{error}");
    assert_eq!((took.seen(), flaky.seen()), (1, 1));
}

/// The whole of a custom transport: one method.
#[derive(Debug, Default)]
struct Collect(Mutex<Vec<Event>>);

#[async_trait]
impl Transport for Collect {
    async fn send(&self, event: &Event) -> Result<()> {
        self.0.lock().unwrap().push(event.clone());
        Ok(())
    }
}

#[tokio::test]
async fn a_custom_transport_receives_validated_events_with_the_producer_set() {
    let collect = Arc::new(Collect::default());
    let client = Client::builder()
        .transport_arc(collect.clone())
        .producer("https://example.test/etl")
        .build()
        .unwrap();
    client.emit(event("a")).await.unwrap();
    let events = collect.0.lock().unwrap();
    assert_eq!(events[0].producer(), "https://example.test/etl");
}

#[cfg(feature = "kafka")]
#[test]
fn kafka_debug_hides_property_values() {
    let kafka = rustlineage::KafkaTransport::builder("broker:9092", "lineage")
        .property("sasl.username", "svc")
        .property("sasl.password", "s3cr3t")
        .property("security.protocol", "SASL_SSL")
        .property("sasl.mechanism", "PLAIN");
    let transport = kafka.clone().build().unwrap();
    for debug in [format!("{kafka:?}"), format!("{transport:?}")] {
        assert!(!debug.contains("s3cr3t"), "{debug}");
        assert!(!debug.contains("svc"), "{debug}");
    }
}
