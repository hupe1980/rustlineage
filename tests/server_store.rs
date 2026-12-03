//! Stores: replay rebuilds the same view, one process per file, torn tails, failing stores.
#![cfg(feature = "server")]

mod common;

use rustlineage::server::{
    Error, GraphQuery, JsonlStore, Lineage, MemoryStore, Page, Store, StoredEvent, async_trait,
};
use rustlineage::{Dataset, Event, Job, RunEvent};
use std::io::Write;
use std::time::{Duration, Instant};
use uuid::Uuid;

fn run_events(n: usize) -> Vec<Event> {
    (0..n)
        .map(|i| {
            let job = Job::new("etl", format!("job_{}", i % 50));
            let event = if i % 2 == 0 {
                RunEvent::start(Uuid::now_v7(), job)
            } else {
                RunEvent::complete(Uuid::now_v7(), job)
            };
            event
                .input(Dataset::new("db", format!("table_{}", i % 70)))
                .output(Dataset::new("lake", format!("out_{}", i % 30)))
                .with_producer("https://example.com")
                .into()
        })
        .collect()
}

fn snapshot(lineage: &Lineage) -> String {
    let mut out = format!("{:?}", lineage.namespaces());
    for ns in ["etl", "db", "lake"] {
        out += &serde_json::to_string(&lineage.jobs(
            ns,
            Page {
                offset: 0,
                limit: 1000,
            },
        ))
        .unwrap();
        out += &serde_json::to_string(&lineage.datasets(
            ns,
            Page {
                offset: 0,
                limit: 1000,
            },
        ))
        .unwrap();
    }
    out += &serde_json::to_string(&lineage.graph(&GraphQuery::dataset("lake", "out_1"))).unwrap();
    out
}

#[tokio::test]
async fn replaying_10k_events_rebuilds_the_same_view_quickly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.jsonl");
    let before = {
        let lineage = Lineage::open(JsonlStore::open(&path).unwrap())
            .await
            .unwrap();
        for event in run_events(10_000) {
            lineage.ingest(event).await.unwrap();
        }
        snapshot(&lineage)
    };
    let started = Instant::now();
    let lineage = Lineage::open(JsonlStore::open(&path).unwrap())
        .await
        .unwrap();
    let took = started.elapsed();
    assert_eq!(snapshot(&lineage), before);
    assert!(took < Duration::from_secs(2), "replay took {took:?}");
    // Sequence numbers continue after the replay.
    let next = run_events(1).pop().unwrap();
    assert_eq!(
        lineage.ingest(next).await.unwrap(),
        rustlineage::server::Ingested::Stored(10_001)
    );
}

#[tokio::test]
async fn the_file_holds_plain_openlineage_json_lines() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.jsonl");
    let lineage = Lineage::open(JsonlStore::open(&path).unwrap())
        .await
        .unwrap();
    for event in run_events(3) {
        lineage.ingest(event).await.unwrap();
    }
    let text = std::fs::read_to_string(&path).unwrap();
    assert_eq!(text.lines().count(), 3);
    for line in text.lines() {
        serde_json::from_str::<Event>(line)
            .unwrap()
            .validate()
            .unwrap();
    }
}

#[tokio::test]
async fn a_second_process_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.jsonl");
    let _owner = JsonlStore::open(&path).unwrap();
    let error = JsonlStore::open(&path).unwrap_err();
    assert!(error.to_string().contains("in use"), "{error}");
    assert!(error.to_string().contains("lineage.jsonl"), "{error}");
}

#[tokio::test]
async fn a_torn_last_line_is_truncated_on_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.jsonl");
    {
        let lineage = Lineage::open(JsonlStore::open(&path).unwrap())
            .await
            .unwrap();
        for event in run_events(2) {
            lineage.ingest(event).await.unwrap();
        }
    }
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(br#"{"eventType":"START","eventTi"#).unwrap();
    drop(file);

    let lineage = Lineage::open(JsonlStore::open(&path).unwrap())
        .await
        .unwrap();
    assert_eq!(lineage.events(0, 100).len(), 2);
    for event in run_events(1) {
        lineage.ingest(event).await.unwrap();
    }
    let text = std::fs::read_to_string(&path).unwrap();
    assert_eq!(text.lines().count(), 3);
    assert!(
        text.lines()
            .all(|l| serde_json::from_str::<Event>(l).is_ok())
    );
}

#[tokio::test]
async fn a_line_that_is_not_an_event_is_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.jsonl");
    let good = serde_json::to_string(&run_events(1)[0]).unwrap();
    std::fs::write(&path, format!("{good}\n{{\"hello\":1}}\n")).unwrap();
    let lineage = Lineage::open(JsonlStore::open(&path).unwrap())
        .await
        .unwrap();
    assert_eq!(lineage.events(0, 100).len(), 1);
}

struct Broken;

#[async_trait]
impl Store for Broken {
    async fn append(&self, _: &StoredEvent) -> std::io::Result<()> {
        Err(std::io::Error::other("disk full"))
    }
    async fn replay(&self) -> std::io::Result<Vec<StoredEvent>> {
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn a_failing_store_indexes_nothing() {
    let lineage = Lineage::open(Broken).await.unwrap();
    let mut live = lineage.subscribe();
    let error = lineage.ingest(run_events(1).remove(0)).await.unwrap_err();
    assert!(matches!(error, Error::Store(_)), "{error:?}");
    assert!(lineage.namespaces().is_empty());
    assert!(lineage.events(0, 10).is_empty());
    assert!(live.try_recv().is_err(), "nothing was broadcast");
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn a_failing_store_answers_503() {
    let lineage = Lineage::open(Broken).await.unwrap();
    let server = rustlineage::testing::serve(lineage).await;
    let body = serde_json::to_string(&run_events(1)[0]).unwrap();
    let status = reqwest::Client::new()
        .post(format!("{}/api/v1/lineage", server.url))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(status, 503);
}

#[tokio::test]
async fn the_memory_store_keeps_the_newest() {
    let store = MemoryStore::with_capacity(3);
    for seq in 1..=5 {
        store.append(&StoredEvent::new(seq, "{}")).await.unwrap();
    }
    let seqs: Vec<u64> = store
        .replay()
        .await
        .unwrap()
        .iter()
        .map(|e| e.seq)
        .collect();
    assert_eq!(seqs, [3, 4, 5]);
}

#[test]
fn a_file_store_creates_missing_directories() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("var/rustlineage/lineage.jsonl");
    JsonlStore::open(&path).unwrap();
    assert!(path.exists());
}
