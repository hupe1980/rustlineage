//! Hostile input stays bounded and the server keeps answering.
#![cfg(all(feature = "server", feature = "testing"))]

use rustlineage::facets::{ColumnLineage, InputField};
use rustlineage::server::{Error, GraphQuery, Limits, Lineage, MemoryStore};
use rustlineage::{Dataset, Event, Job, RunEvent, testing};
use serde_json::{Value, json};
use std::io::Write;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

fn event(e: RunEvent) -> Event {
    e.with_producer("https://example.com").into()
}

fn start(job: &str) -> Event {
    event(RunEvent::start(Uuid::now_v7(), Job::new("ns", job)))
}

async fn post(url: &str, body: Vec<u8>, gzip: bool) -> u16 {
    let mut request = reqwest::Client::new()
        .post(format!("{url}/api/v1/lineage"))
        .header("content-type", "application/json")
        .body(body);
    if gzip {
        request = request.header("content-encoding", "gzip");
    }
    request.send().await.unwrap().status().as_u16()
}

async fn still_serving(url: &str) {
    let body = serde_json::to_vec(&start("after")).unwrap();
    assert_eq!(post(url, body, false).await, 201);
}

#[tokio::test]
async fn an_oversized_body_is_refused_from_its_length_alone() {
    // Only the headers: the server answers from Content-Length without waiting for the body. (A
    // client writing the whole body may see the connection closed under it instead of the 413.)
    let server = testing::server().await;
    let address = server.url.trim_start_matches("http://");
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let length = 5 * 1024 * 1024;
    socket
        .write_all(format!("POST /api/v1/lineage HTTP/1.1\r\nhost: x\r\ncontent-type: application/json\r\ncontent-length: {length}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut answer = vec![0; 64];
    let n = socket.read(&mut answer).await.unwrap();
    assert!(
        String::from_utf8_lossy(&answer[..n]).starts_with("HTTP/1.1 413"),
        "{:?}",
        String::from_utf8_lossy(&answer[..n])
    );
    still_serving(&server.url).await;
}

#[tokio::test]
async fn an_oversized_chunked_body_is_refused_without_reading_it_all() {
    let server = testing::server().await;
    let address = server.url.trim_start_matches("http://");
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket
        .write_all(b"POST /api/v1/lineage HTTP/1.1\r\nhost: x\r\ncontent-type: application/json\r\ntransfer-encoding: chunked\r\n\r\n")
        .await
        .unwrap();
    let chunk = vec![b' '; 1024 * 1024];
    let mut sent = 0;
    // Keep sending past the limit; the server answers once it has seen too much.
    for _ in 0..16 {
        let header = format!("{:x}\r\n", chunk.len());
        if socket.write_all(header.as_bytes()).await.is_err()
            || socket.write_all(&chunk).await.is_err()
            || socket.write_all(b"\r\n").await.is_err()
        {
            break;
        }
        sent += 1;
    }
    let mut answer = vec![0; 64];
    let n = socket.read(&mut answer).await.unwrap();
    assert!(
        String::from_utf8_lossy(&answer[..n]).starts_with("HTTP/1.1 413"),
        "after {sent} MiB: {:?}",
        String::from_utf8_lossy(&answer[..n])
    );
    still_serving(&server.url).await;
}

#[tokio::test]
async fn a_gzip_bomb_stops_at_the_limit() {
    let server = testing::server().await;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    let zeros = vec![b' '; 1024 * 1024];
    for _ in 0..64 {
        gz.write_all(&zeros).unwrap();
    }
    let bomb = gz.finish().unwrap();
    // Small on the wire, under the limit; 64 MiB once inflated.
    assert!(bomb.len() < 1024 * 1024, "{} bytes", bomb.len());
    let started = Instant::now();
    assert_eq!(post(&server.url, bomb.clone(), true).await, 413);
    let batch = reqwest::Client::new()
        .post(format!("{}/api/v1/lineage/batch", server.url))
        .header("content-type", "application/json")
        .header("content-encoding", "gzip")
        .body(bomb);
    assert_eq!(batch.send().await.unwrap().status(), 413);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    still_serving(&server.url).await;
}

#[tokio::test]
async fn deep_nesting_is_refused() {
    let server = testing::server().await;
    let mut body = serde_json::to_value(start("deep")).unwrap();
    body["run"]["facets"] = json!({"x": "NESTED"});
    let nested = format!("{}1{}", "[".repeat(10_000), "]".repeat(10_000));
    let text = body.to_string().replacen("\"NESTED\"", &nested, 1);
    assert_eq!(post(&server.url, text.into_bytes(), false).await, 400);
    still_serving(&server.url).await;
}

#[tokio::test]
async fn too_many_facets_are_refused() {
    let lineage = Lineage::open_with(
        MemoryStore::new(),
        Limits {
            max_facets: 10,
            ..Limits::default()
        },
    )
    .await
    .unwrap();
    let mut job = Job::new("ns", "wide");
    for i in 0..11 {
        job.facets.insert(
            format!("custom{i}"),
            json!({"_producer": "https://example.com", "_schemaURL": "https://example.com/f.json"}),
        );
    }
    let error = lineage
        .ingest(event(RunEvent::start(Uuid::now_v7(), job)))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::TooLarge(m) if m.contains("11 facets")),
        "{error:?}"
    );
    assert!(lineage.namespaces().is_empty());
}

#[tokio::test]
async fn too_many_column_edges_are_refused() {
    let limits = Limits {
        max_column_edges: 100,
        ..Limits::default()
    };
    let lineage = Lineage::open_with(MemoryStore::new(), limits)
        .await
        .unwrap();
    let inputs = (0..101).map(|i| InputField::new("db", "t", format!("c{i}")));
    let wide = Dataset::new("db", "out").with(ColumnLineage::default().field("all", inputs));
    let error = lineage
        .ingest(event(
            RunEvent::complete(Uuid::now_v7(), Job::new("ns", "j")).output(wide),
        ))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::TooLarge(m) if m.contains("102 lineage sources")),
        "{error:?}"
    );
}

#[tokio::test]
async fn retention_caps_runs_events_and_recent() {
    let limits = Limits {
        runs_per_job: 3,
        events_per_run: 2,
        recent_events: 4,
        ..Limits::default()
    };
    let lineage = Lineage::open_with(MemoryStore::new(), limits)
        .await
        .unwrap();
    let mut first = None;
    for _ in 0..5 {
        let id = Uuid::now_v7();
        first.get_or_insert(id);
        lineage
            .ingest(event(RunEvent::start(id, Job::new("ns", "job"))))
            .await
            .unwrap();
    }
    let job = lineage.job("ns", "job").unwrap();
    assert_eq!(job.runs.len(), 3);
    assert!(
        lineage.run(first.unwrap()).is_none(),
        "the oldest run is forgotten"
    );

    let id = job.runs[0].id;
    for e in [
        RunEvent::running(id, Job::new("ns", "job")),
        RunEvent::complete(id, Job::new("ns", "job")),
    ] {
        lineage.ingest(event(e)).await.unwrap();
    }
    let run = lineage.run(id).unwrap();
    assert_eq!(run.events.len(), 2);
    assert_eq!(run.summary.state, rustlineage::EventType::Complete);
    let recent: Vec<u64> = lineage.events(0, 100).iter().map(|e| e.seq).collect();
    assert_eq!(recent, [4, 5, 6, 7]);
}

#[tokio::test]
async fn a_large_graph_is_cut_and_says_so() {
    let lineage = Lineage::open_with(
        MemoryStore::new(),
        Limits {
            graph_nodes: 10,
            ..Limits::default()
        },
    )
    .await
    .unwrap();
    let mut e = RunEvent::complete(Uuid::now_v7(), Job::new("ns", "fan"));
    for i in 0..50 {
        e = e.input(Dataset::new("db", format!("t{i}")));
    }
    lineage.ingest(event(e)).await.unwrap();
    let graph = lineage
        .graph(&GraphQuery::job("ns", "fan").depth(100))
        .unwrap();
    assert_eq!(graph.nodes.len(), 10);
    assert!(graph.truncated);
}

#[tokio::test]
async fn a_slow_subscriber_never_delays_ingest() {
    let limits = Limits {
        stream_buffer: 8,
        ..Limits::default()
    };
    let lineage = Lineage::open_with(MemoryStore::new(), limits)
        .await
        .unwrap();
    let mut never_read = lineage.subscribe();
    let started = Instant::now();
    for i in 0..1_000 {
        lineage.ingest(start(&format!("job{i}"))).await.unwrap();
    }
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    let lag = never_read.recv().await.unwrap_err();
    assert!(
        matches!(lag, tokio::sync::broadcast::error::RecvError::Lagged(992)),
        "{lag:?}"
    );
}

#[tokio::test]
async fn ingest_body_values_round_trip_unchanged() {
    let server = testing::server().await;
    // Pretty-printed, with an unknown top-level member: kept as sent, on one line.
    let mut body: Value = serde_json::to_value(start("raw")).unwrap();
    body["x-vendor"] = json!({"keep": [1, 2.50]});
    let pretty = serde_json::to_string_pretty(&body).unwrap();
    assert_eq!(
        post(&server.url, pretty.clone().into_bytes(), false).await,
        201
    );
    let stored = &server.lineage.events(0, 1)[0].json;
    assert!(!stored.contains('\n'));
    assert_eq!(serde_json::from_str::<Value>(stored).unwrap(), body);
}

#[tokio::test]
async fn graph_depth_is_capped_at_20() {
    let lineage = Lineage::in_memory();
    // A chain of 30 jobs: d0 → j0 → d1 → j1 → … → d30.
    for i in 0..30 {
        let e = RunEvent::complete(Uuid::now_v7(), Job::new("ns", format!("j{i}")))
            .input(Dataset::new("db", format!("d{i}")))
            .output(Dataset::new("db", format!("d{}", i + 1)));
        lineage.ingest(event(e)).await.unwrap();
    }
    let graph = lineage
        .graph(&GraphQuery::dataset("db", "d0").depth(1000))
        .unwrap();
    assert_eq!(graph.nodes.len(), 21, "the start and 20 hops");
    assert!(!graph.truncated);
}

#[tokio::test]
async fn a_batch_past_the_limit_is_refused() {
    let limits = Limits {
        max_batch: 2,
        ..Limits::default()
    };
    let lineage = Lineage::open_with(MemoryStore::new(), limits)
        .await
        .unwrap();
    let batch = serde_json::to_vec(&[start("a"), start("b"), start("c")]).unwrap();
    let error = lineage.ingest_batch(&batch).await.unwrap_err();
    assert!(matches!(error, Error::TooLarge(_)), "{error:?}");
    assert!(lineage.events(0, 10).is_empty());
}

#[tokio::test]
async fn sources_in_lineage_facets_count_against_the_limit() {
    let limits = Limits {
        max_column_edges: 3,
        ..Limits::default()
    };
    let lineage = Lineage::open_with(MemoryStore::new(), limits)
        .await
        .unwrap();
    let mut event = serde_json::to_value(start("a")).unwrap();
    let inputs: Vec<_> = (0..4)
        .map(|i| json!({"namespace": "ns", "name": format!("in{i}"), "type": "DATASET"}))
        .collect();
    event["run"]["facets"] = json!({});
    event["job"]["facets"]["lineage"] = json!({
        "_producer": "https://example.com",
        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/LineageJobFacet.json",
        "entries": [{"namespace": "ns", "name": "out", "type": "DATASET", "inputs": inputs}]
    });
    let error = lineage
        .ingest_json(event.to_string().as_bytes())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::TooLarge(_)), "{error:?}");
    assert!(lineage.namespaces().is_empty());
}
