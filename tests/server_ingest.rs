//! Ingest over HTTP: any producer, gzip, refused events, retries stored once.
#![cfg(all(feature = "server", feature = "testing"))]

use rustlineage::server::Ingested;
use rustlineage::{Client, Dataset, Job, RunEvent, testing};
use serde_json::{Value, json};
use std::io::Write;
use uuid::Uuid;

fn event(run: Uuid) -> Value {
    json!({
        "eventType": "START",
        "eventTime": "2026-12-03T10:00:00Z",
        "run": {"runId": run},
        "job": {"namespace": "analytics", "name": "daily_sales"},
        "inputs": [{"namespace": "postgres://db:5432", "name": "shop.public.sales"}],
        "producer": "https://github.com/OpenLineage/OpenLineage/tree/1.55.0/client/python",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
    })
}

async fn post(url: &str, body: Vec<u8>, headers: &[(&str, &str)]) -> (u16, Value) {
    let mut request = reqwest::Client::new()
        .post(format!("{url}/api/v1/lineage"))
        .body(body);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap_or(Value::Null))
}

const JSON: (&str, &str) = ("content-type", "application/json");

#[tokio::test]
async fn the_rust_client_delivers_to_the_server() {
    let server = testing::server().await;
    let client = Client::builder().url(&server.url).build().unwrap();
    client
        .run("analytics", "daily_sales")
        .input(Dataset::postgres("db:5432", "shop.public.sales"))
        .start()
        .await
        .unwrap()
        .complete()
        .await
        .unwrap();
    let job = server.lineage.job("analytics", "daily_sales").unwrap();
    assert_eq!(job.runs.len(), 1);
    assert_eq!(job.runs[0].state, rustlineage::EventType::Complete);
    assert_eq!(job.summary.inputs[0].namespace, "postgres://db:5432");
}

#[tokio::test]
async fn a_python_shaped_post_is_answered_201() {
    // What the Python client sends with its default HTTP configuration.
    let server = testing::server().await;
    let body = event(Uuid::now_v7()).to_string().into_bytes();
    let (status, answer) = post(&server.url, body, &[JSON]).await;
    assert_eq!((status, answer), (201, json!({"seq": 1})));
}

#[tokio::test]
async fn gzip_bodies_are_accepted() {
    let server = testing::server().await;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(event(Uuid::now_v7()).to_string().as_bytes())
        .unwrap();
    let (status, _) = post(
        &server.url,
        gz.finish().unwrap(),
        &[JSON, ("content-encoding", "gzip")],
    )
    .await;
    assert_eq!(status, 201);
}

#[tokio::test]
async fn an_invalid_event_is_refused_with_every_path() {
    let server = testing::server().await;
    let mut body = event(Uuid::now_v7());
    body["job"]["namespace"] = json!("");
    body["producer"] = json!("not a uri");
    let (status, answer) = post(&server.url, body.to_string().into_bytes(), &[JSON]).await;
    assert_eq!(status, 400);
    let paths: Vec<&str> = answer["problems"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["path"].as_str().unwrap())
        .collect();
    assert_eq!(paths, ["producer", "job.namespace"]);
    assert!(server.lineage.namespaces().is_empty());
}

#[tokio::test]
async fn not_json_is_refused() {
    let server = testing::server().await;
    let (status, answer) = post(&server.url, b"{not json".to_vec(), &[JSON]).await;
    assert_eq!(status, 400);
    assert!(
        answer["error"]
            .as_str()
            .unwrap()
            .contains("not an OpenLineage event")
    );
    let (status, _) = post(
        &server.url,
        b"<xml/>".to_vec(),
        &[("content-type", "text/xml")],
    )
    .await;
    assert_eq!(status, 415);
    let (status, _) = post(
        &server.url,
        b"{}".to_vec(),
        &[JSON, ("content-encoding", "br")],
    )
    .await;
    assert_eq!(status, 415);
}

#[tokio::test]
async fn a_retried_event_is_stored_once() {
    let server = testing::server().await;
    let body = event(Uuid::now_v7()).to_string().into_bytes();
    let (first, _) = post(&server.url, body.clone(), &[JSON]).await;
    let (again, answer) = post(&server.url, body, &[JSON]).await;
    assert_eq!((first, again), (201, 200));
    assert_eq!(answer, json!({"duplicate": true}));
    assert_eq!(server.lineage.events(0, 100).len(), 1);
}

#[tokio::test]
async fn the_same_run_and_time_with_another_type_is_not_a_duplicate() {
    let lineage = rustlineage::server::Lineage::in_memory();
    let run = Uuid::now_v7();
    let job = Job::new("ns", "job");
    let at: jiff::Timestamp = "2026-12-03T10:00:00Z".parse().unwrap();
    let start = RunEvent::start(run, job.clone())
        .at(at)
        .with_producer("https://example.com");
    let done = RunEvent::complete(run, job)
        .at(at)
        .with_producer("https://example.com");
    assert_eq!(
        lineage.ingest(start.into()).await.unwrap(),
        Ingested::Stored(1)
    );
    assert_eq!(
        lineage.ingest(done.into()).await.unwrap(),
        Ingested::Stored(2)
    );
}

#[tokio::test]
async fn job_and_dataset_events_are_indexed() {
    let server = testing::server().await;
    let job = json!({
        "eventTime": "2026-12-03T10:00:00Z",
        "job": {"namespace": "analytics", "name": "planned", "facets": {}},
        "outputs": [{"namespace": "s3://lake", "name": "planned_out"}],
        "producer": "https://example.com",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent"
    });
    let dataset = json!({
        "eventTime": "2026-12-03T10:00:00Z",
        "dataset": {"namespace": "s3://lake", "name": "standalone"},
        "producer": "https://example.com",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent"
    });
    for body in [&job, &dataset, &job] {
        post(&server.url, body.to_string().into_bytes(), &[JSON]).await;
    }
    assert_eq!(
        server.lineage.events(0, 100).len(),
        2,
        "the repeated job event is a duplicate"
    );
    let planned = server.lineage.job("analytics", "planned").unwrap();
    assert_eq!(planned.summary.outputs[0].name, "planned_out");
    assert!(planned.runs.is_empty());
    assert!(server.lineage.dataset("s3://lake", "standalone").is_some());
}

#[tokio::test]
async fn another_event_of_the_same_run_type_and_time_is_kept() {
    let server = testing::server().await;
    let first = event(Uuid::now_v7());
    let mut second = first.clone();
    second["outputs"] = json!([{"namespace": "s3://lake", "name": "daily"}]);
    for body in [&first, &second] {
        let body = body.to_string().into_bytes();
        assert_eq!(post(&server.url, body, &[JSON]).await.0, 201);
    }
    assert_eq!(server.lineage.events(0, 10).len(), 2);
    let job = server.lineage.job("analytics", "daily_sales").unwrap();
    assert_eq!(job.summary.outputs[0].name, "daily");
}

#[tokio::test]
async fn a_batch_keeps_the_good_events_and_names_the_bad() {
    let server = testing::server().await;
    let url = format!("{}/api/v1/lineage", server.url);
    let good = event(Uuid::now_v7());
    let mut invalid = event(Uuid::now_v7());
    invalid["job"]["name"] = json!("");
    let batch = json!([good, {"not": "an event"}, invalid, event(Uuid::now_v7()), good]);
    let (status, report) = post_batch(&url, &batch, false).await;
    assert_eq!(status, 200);
    assert_eq!(report["status"], "partial_success");
    assert_eq!(
        report["summary"],
        json!({"received": 5, "successful": 3, "failed": 2, "retriable": 0, "non_retriable": 2})
    );
    assert_eq!(report["failed_events"][0]["index"], 1);
    assert_eq!(report["failed_events"][1]["index"], 2);
    let reason = report["failed_events"][1]["reason"].as_str().unwrap();
    assert!(reason.contains("job.name"), "{reason}");
    assert_eq!(
        server.lineage.events(0, 10).len(),
        2,
        "the repeated one is stored once"
    );
}

#[tokio::test]
async fn batches_all_good_empty_all_bad_and_not_an_array() {
    let server = testing::server().await;
    let url = format!("{}/api/v1/lineage", server.url);
    let good = json!([event(Uuid::now_v7()), event(Uuid::now_v7())]);
    let (status, report) = post_batch(&url, &good, true).await;
    assert_eq!((status, &report["status"]), (200, &json!("success")));
    let (status, report) = post_batch(&url, &json!([]), false).await;
    assert_eq!((status, &report["summary"]["received"]), (200, &json!(0)));
    let (status, report) = post_batch(&url, &json!([1, {}]), false).await;
    assert_eq!((status, &report["status"]), (400, &json!("failure")));
    assert_eq!(report["failed_events"].as_array().unwrap().len(), 2);
    let (status, _) = post_batch(&url, &event(Uuid::now_v7()), false).await;
    assert_eq!(status, 400);
    assert_eq!(server.lineage.events(0, 10).len(), 2);
}

async fn post_batch(url: &str, batch: &Value, gzip: bool) -> (u16, Value) {
    let mut body = batch.to_string().into_bytes();
    let mut request = reqwest::Client::new()
        .post(format!("{url}/batch"))
        .header("content-type", "application/json");
    if gzip {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&body).unwrap();
        body = encoder.finish().unwrap();
        request = request.header("content-encoding", "gzip");
    }
    let response = request.body(body).send().await.unwrap();
    (
        response.status().as_u16(),
        response.json().await.unwrap_or(Value::Null),
    )
}
