//! The client against the real server, in process: what needs no scripted fault.
#![cfg(all(feature = "server", feature = "testing"))]

use rustlineage::facets::{ErrorMessage, Schema};
use rustlineage::{
    Client, Dataset, Error, EventType, HttpTransport, Job, RunEvent, Transport, testing,
};
use uuid::Uuid;

#[tokio::test]
async fn the_transport_is_usable_on_its_own() {
    let server = testing::server().await;
    let http = HttpTransport::builder(&server.url).build().unwrap();
    let event =
        RunEvent::start(Uuid::now_v7(), Job::new("ns", "job")).with_producer("https://example.com");
    http.send(&event.into()).await.unwrap();
    assert_eq!(server.lineage.events(0, 10).len(), 1);
}

#[tokio::test]
async fn an_invalid_event_is_not_sent() {
    let server = testing::server().await;
    let client = Client::builder().url(&server.url).build().unwrap();
    let error = client
        .emit(RunEvent::start(Uuid::now_v7(), Job::new("", "job")))
        .await
        .unwrap_err();
    let Error::Validation(problems) = &error else {
        panic!("{error:?}")
    };
    assert!(error.to_string().contains("job.namespace"), "{error}");
    assert!(!problems.is_empty());
    assert!(server.lineage.events(0, 10).is_empty());
}

#[tokio::test]
async fn an_oversized_event_is_refused_before_sending() {
    let server = testing::server().await;
    let client = Client::builder().url(&server.url).build().unwrap();
    let wide = Schema::from_fields((0..200_000).map(|i| (format!("column_number_{i}"), "VARCHAR")));
    let event = RunEvent::start(Uuid::now_v7(), Job::new("ns", "job"))
        .input(Dataset::new("ns", "wide").with(wide));
    let error = client.emit(event).await.unwrap_err();
    let Error::PayloadTooLarge { size, limit } = error else {
        panic!("{error:?}")
    };
    assert!(size > limit && limit == 8 * 1024 * 1024);
    assert!(server.lineage.events(0, 10).is_empty());
}

#[tokio::test]
async fn a_failed_scope_shows_as_a_failed_run_with_its_error() {
    let server = testing::server().await;
    let client = Client::builder().url(&server.url).build().unwrap();
    let result: Result<(), std::io::Error> = client
        .run("analytics", "daily_sales")
        .input(Dataset::postgres("db:5432", "shop.public.sales"))
        .scope(async |_run| Err(std::io::Error::other("source table is locked")))
        .await;
    assert!(result.is_err());
    let job = server.lineage.job("analytics", "daily_sales").unwrap();
    let run = server.lineage.run(job.runs[0].id).unwrap();
    assert_eq!(run.summary.state, EventType::Fail);
    assert_eq!(run.inputs[0].namespace, "postgres://db:5432");
    let message: ErrorMessage = serde_json::from_value(run.facets["errorMessage"].clone()).unwrap();
    assert!(
        message.message.contains("source table is locked"),
        "{message:?}"
    );
}
