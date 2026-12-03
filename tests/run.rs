//! The run guard: START, then COMPLETE, FAIL or ABORT; `scope`; parents; dropped runs.
#![cfg(feature = "testing")]

mod common;

use common::Logs;
use rustlineage::facets::{ErrorMessage, NominalTime, Parent};
use rustlineage::{Dataset, EventType, testing};

#[tokio::test]
async fn start_then_complete_carries_datasets_and_facets() {
    let (client, recorder) = testing::client();
    let mut run = client
        .run("analytics", "daily_sales")
        .input(Dataset::postgres("db:5432", "shop.public.sales"))
        .facet(NominalTime::new(jiff::Timestamp::UNIX_EPOCH, None))
        .start()
        .await
        .unwrap();
    run.output(Dataset::s3("lake", "agg/daily_sales"));
    let id = run.id();
    run.complete().await.unwrap();

    let recorded = recorder.single_run("analytics", "daily_sales");
    assert_eq!(recorded.id(), id);
    assert_eq!(
        recorded.event_types(),
        [EventType::Start, EventType::Complete]
    );
    assert_eq!(recorded.inputs(), ["postgres://db:5432/shop.public.sales"]);
    assert_eq!(recorded.outputs(), ["s3://lake/agg/daily_sales"]);
    assert!(recorded.completed());
    for event in recorded.events() {
        assert!(
            event.run.facet::<NominalTime>().unwrap().is_some(),
            "run facets ride on every event"
        );
    }
    recorder.assert_valid();
    recorder.assert_all_finished();
}

#[derive(Debug, thiserror::Error)]
#[error("loading sales failed")]
struct Outer(#[source] std::io::Error);

#[tokio::test]
async fn fail_records_the_error_and_its_causes() {
    let (client, recorder) = testing::client();
    let run = client
        .run("analytics", "daily_sales")
        .start()
        .await
        .unwrap();
    let error = Outer(std::io::Error::other("disk full"));
    run.fail(&error).await.unwrap();

    let recorded = recorder.single_run("analytics", "daily_sales");
    assert!(recorded.failed());
    let facet: ErrorMessage = recorded
        .events()
        .last()
        .unwrap()
        .run
        .facet()
        .unwrap()
        .unwrap();
    assert!(
        facet.message.contains("loading sales failed"),
        "{}",
        facet.message
    );
    assert!(
        facet.stack_trace.unwrap_or_default().contains("disk full"),
        "the cause chain is kept"
    );
    assert_eq!(facet.programming_language, "RUST");
    recorder.assert_valid();
}

#[tokio::test]
async fn abort_ends_the_run() {
    let (client, recorder) = testing::client();
    client
        .run("ns", "job")
        .start()
        .await
        .unwrap()
        .abort()
        .await
        .unwrap();
    assert_eq!(
        recorder.single_run("ns", "job").event_types(),
        [EventType::Start, EventType::Abort]
    );
    recorder.assert_all_finished();
}

#[tokio::test]
async fn running_sends_an_intermediate_event() {
    let (client, recorder) = testing::client();
    let run = client.run("ns", "job").start().await.unwrap();
    run.running().await.unwrap();
    run.complete().await.unwrap();
    assert_eq!(
        recorder.single_run("ns", "job").event_types(),
        [EventType::Start, EventType::Running, EventType::Complete]
    );
}

#[tokio::test]
async fn scope_completes_on_ok_and_returns_the_value() {
    let (client, recorder) = testing::client();
    let rows = client
        .run("ns", "job")
        .scope(async |run| {
            run.output(Dataset::new("ns", "out"));
            Ok::<_, std::io::Error>(42)
        })
        .await
        .unwrap();
    assert_eq!(rows, 42);
    let recorded = recorder.single_run("ns", "job");
    assert!(recorded.completed());
    assert_eq!(recorded.outputs(), ["ns/out"]);
}

#[tokio::test]
async fn scope_fails_on_err_and_returns_the_error_unchanged() {
    let (client, recorder) = testing::client();
    let result = client
        .run("ns", "job")
        .scope(async |_| Err::<(), _>(std::io::Error::other("boom")))
        .await;
    assert_eq!(result.unwrap_err().to_string(), "boom");
    let recorded = recorder.single_run("ns", "job");
    assert!(recorded.failed());
    let facet: ErrorMessage = recorded
        .events()
        .last()
        .unwrap()
        .run
        .facet()
        .unwrap()
        .unwrap();
    assert_eq!(facet.message, "boom");
}

#[tokio::test]
async fn scope_returns_the_body_result_when_lineage_fails() {
    let client = rustlineage::Client::builder()
        .url("http://127.0.0.1:9") // nothing listens on the discard port
        .retry(rustlineage::RetryPolicy::none())
        .build()
        .unwrap();
    let value = client
        .run("ns", "job")
        .scope(async |_| Ok::<_, std::io::Error>("done"))
        .await
        .unwrap();
    assert_eq!(value, "done");
    assert_eq!(
        client.stats().failed,
        2,
        "START and COMPLETE were counted as failed"
    );
}

#[tokio::test]
async fn scope_logs_an_event_it_could_not_send() {
    let logs = Logs::capture();
    let (client, recorder) = testing::client();
    // An empty job name breaks the spec: the events fail validation and are never sent.
    let value = client
        .run("ns", "")
        .scope(async |_| Ok::<_, std::io::Error>(7))
        .await
        .unwrap();
    assert_eq!(value, 7);
    assert!(recorder.events().is_empty());
    let text = logs.text();
    assert_eq!(text.matches("lineage event not sent").count(), 2, "{text}");
    assert!(text.contains("job.name"), "{text}");
}

#[tokio::test]
async fn a_child_run_points_at_its_parent_and_the_root() {
    let (client, recorder) = testing::client();
    let root = client.run("ns", "dag").start().await.unwrap();
    let task = client
        .run("ns", "task")
        .parent(&root)
        .start()
        .await
        .unwrap();
    let step = client
        .run("ns", "step")
        .parent(&task)
        .start()
        .await
        .unwrap();
    let (root_id, task_id) = (root.id(), task.id());
    step.complete().await.unwrap();
    task.complete().await.unwrap();
    root.complete().await.unwrap();

    let step = recorder.single_run("ns", "step");
    let parent: Parent = step.events()[0].run.facet().unwrap().unwrap();
    assert_eq!(parent.run.run_id, task_id);
    assert_eq!(parent.job.name, "task");
    let root_facet = parent.root.expect("the root is set");
    assert_eq!(root_facet.run.run_id, root_id);
    assert_eq!(root_facet.job.name, "dag");
    recorder.assert_valid();
    recorder.assert_all_finished();
}

#[tokio::test]
#[should_panic(expected = "never finished: ns/job")]
async fn a_dropped_run_is_reported() {
    let (client, recorder) = testing::client();
    let run = client.run("ns", "job").start().await.unwrap();
    drop(run);
    recorder.assert_all_finished();
}

#[tokio::test]
async fn an_explicit_run_id_is_used() {
    let (client, recorder) = testing::client();
    let id = uuid::Uuid::now_v7();
    client
        .run("ns", "job")
        .id(id)
        .start()
        .await
        .unwrap()
        .complete()
        .await
        .unwrap();
    assert_eq!(recorder.single_run("ns", "job").id(), id);
}
