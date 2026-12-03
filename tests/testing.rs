//! The recorder: assertions by job, schema checks with paths, unfinished runs.
#![cfg(feature = "testing")]

use rustlineage::facets::Schema;
use rustlineage::{Dataset, Facet, Job, JobEvent, testing};
use serde_json::json;

#[tokio::test]
async fn valid_events_pass() {
    let (client, recorder) = testing::client();
    client
        .run("ns", "job")
        .output(Dataset::new("ns", "out").with(Schema::from_fields([("id", "BIGINT")])))
        .scope(async |_| Ok::<_, std::io::Error>(()))
        .await
        .unwrap();
    client
        .emit(JobEvent::new(Job::new("ns", "static")))
        .await
        .unwrap();
    assert_eq!(recorder.events().len(), 3);
    recorder.assert_valid();
}

#[tokio::test]
async fn an_invalid_official_facet_fails_with_its_path() {
    let (client, recorder) = testing::client();
    // A schema facet whose field lacks the required `name`, written raw so the model accepts it.
    let mut dataset = Dataset::new("ns", "out");
    dataset.facets.insert(
        "schema",
        json!({"_producer": "https://example.test", "_schemaURL": Schema::SCHEMA_URL, "fields": [{"type": "INT"}]}),
    );
    client
        .run("ns", "job")
        .output(dataset)
        .start()
        .await
        .unwrap()
        .complete()
        .await
        .unwrap();

    let panic = std::panic::catch_unwind(|| recorder.assert_valid()).unwrap_err();
    let message = panic.downcast_ref::<String>().unwrap();
    assert!(message.contains("/outputs/0/facets/schema"), "{message}");
    assert!(message.contains("name"), "{message}");
}

#[tokio::test]
async fn custom_facets_are_left_alone() {
    let (client, recorder) = testing::client();
    let mut dataset = Dataset::new("ns", "out");
    dataset.facets.insert(
        "acme",
        json!({"_producer": "https://example.test", "_schemaURL": "https://acme.test/AcmeFacet.json#/$defs/Acme", "x": 1}),
    );
    client
        .run("ns", "job")
        .output(dataset)
        .start()
        .await
        .unwrap()
        .complete()
        .await
        .unwrap();
    recorder.assert_valid();
}

#[tokio::test]
#[should_panic(expected = "no run of ns/missing was recorded; recorded jobs: [\"ns/job\"]")]
async fn single_run_names_the_recorded_jobs() {
    let (client, recorder) = testing::client();
    client
        .run("ns", "job")
        .start()
        .await
        .unwrap()
        .complete()
        .await
        .unwrap();
    recorder.single_run("ns", "missing");
}

#[tokio::test]
#[should_panic(expected = "has 2 runs")]
async fn single_run_refuses_two_runs() {
    let (client, recorder) = testing::client();
    for _ in 0..2 {
        client
            .run("ns", "job")
            .start()
            .await
            .unwrap()
            .complete()
            .await
            .unwrap();
    }
    recorder.single_run("ns", "job");
}

#[tokio::test]
async fn clear_forgets_events() {
    let (client, recorder) = testing::client();
    client
        .run("ns", "job")
        .start()
        .await
        .unwrap()
        .complete()
        .await
        .unwrap();
    recorder.clear();
    assert!(recorder.events().is_empty());
}
