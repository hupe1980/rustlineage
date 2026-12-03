//! The model alone: build, validate, write and read events with `default-features = false`.

use rustlineage::facets::{Schema, Sql};
use rustlineage::{Dataset, DatasetEvent, Event, Job, JobEvent, RunEvent};
use uuid::Uuid;

#[test]
fn the_model_works_without_the_client() {
    let job = Job::new("ns", "job").with(Sql::new("select 1"));
    let events: [Event; 3] = [
        RunEvent::complete(Uuid::now_v7(), job.clone())
            .output(Dataset::s3("lake", "t").with(Schema::from_fields([("id", "BIGINT")])))
            .into(),
        JobEvent::new(job).into(),
        DatasetEvent::new(Dataset::file("/tmp/t.csv")).into(),
    ];
    for event in events {
        let event = event.with_producer("https://example.test/producer");
        event.validate().unwrap();
        let parsed: Event = serde_json::from_str(&serde_json::to_string(&event).unwrap()).unwrap();
        assert_eq!(parsed, event);
    }
}
