//! The model keeps what it does not know, reads what it does, and parses events by shape.

use rustlineage::facets::{ErrorMessage, Schema, SchemaField, Sql};
use rustlineage::{Dataset, DatasetEvent, Event, Job, JobEvent, RunEvent};
use serde_json::{Value, json};
use uuid::Uuid;

const PRODUCER: &str = "https://example.test/producer";

fn round_trip(event: &Event) -> Value {
    let value = serde_json::to_value(event).unwrap();
    let parsed: Event = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(&parsed, event, "the parsed event differs from the original");
    value
}

#[test]
fn run_event_round_trips_with_typed_facets() {
    let event: Event = RunEvent::complete(
        Uuid::now_v7(),
        Job::new("ns", "job").with(Sql::new("select 1")),
    )
    .input(Dataset::postgres("db:5432", "app.public.orders"))
    .output(Dataset::s3("lake", "orders").with(Schema::from_fields([("id", "BIGINT")])))
    .with_producer(PRODUCER)
    .into();
    let value = round_trip(&event);
    assert_eq!(value["eventType"], "COMPLETE");
    assert_eq!(value["job"]["facets"]["sql"]["_producer"], PRODUCER);
    assert_eq!(
        value["outputs"][0]["facets"]["schema"]["fields"][0]["name"],
        "id"
    );
}

#[test]
fn job_and_dataset_events_round_trip() {
    round_trip(
        &JobEvent::new(Job::new("ns", "job"))
            .with_producer(PRODUCER)
            .into(),
    );
    round_trip(
        &DatasetEvent::new(Dataset::new("ns", "ds"))
            .with_producer(PRODUCER)
            .into(),
    );
}

#[test]
fn unknown_members_and_facets_survive_a_round_trip() {
    let raw = json!({
        "eventType": "START",
        "eventTime": "2026-05-29T00:00:00Z",
        "run": {"runId": Uuid::now_v7(), "futureRunField": 1, "facets": {
            "vendor_custom": {"_producer": PRODUCER, "_schemaURL": "https://example.test/f.json", "x": [1, 2]}
        }},
        "job": {"namespace": "ns", "name": "job"},
        "producer": PRODUCER,
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
        "futureTopLevel": {"nested": true}
    });
    let event: Event = serde_json::from_value(raw.clone()).unwrap();
    assert_eq!(serde_json::to_value(&event).unwrap(), raw);
}

#[test]
fn deleted_facets_read_as_absent_and_are_kept() {
    let raw = json!({
        "eventTime": "2026-05-29T00:00:00Z",
        "dataset": {"namespace": "ns", "name": "ds", "facets": {
            "schema": {"_producer": PRODUCER, "_schemaURL": "https://example.test/s.json", "_deleted": true}
        }},
        "producer": PRODUCER,
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent"
    });
    let Event::Dataset(event) = serde_json::from_value(raw.clone()).unwrap() else {
        panic!("expected a dataset event");
    };
    assert_eq!(event.dataset.facet::<Schema>().unwrap(), None);
    assert_eq!(serde_json::to_value(Event::Dataset(event)).unwrap(), raw);
}

#[test]
fn a_wrong_shaped_facet_is_an_error_naming_the_key() {
    let mut dataset = Dataset::new("ns", "ds");
    dataset
        .facets
        .insert("schema", json!({"fields": "not a list"}));
    let err = dataset.facet::<Schema>().unwrap_err();
    assert_eq!(err.key, "schema");
    assert!(err.to_string().contains("schema"), "{err}");
}

#[test]
fn set_facet_fills_schema_url_and_with_producer_fills_producer() {
    let mut job = Job::new("ns", "job");
    job.set_facet(Sql::new("select 1"));
    let event = JobEvent::new(job).with_producer(PRODUCER);
    let sql = event.job.facets.get_raw("sql").unwrap();
    assert!(
        sql["_schemaURL"]
            .as_str()
            .unwrap()
            .ends_with("SQLJobFacet.json#/$defs/SQLJobFacet")
    );
    assert_eq!(sql["_producer"], PRODUCER);
}

#[test]
fn with_producer_keeps_an_existing_facet_producer() {
    let mut dataset = Dataset::new("ns", "ds");
    dataset.facets.insert(
        "schema",
        json!({"_producer": "https://other.test", "_schemaURL": "https://example.test/s.json", "fields": []}),
    );
    let event = DatasetEvent::new(dataset).with_producer(PRODUCER);
    assert_eq!(
        event.dataset.facets.get_raw("schema").unwrap()["_producer"],
        "https://other.test"
    );
}

#[test]
fn event_time_keeps_offsets_and_nanoseconds_as_instants() {
    for (time, expected) in [
        ("2026-05-29T02:00:00+02:00", "2026-05-29T00:00:00Z"),
        (
            "2026-05-29T00:00:00.123456789Z",
            "2026-05-29T00:00:00.123456789Z",
        ),
    ] {
        let raw = json!({
            "eventTime": time,
            "job": {"namespace": "ns", "name": "job"},
            "producer": PRODUCER,
            "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent"
        });
        let event: Event = serde_json::from_value(raw).unwrap();
        assert_eq!(
            event.event_time(),
            expected.parse::<jiff::Timestamp>().unwrap(),
            "{time}"
        );
    }
}

#[test]
fn error_message_facet_carries_the_source_chain() {
    let io = std::io::Error::other("disk full");
    let facet = ErrorMessage::from_error(&io);
    assert!(facet.message.contains("disk full"));
    let value = serde_json::to_value(&facet).unwrap();
    assert_eq!(value["programmingLanguage"], "RUST");
}

#[test]
fn schema_fields_nest() {
    let schema = Schema::from_fields([("id", "BIGINT")]);
    assert_eq!(schema.fields, vec![SchemaField::new("id", "BIGINT")]);
}

fn parse_err(value: Value) -> String {
    serde_json::from_value::<Event>(value)
        .unwrap_err()
        .to_string()
}

#[test]
fn ambiguous_or_shapeless_payloads_are_rejected_with_a_reason() {
    let base = json!({
        "eventTime": "2026-05-29T00:00:00Z",
        "producer": PRODUCER,
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json"
    });
    let with = |extra: Value| {
        let mut v = base.clone();
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        v
    };
    let job = json!({"namespace": "ns", "name": "job"});
    let ds = json!({"namespace": "ns", "name": "ds"});
    let run = json!({"runId": Uuid::now_v7()});

    assert!(
        parse_err(with(json!({"run": run, "job": job, "dataset": ds})))
            .contains("must not have a `dataset`")
    );
    assert!(parse_err(with(json!({"job": job, "dataset": ds}))).contains("must not have a `job`"));
    assert!(
        parse_err(with(json!({"eventType": "START", "run": run}))).contains("must have a `job`")
    );
    assert!(parse_err(base.clone()).contains("not an OpenLineage event"));
    assert!(parse_err(json!([1])).contains("JSON object"));
}

#[test]
fn shape_wins_over_the_schema_url() {
    let event: Event = serde_json::from_value(json!({
        "eventType": "START",
        "eventTime": "2026-05-29T00:00:00Z",
        "run": {"runId": Uuid::now_v7()},
        "job": {"namespace": "ns", "name": "job"},
        "producer": PRODUCER,
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent"
    }))
    .unwrap();
    assert!(matches!(event, Event::Run(_)));
}
