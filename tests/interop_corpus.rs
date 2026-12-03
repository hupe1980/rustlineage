//! Events written by other OpenLineage clients parse, validate and round-trip unchanged.

use rustlineage::facets::{Parent, Schema};
use rustlineage::{Event, EventType};
use serde_json::Value;

const CORPUS: &[(&str, &str)] = &[
    (
        "python_usage_start",
        include_str!("interop_corpus/python_usage_start.json"),
    ),
    (
        "python_usage_complete",
        include_str!("interop_corpus/python_usage_complete.json"),
    ),
    (
        "python_usage_complete_no_outputs",
        include_str!("interop_corpus/python_usage_complete_no_outputs.json"),
    ),
    (
        "python_running_event",
        include_str!("interop_corpus/python_running_event.json"),
    ),
    (
        "python_dataset_event_with_schema",
        include_str!("interop_corpus/python_dataset_event_with_schema.json"),
    ),
    (
        "java_spark_start_with_facets",
        include_str!("interop_corpus/java_spark_start_with_facets.json"),
    ),
    (
        "java_spark_complete_with_dataset_facets",
        include_str!("interop_corpus/java_spark_complete_with_dataset_facets.json"),
    ),
    (
        "java_job_event_with_facets",
        include_str!("interop_corpus/java_job_event_with_facets.json"),
    ),
    (
        "other_event",
        include_str!("interop_corpus/other_event.json"),
    ),
];

fn parse(name: &str) -> Event {
    let raw = CORPUS.iter().find(|(n, _)| *n == name).unwrap().1;
    serde_json::from_str(raw).unwrap_or_else(|err| panic!("{name}: {err}"))
}

#[test]
fn every_fixture_validates() {
    for (name, _) in CORPUS {
        parse(name)
            .validate()
            .unwrap_or_else(|problems| panic!("{name}: {problems}"));
    }
}

/// Drop empty `facets`, `inputFacets`, `outputFacets`, `inputs` and `outputs`: the model omits
/// them when serialising, which is equivalent.
fn without_empty_containers(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.retain(|key, v| {
                let empty = matches!(v, Value::Object(o) if o.is_empty())
                    || matches!(v, Value::Array(a) if a.is_empty());
                !(empty
                    && matches!(
                        key.as_str(),
                        "facets" | "inputFacets" | "outputFacets" | "inputs" | "outputs"
                    ))
            });
            map.values_mut().for_each(without_empty_containers);
        }
        Value::Array(items) => items.iter_mut().for_each(without_empty_containers),
        _ => {}
    }
}

#[test]
fn every_fixture_round_trips_unchanged() {
    for (name, raw) in CORPUS {
        let mut original: Value = serde_json::from_str(raw).unwrap();
        without_empty_containers(&mut original);
        let mut reserialized = serde_json::to_value(parse(name)).unwrap();
        without_empty_containers(&mut reserialized);
        assert_eq!(reserialized, original, "{name} changed in a round trip");
    }
}

#[test]
fn unknown_top_level_members_are_kept() {
    let Event::Run(run) = parse("python_usage_complete") else {
        panic!("expected a run event");
    };
    let custom = &run.extra["facets"]["custom_extension"];
    assert_eq!(custom["value"], "preserve-me");
}

#[test]
fn typed_parent_facet_reads_from_a_java_event() {
    let Event::Run(run) = parse("java_spark_start_with_facets") else {
        panic!("expected a run event");
    };
    let parent: Parent = run.run.facet().unwrap().expect("parent facet");
    assert_eq!(parent.job.name, "daily_etl");
}

#[test]
fn typed_schema_reads_from_a_python_dataset_event() {
    let Event::Dataset(event) = parse("python_dataset_event_with_schema") else {
        panic!("expected a dataset event");
    };
    let schema: Schema = event.dataset.facet().unwrap().expect("schema facet");
    assert!(!schema.fields.is_empty());
}

#[test]
fn running_and_other_event_types_parse() {
    assert_eq!(
        parse("python_running_event").as_run().unwrap().event_type,
        EventType::Running
    );
    assert_eq!(
        parse("other_event").as_run().unwrap().event_type,
        EventType::Other
    );
}
