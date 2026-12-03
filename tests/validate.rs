//! `Event::validate` reports every problem with its path, and stays bounded on hostile input.

use rustlineage::facets::EnvironmentVariables;
use rustlineage::model::MAX_FACET_DEPTH;
use rustlineage::{Dataset, Event, Job, RunEvent};
use serde_json::{Value, json};
use uuid::Uuid;

const PRODUCER: &str = "https://example.test/producer";

fn event(job: Job) -> RunEvent {
    RunEvent::start(Uuid::now_v7(), job).with_producer(PRODUCER)
}

fn paths(event: impl Into<Event>) -> Vec<String> {
    match event.into().validate() {
        Ok(()) => vec![],
        Err(problems) => problems.into_iter().map(|p| p.path).collect(),
    }
}

#[test]
fn a_valid_event_has_no_problems() {
    let e = event(Job::new("ns", "job")).input(Dataset::postgres("db:5432", "a.b.c"));
    assert_eq!(paths(e), Vec::<String>::new());
}

#[test]
fn every_problem_is_reported_with_its_path() {
    let mut e = event(Job::new("", "job"))
        .input(Dataset::new("ns", ""))
        .output(Dataset::new(" ", "t"));
    e.producer = "not a uri".into();
    e.run.facets.insert("custom", json!({"value": 1}));
    e.run.facets.insert("scalar", json!(42));
    assert_eq!(
        paths(e),
        [
            "producer",
            "job.namespace",
            "run.facets.custom._producer",
            "run.facets.custom._schemaURL",
            "run.facets.scalar",
            "inputs[0].name",
            "outputs[0].namespace",
        ]
    );
}

#[test]
fn a_custom_facet_with_base_members_is_valid_and_a_deleted_one_needs_none() {
    let mut e = event(Job::new("ns", "job"));
    e.run.facets.insert(
        "custom",
        json!({"_producer": PRODUCER, "_schemaURL": "https://example.test/custom.json", "value": 1}),
    );
    e.run.facets.insert("gone", json!({"_deleted": true}));
    assert_eq!(paths(e), Vec::<String>::new());
}

#[test]
fn urns_are_uris() {
    let mut e = event(Job::new("ns", "job"));
    e.producer = "urn:producer:x".into();
    e.schema_url = "urn:openlineage:schema".into();
    assert_eq!(paths(e), Vec::<String>::new());
}

/// `depth` levels of `{"n": …}`, built by moving values: `json!` would copy recursively.
fn nested(depth: usize) -> Value {
    let mut value = json!(1);
    for _ in 0..depth {
        value = Value::Object([("n".to_string(), value)].into_iter().collect());
    }
    value
}

fn facet_around(inner: Value) -> Value {
    let mut facet = json!({"_producer": PRODUCER, "_schemaURL": "https://example.test/f.json"});
    facet["inner"] = inner;
    facet
}

#[test]
fn facet_nesting_is_capped() {
    let mut ok = event(Job::new("ns", "job"));
    ok.run
        .facets
        .insert("deep", facet_around(nested(MAX_FACET_DEPTH - 3)));
    assert_eq!(paths(ok), Vec::<String>::new());
}

#[test]
fn validation_of_10000_levels_is_iterative() {
    // serde_json builds and drops values recursively, so that happens on a large stack; the
    // validation itself runs on a 256 KiB stack, where any recursion over the depth would overflow.
    let big = std::thread::Builder::new().stack_size(256 << 20);
    big.spawn(|| {
        let mut deep = event(Job::new("ns", "job"));
        deep.run.facets.insert("deep", facet_around(nested(10_000)));
        let event = Event::from(deep);
        let (event, problems) = std::thread::scope(|scope| {
            std::thread::Builder::new()
                .stack_size(256 << 10)
                .spawn_scoped(scope, move || {
                    let problems = event.validate().unwrap_err();
                    (event, problems)
                })
                .unwrap()
                .join()
                .unwrap()
        });
        assert_eq!(problems.len(), 1);
        assert!(
            problems.to_string().contains("nests deeper than 64 levels"),
            "{problems}"
        );
        drop(event);
    })
    .unwrap()
    .join()
    .unwrap();
}

#[test]
fn parsing_refuses_pathological_nesting_before_validation() {
    let deep = format!("{}1{}", "[".repeat(10_000), "]".repeat(10_000));
    let raw = format!(
        r#"{{"eventTime":"2026-05-29T00:00:00Z","job":{{"namespace":"ns","name":"j","facets":{{"x":{deep}}}}},"producer":"{PRODUCER}","schemaURL":"urn:x"}}"#
    );
    assert!(serde_json::from_str::<Event>(&raw).is_err());
}

#[test]
fn many_facets_are_all_checked() {
    let mut e = event(Job::new("ns", "job"));
    for i in 0..100_000 {
        e.run.facets.insert(format!("f{i}"), json!({}));
    }
    // Two problems per facet: missing `_producer` and `_schemaURL`.
    assert_eq!(Event::from(e).validate().unwrap_err().len(), 200_000);
}

#[test]
fn echoed_values_are_escaped_and_capped() {
    let mut e = event(Job::new("ns", "job"));
    e.producer = format!("bad\u{1b}[31m\n{}", "x".repeat(1_000));
    let message = Event::from(e).validate().unwrap_err().to_string();
    assert!(
        !message.contains('\u{1b}') && !message.contains("\n\u{1b}"),
        "{message:?}"
    );
    assert!(message.contains("\\u{1b}"), "{message:?}");
    assert!(message.contains('…'), "{message:?}");
    assert!(message.len() < 400, "{} bytes", message.len());
}

#[test]
fn hostile_facet_keys_are_escaped_in_paths() {
    let mut e = event(Job::new("ns", "job"));
    e.run.facets.insert("evil\nkey", json!(1));
    let problems = Event::from(e).validate().unwrap_err();
    let path = &problems.iter().next().unwrap().path;
    assert_eq!(path, "run.facets.\"evil\\nkey\"");
}

#[test]
fn environment_variables_take_only_listed_set_names_and_debug_hides_values() {
    // Edition 2024 makes `set_var` unsafe; use a variable that is always set instead.
    let unset = "OPENLINEAGE_TEST_ENV_UNSET_5F2C";
    let facet = EnvironmentVariables::from_names(["PATH", unset]);
    assert_eq!(facet.environment_variables.len(), 1);
    assert_eq!(facet.environment_variables[0].name, "PATH");
    let path = std::env::var("PATH").unwrap();
    let debug = format!("{facet:?} {:?}", facet.environment_variables[0]);
    assert!(debug.contains("PATH"));
    assert!(!debug.contains(&path), "{debug}");
}
