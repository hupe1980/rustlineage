//! Events and every typed facet against the official OpenLineage JSON schemas vendored in
//! `schemas/openlineage-1.56.0`.
//!
//! For each facet type the test generates instances from the schema itself (every property
//! filled, each `oneOf`/`enum` branch in turn), reads them into the type, writes them back and
//! requires the same JSON, then validates what the type writes against the schema. A misspelt
//! member, a missing one, a too-narrow number type or a wrong schema URL fails here.

use jsonschema::{Draft, Retrieve, Uri};
use rustlineage::facets::*;
use rustlineage::{Dataset, DatasetEvent, Event, Facets, Job, JobEvent, RunEvent};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::fmt::Debug;
use std::path::PathBuf;

const SPEC_URL: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json";
const FACETS_URL: &str = "https://openlineage.io/spec/facets/";
const PRODUCER: &str = "https://example.test/producer";
/// Instances per type: enough to visit every branch of the widest `oneOf`/`enum` in core facets.
const VARIANTS: usize = 6;

fn spec_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("schemas/openlineage-1.56.0")
}

/// The vendored file for a schema URL (the fragment ignored); `None` if it is not one of ours.
fn local_path(url: &str) -> Option<PathBuf> {
    let url = url.split('#').next()?;
    if url == SPEC_URL {
        return Some(spec_dir().join("OpenLineage.json"));
    }
    let file = url.strip_prefix(FACETS_URL)?.split('/').nth(1)?;
    Some(spec_dir().join("facets").join(file))
}

fn load(url: &str) -> Value {
    let path = local_path(url).unwrap_or_else(|| panic!("no vendored schema for {url}"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_json::from_str(&text).unwrap()
}

/// Serves the vendored schemas; never touches the network.
struct Vendored;

impl Retrieve for Vendored {
    fn retrieve(
        &self,
        uri: &Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Ok(load(uri.as_str()))
    }
}

/// Resolve `pointer` (a `#/$defs/...` fragment) in `doc`.
fn resolve<'a>(doc: &'a Value, fragment: &str) -> &'a Value {
    doc.pointer(fragment.trim_start_matches('#'))
        .unwrap_or_else(|| panic!("unresolvable fragment {fragment}"))
}

/// Builds maximal instances of a schema, choosing branch `variant` at every `oneOf`/`anyOf`/`enum`.
struct Generator {
    variant: usize,
}

impl Generator {
    fn generate(&self, doc_url: &str, doc: &Value, schema: &Value, depth: usize) -> Value {
        if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
            let (url, fragment) = reference.split_once('#').unwrap_or((reference, ""));
            let fragment = format!("#{fragment}");
            if url.is_empty() {
                return self.generate(doc_url, doc, resolve(doc, &fragment), depth);
            }
            let other = load(url);
            return self.generate(url, &other, &resolve(&other, &fragment).clone(), depth);
        }
        if let Some(parts) = schema.get("allOf").and_then(Value::as_array) {
            let mut merged = Map::new();
            for part in parts {
                if let Value::Object(object) = self.generate(doc_url, doc, part, depth) {
                    merged.extend(object);
                }
            }
            return Value::Object(merged);
        }
        for key in ["oneOf", "anyOf"] {
            if let Some(branches) = schema.get(key).and_then(Value::as_array) {
                // Recursive branches (binary subset conditions) end in the first branch.
                let index = if depth > 8 {
                    0
                } else {
                    self.variant % branches.len()
                };
                let branch = &branches[index];
                return self.generate(doc_url, doc, branch, depth);
            }
        }
        if let Some(value) = schema.get("const") {
            return value.clone();
        }
        if let Some(values) = schema.get("enum").and_then(Value::as_array) {
            return values[self.variant % values.len()].clone();
        }
        let kind = match schema.get("type") {
            Some(Value::String(kind)) => kind.as_str(),
            Some(Value::Array(kinds)) => kinds
                .iter()
                .filter_map(Value::as_str)
                .find(|k| *k != "null")
                .unwrap(),
            _ if schema.get("properties").is_some() => "object",
            _ => "string",
        };
        match kind {
            "object" => self.object(doc_url, doc, schema, depth),
            "array" => match schema.get("items") {
                _ if depth > 12 => json!([]),
                Some(items) => json!([self.generate(doc_url, doc, items, depth + 1)]),
                None => json!(["item"]),
            },
            "string" => match schema.get("format").and_then(Value::as_str) {
                Some("date-time") => json!("2026-05-29T10:11:12.5Z"),
                Some("uri") => json!("https://example.test/resource"),
                Some("uuid") => json!("0190f6a8-7a3e-7c3e-9d1e-0123456789ab"),
                _ => json!("text"),
            },
            "integer" => json!(7),
            "number" => json!(2.5),
            "boolean" => json!(true),
            other => panic!("unhandled schema type {other} in {doc_url}"),
        }
    }

    fn object(&self, doc_url: &str, doc: &Value, schema: &Value, depth: usize) -> Value {
        let required: BTreeSet<&str> = schema
            .get("required")
            .and_then(Value::as_array)
            .map(|r| r.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let mut object = Map::new();
        if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
            for (name, property) in properties {
                // Deprecated members stay in `extra` by design; recursive schemas (nested schema
                // fields) stop after a few levels.
                let deprecated = property.get("deprecated") == Some(&Value::Bool(true));
                if deprecated || (depth > 8 && !required.contains(name.as_str())) {
                    continue;
                }
                object.insert(
                    name.clone(),
                    self.generate(doc_url, doc, property, depth + 1),
                );
            }
        }
        match schema.get("additionalProperties") {
            Some(Value::Object(values)) if object.is_empty() => {
                object.insert(
                    "key".into(),
                    self.generate(doc_url, doc, &Value::Object(values.clone()), depth + 1),
                );
            }
            _ => {}
        }
        Value::Object(object)
    }
}

/// The base-facet members the typed structs leave to the facets map.
fn without_base_members(mut value: Value) -> Value {
    if let Value::Object(object) = &mut value {
        object.retain(|key, _| !key.starts_with('_'));
    }
    value
}

fn check<F: Facet + Serialize + DeserializeOwned + Debug>() -> &'static str {
    let name = std::any::type_name::<F>().rsplit("::").next().unwrap();
    let (doc_url, fragment) = F::SCHEMA_URL.split_once('#').unwrap();
    let doc = load(F::SCHEMA_URL);
    assert_eq!(
        doc["$id"], doc_url,
        "{name}: SCHEMA_URL names a different schema version than the vendored file"
    );
    let definition = resolve(&doc, &format!("#{fragment}")).clone();

    let validator = jsonschema::options()
        .with_draft(Draft::Draft202012)
        .with_retriever(Vendored)
        .should_validate_formats(true)
        .build(&json!({"$ref": F::SCHEMA_URL}))
        .unwrap_or_else(|e| panic!("{name}: {e}"));

    for variant in 0..VARIANTS {
        let instance =
            without_base_members(Generator { variant }.generate(doc_url, &doc, &definition, 0));

        let typed: F = serde_json::from_value(instance.clone())
            .unwrap_or_else(|e| panic!("{name} (variant {variant}) cannot read {instance:#}: {e}"));
        // Members a type keeps in a flattened `extra` would round-trip unnoticed: require it empty.
        let debug = format!("{typed:?}");
        assert!(
            !debug.contains("extra: {\""),
            "{name} (variant {variant}) left spec members in `extra`: {debug}"
        );
        assert_eq!(
            serde_json::to_value(&typed).unwrap(),
            instance,
            "{name} (variant {variant}) does not write back what it read"
        );

        let mut facets = Facets::new();
        facets.set(typed);
        let mut written = facets.get_raw(F::KEY).unwrap().clone();
        written["_producer"] = json!(PRODUCER);
        let errors: Vec<String> = validator
            .iter_errors(&written)
            .map(|e| format!("{} at {}", e, e.instance_path()))
            .collect();
        assert!(
            errors.is_empty(),
            "{name} (variant {variant}) writes invalid JSON {written:#}: {errors:#?}"
        );
    }
    doc_url.rsplit('/').next().unwrap()
}

macro_rules! check_all {
    ($($ty:ty),+ $(,)?) => { vec![$(check::<$ty>()),+] };
}

#[test]
fn every_typed_facet_matches_its_schema_and_every_schema_has_a_type() {
    let covered: BTreeSet<&str> = check_all![
        // run
        ErrorMessage,
        NominalTime,
        Parent,
        ProcessingEngine,
        ExternalQuery,
        ExtractionError,
        EnvironmentVariables,
        ExecutionParameters,
        JobDependencies,
        RunTags,
        TestRun,
        // job
        Sql,
        SourceCode,
        SourceCodeLocation,
        JobDocumentation,
        JobOwnership,
        JobType,
        JobTags,
        JobLineage,
        JobParent,
        // dataset
        Schema,
        DataSource,
        DatasetDocumentation,
        DatasetOwnership,
        DatasetVersion,
        Storage,
        Symlinks,
        LifecycleStateChange,
        ColumnLineage,
        Catalog,
        DatasetType,
        Hierarchy,
        DatasetTags,
        DataQualityMetrics,
        DatasetLineage,
        // input and output
        DataQualityAssertions,
        InputDataQualityMetrics,
        InputStatistics,
        OutputStatistics,
        InputSubset,
        OutputSubset,
    ]
    .into_iter()
    .collect();

    let vendored: BTreeSet<String> = std::fs::read_dir(spec_dir().join("facets"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    let missing: Vec<_> = vendored
        .iter()
        .filter(|file| !covered.contains(file.as_str()))
        .collect();
    assert!(
        missing.is_empty(),
        "core facet schemas without a typed facet: {missing:?}"
    );
}

fn validate_event(event: &Event) {
    let definition = match event {
        Event::Run(_) => "RunEvent",
        Event::Job(_) => "JobEvent",
        Event::Dataset(_) => "DatasetEvent",
    };
    let validator = jsonschema::options()
        .with_draft(Draft::Draft202012)
        .with_retriever(Vendored)
        .should_validate_formats(true)
        .build(&json!({"$ref": format!("{SPEC_URL}#/$defs/{definition}")}))
        .unwrap();
    let value = serde_json::to_value(event).unwrap();
    let errors: Vec<String> = validator
        .iter_errors(&value)
        .map(|e| format!("{} at {}", e, e.instance_path()))
        .collect();
    assert!(errors.is_empty(), "{definition} {value:#}: {errors:#?}");
}

#[test]
fn events_the_model_writes_match_the_spec() {
    let run = uuid::Uuid::now_v7();
    let job = Job::new("ns", "job").with(Sql::new("insert into t select * from s"));
    let events: [Event; 4] = [
        RunEvent::start(run, job.clone())
            .input(
                Dataset::postgres("db:5432", "app.public.s")
                    .with(Schema::from_fields([("id", "BIGINT")])),
            )
            .into(),
        RunEvent::complete(run, job.clone())
            .output(Dataset::s3("lake", "t").with_output(OutputStatistics {
                row_count: Some(3),
                ..Default::default()
            }))
            .into(),
        JobEvent::new(job).into(),
        DatasetEvent::new(Dataset::kafka("broker:9092", "topic")).into(),
    ];
    for event in events {
        validate_event(&event.with_producer(PRODUCER));
    }
}

#[test]
fn the_interop_corpus_matches_the_spec() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/interop_corpus");
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let event: Event = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        validate_event(&event);
    }
}
