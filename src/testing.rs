//! Test your lineage without a server (feature `testing`).
//!
//! [`client`] gives a [`Client`] whose events land in a [`Recorder`]. Assert on runs by job
//! name, check every event and facet against the official OpenLineage schemas (bundled, no
//! network), and catch runs that never finished.
//!
//! ```
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> rustlineage::Result<()> {
//! use rustlineage::{Dataset, testing};
//!
//! let (client, recorder) = testing::client();
//! client
//!     .run("analytics", "daily_sales")
//!     .input(Dataset::postgres("db:5432", "shop.public.sales"))
//!     .scope(async |_run| Ok::<_, std::io::Error>(()))
//!     .await?;
//!
//! let run = recorder.single_run("analytics", "daily_sales");
//! assert!(run.completed());
//! assert_eq!(run.inputs(), ["postgres://db:5432/shop.public.sales"]);
//! recorder.assert_valid();
//! recorder.assert_all_finished();
//! # Ok(()) }
//! ```

use crate::{Client, Event, EventType, Result, RetryPolicy, RunEvent, Transport};
use jsonschema::{Draft, Retrieve, Uri, Validator};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, OnceLock};
use uuid::Uuid;

/// A client that records instead of sending, and the recorder to inspect.
pub fn client() -> (Client, Recorder) {
    let recorder = Recorder::default();
    let client = Client::builder()
        .transport(recorder.clone())
        .retry(RetryPolicy::none())
        .build()
        .expect("a recording client always builds");
    (client, recorder)
}

/// A real server on an ephemeral loopback port, in this process (features `testing` and `server`).
///
/// Point a client at [`url`](TestServer::url) and assert on what the server indexed. The server
/// stops when the runtime does.
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> rustlineage::Result<()> {
/// use rustlineage::{Client, testing};
///
/// let server = testing::server().await;
/// let client = Client::builder().url(&server.url).build()?;
/// client.run("ns", "job").start().await?.complete().await?;
/// assert_eq!(server.lineage.job("ns", "job").unwrap().runs.len(), 1);
/// # Ok(()) }
/// ```
///
/// # Panics
///
/// When no loopback port can be bound, or outside a Tokio runtime.
#[cfg(feature = "server")]
pub async fn server() -> TestServer {
    serve(crate::server::Lineage::in_memory()).await
}

/// [`server`] over a [`Lineage`](crate::server::Lineage) you opened yourself.
///
/// # Panics
///
/// When no loopback port can be bound, or outside a Tokio runtime.
#[cfg(feature = "server")]
pub async fn serve(lineage: crate::server::Lineage) -> TestServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a loopback port");
    let url = format!("http://{}", listener.local_addr().expect("bound"));
    let router = lineage.router();
    tokio::spawn(async move { axum::serve(listener, router).await });
    TestServer { url, lineage }
}

/// A running in-process server: see [`server`].
#[cfg(feature = "server")]
#[derive(Debug, Clone)]
pub struct TestServer {
    /// `http://127.0.0.1:{port}`.
    pub url: String,
    /// The server behind it.
    pub lineage: crate::server::Lineage,
}

/// Keeps every event a [`Client`] sends, in order. Clones share the same events.
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> rustlineage::Result<()> {
/// let (client, recorder) = rustlineage::testing::client();
/// client.run("ns", "job").start().await?.complete().await?;
/// assert_eq!(recorder.events().len(), 2);
/// recorder.assert_all_finished();
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, Default)]
pub struct Recorder {
    events: Arc<Mutex<Vec<Event>>>,
}

#[async_trait::async_trait]
impl Transport for Recorder {
    async fn send(&self, event: &Event) -> Result<()> {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(event.clone());
        Ok(())
    }
}

impl Recorder {
    /// Everything recorded so far.
    pub fn events(&self) -> Vec<Event> {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Forget everything recorded so far.
    pub fn clear(&self) {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    fn run_events(&self) -> Vec<RunEvent> {
        self.events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Run(run) => Some(run),
                _ => None,
            })
            .collect()
    }

    /// The one run of job `namespace`/`name`.
    ///
    /// # Panics
    ///
    /// When the job has no run or more than one, listing the jobs that do have runs.
    #[track_caller]
    pub fn single_run(&self, namespace: &str, name: &str) -> RecordedRun {
        let all = self.run_events();
        let events: Vec<RunEvent> = all
            .iter()
            .filter(|e| e.job.namespace == namespace && e.job.name == name)
            .cloned()
            .collect();
        let mut ids: Vec<Uuid> = events.iter().map(|e| e.run.run_id).collect();
        ids.dedup();
        match ids.as_slice() {
            [id] => RecordedRun { id: *id, events },
            [] => {
                let mut jobs: Vec<String> = all
                    .iter()
                    .map(|e| format!("{}/{}", e.job.namespace, e.job.name))
                    .collect();
                jobs.sort();
                jobs.dedup();
                panic!("no run of {namespace}/{name} was recorded; recorded jobs: {jobs:?}")
            }
            many => panic!(
                "{namespace}/{name} has {} runs, expected one: {many:?}",
                many.len()
            ),
        }
    }

    /// Check every event against `OpenLineage.json` and every facet whose `_schemaURL` points
    /// at an official facet schema against that schema. Facets with other schema URLs (your own)
    /// are left alone.
    ///
    /// # Panics
    ///
    /// With every violation, each naming the event, the JSON path and what is wrong.
    #[track_caller]
    pub fn assert_valid(&self) {
        let mut problems = Vec::new();
        for (i, event) in self.events().iter().enumerate() {
            let json = serde_json::to_value(event).expect("events serialise");
            let label = describe(i, event);
            report(&mut problems, &label, "", validator(SPEC_URL), &json);
            for (path, facet) in facets(&json) {
                let Some(url) = facet.get("_schemaURL").and_then(Value::as_str) else {
                    continue;
                };
                if let Some(validator) = facet_validator(url) {
                    report(&mut problems, &label, &path, validator, facet);
                }
            }
        }
        assert!(
            problems.is_empty(),
            "{} schema violation(s):\n  {}",
            problems.len(),
            problems.join("\n  ")
        );
    }

    /// Check that every run that started also finished (COMPLETE, FAIL or ABORT).
    ///
    /// # Panics
    ///
    /// Naming each unfinished run and its job.
    #[track_caller]
    pub fn assert_all_finished(&self) {
        let mut state: BTreeMap<Uuid, (String, bool)> = BTreeMap::new();
        for event in self.run_events() {
            let job = format!("{}/{}", event.job.namespace, event.job.name);
            let finished = matches!(
                event.event_type,
                EventType::Complete | EventType::Fail | EventType::Abort
            );
            let entry = state.entry(event.run.run_id).or_insert((job, false));
            entry.1 |= finished;
        }
        let open: Vec<String> = state
            .into_iter()
            .filter(|(_, (_, done))| !done)
            .map(|(id, (job, _))| format!("{job} (run {id})"))
            .collect();
        assert!(
            open.is_empty(),
            "{} run(s) never finished: {}",
            open.len(),
            open.join(", ")
        );
    }
}

/// The recorded events of one run.
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> rustlineage::Result<()> {
/// use rustlineage::{EventType, testing};
///
/// let (client, recorder) = testing::client();
/// client.run("ns", "job").start().await?.abort().await?;
/// let run = recorder.single_run("ns", "job");
/// assert_eq!(run.event_types(), [EventType::Start, EventType::Abort]);
/// assert!(!run.completed() && !run.failed());
/// # Ok(()) }
/// ```
#[derive(Debug, Clone)]
pub struct RecordedRun {
    id: Uuid,
    events: Vec<RunEvent>,
}

impl RecordedRun {
    /// The run id.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// The run's events, in order.
    pub fn events(&self) -> &[RunEvent] {
        &self.events
    }

    /// The event types in order, e.g. `[Start, Complete]`.
    pub fn event_types(&self) -> Vec<EventType> {
        self.events.iter().map(|e| e.event_type).collect()
    }

    /// Input datasets over all events as `namespace/name`, first appearance first.
    pub fn inputs(&self) -> Vec<String> {
        names(
            self.events
                .iter()
                .flat_map(|e| e.inputs.iter().map(|d| (&d.namespace, &d.name))),
        )
    }

    /// Output datasets over all events as `namespace/name`, first appearance first.
    pub fn outputs(&self) -> Vec<String> {
        names(
            self.events
                .iter()
                .flat_map(|e| e.outputs.iter().map(|d| (&d.namespace, &d.name))),
        )
    }

    /// Whether the last event is COMPLETE.
    pub fn completed(&self) -> bool {
        self.last_is(EventType::Complete)
    }

    /// Whether the last event is FAIL.
    pub fn failed(&self) -> bool {
        self.last_is(EventType::Fail)
    }

    fn last_is(&self, kind: EventType) -> bool {
        self.events.last().is_some_and(|e| e.event_type == kind)
    }
}

fn names<'a>(pairs: impl Iterator<Item = (&'a String, &'a String)>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (ns, name) in pairs {
        let joined = format!("{ns}/{name}");
        if !out.contains(&joined) {
            out.push(joined);
        }
    }
    out
}

fn describe(i: usize, event: &Event) -> String {
    match event {
        Event::Run(run) => format!(
            "event {i} ({:?} {}/{})",
            run.event_type, run.job.namespace, run.job.name
        ),
        Event::Job(job) => format!("event {i} (job {}/{})", job.job.namespace, job.job.name),
        Event::Dataset(ds) => format!(
            "event {i} (dataset {}/{})",
            ds.dataset.namespace, ds.dataset.name
        ),
    }
}

fn report(
    problems: &mut Vec<String>,
    label: &str,
    base: &str,
    validator: &Validator,
    instance: &Value,
) {
    for error in validator.iter_errors(instance) {
        problems.push(format!(
            "{label} at {base}{}: {error}",
            error.instance_path()
        ));
    }
}

/// Every facet object in an event, with its JSON pointer.
fn facets(event: &Value) -> Vec<(String, &Value)> {
    let mut owners: Vec<(String, &Value)> = ["run", "job", "dataset"]
        .into_iter()
        .filter_map(|key| event.get(key).map(|owner| (format!("/{key}"), owner)))
        .collect();
    for side in ["inputs", "outputs"] {
        for (i, dataset) in event
            .get(side)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .enumerate()
        {
            owners.push((format!("/{side}/{i}"), dataset));
        }
    }
    let mut out = Vec::new();
    for (pointer, owner) in owners {
        for key in ["facets", "inputFacets", "outputFacets"] {
            for (name, facet) in owner
                .get(key)
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
            {
                out.push((format!("{pointer}/{key}/{name}"), facet));
            }
        }
    }
    out
}

const SPEC_URL: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json";
const FACETS_URL: &str = "https://openlineage.io/spec/facets/";

macro_rules! schemas {
    ($($file:literal),* $(,)?) => {
        &[$(($file, include_str!(concat!("../schemas/openlineage-1.56.0/facets/", $file)))),*]
    };
}

/// The official facet schemas of OpenLineage 1.56.0, by file name.
const FACET_SCHEMAS: &[(&str, &str)] = schemas![
    "BaseSubsetDatasetFacet.json",
    "CatalogDatasetFacet.json",
    "ColumnLineageDatasetFacet.json",
    "DataQualityAssertionsDatasetFacet.json",
    "DataQualityMetricsDatasetFacet.json",
    "DataQualityMetricsInputDatasetFacet.json",
    "DatasetTypeDatasetFacet.json",
    "DatasetVersionDatasetFacet.json",
    "DatasourceDatasetFacet.json",
    "DocumentationDatasetFacet.json",
    "DocumentationJobFacet.json",
    "EnvironmentVariablesRunFacet.json",
    "ErrorMessageRunFacet.json",
    "ExecutionParametersRunFacet.json",
    "ExternalQueryRunFacet.json",
    "ExtractionErrorRunFacet.json",
    "HierarchyDatasetFacet.json",
    "InputStatisticsInputDatasetFacet.json",
    "JobDependenciesRunFacet.json",
    "JobTypeJobFacet.json",
    "LifecycleStateChangeDatasetFacet.json",
    "LineageFacet.json",
    "NominalTimeRunFacet.json",
    "OutputStatisticsOutputDatasetFacet.json",
    "OwnershipDatasetFacet.json",
    "OwnershipJobFacet.json",
    "ParentJobFacet.json",
    "ParentRunFacet.json",
    "ProcessingEngineRunFacet.json",
    "SchemaDatasetFacet.json",
    "SourceCodeJobFacet.json",
    "SourceCodeLocationJobFacet.json",
    "SQLJobFacet.json",
    "StorageDatasetFacet.json",
    "SymlinksDatasetFacet.json",
    "TagsDatasetFacet.json",
    "TagsJobFacet.json",
    "TagsRunFacet.json",
    "TestRunFacet.json",
];
const SPEC_SCHEMA: &str = include_str!("../schemas/openlineage-1.56.0/OpenLineage.json");

/// The bundled schema document for `url` (fragment ignored).
fn bundled(url: &str) -> Option<&'static str> {
    let url = url.split('#').next()?;
    if url == SPEC_URL {
        return Some(SPEC_SCHEMA);
    }
    let file = url.strip_prefix(FACETS_URL)?.split('/').nth(1)?;
    FACET_SCHEMAS
        .iter()
        .find(|(name, _)| *name == file)
        .map(|(_, text)| *text)
}

struct Bundled;

impl Retrieve for Bundled {
    fn retrieve(
        &self,
        uri: &Uri<String>,
    ) -> std::result::Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        let text = bundled(uri.as_str()).ok_or_else(|| format!("no bundled schema for {uri}"))?;
        Ok(serde_json::from_str(text)?)
    }
}

type Cache = Mutex<HashMap<String, &'static Validator>>;

/// A validator for `url`, built once per process; `None` when the schema is not bundled.
fn facet_validator(url: &str) -> Option<&'static Validator> {
    bundled(url)?;
    // Only `…/Name.json#/$defs/Name` fragments are facet definitions.
    url.contains("#/$defs/").then(|| validator(url))
}

fn validator(url: &str) -> &'static Validator {
    static CACHE: OnceLock<Cache> = OnceLock::new();
    let cache = CACHE.get_or_init(Cache::default);
    let mut cache = cache.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(validator) = cache.get(url) {
        return validator;
    }
    let built = jsonschema::options()
        .with_draft(Draft::Draft202012)
        .with_retriever(Bundled)
        .should_validate_formats(true)
        .build(&json!({"$ref": url}))
        .unwrap_or_else(|e| panic!("the bundled schema {url} does not compile: {e}"));
    let leaked: &'static Validator = Box::leak(Box::new(built));
    cache.insert(url.to_owned(), leaked);
    leaked
}
