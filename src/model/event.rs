//! Run, job and dataset events (OpenLineage 2-0-2).

use crate::model::{Dataset, Extra, Job, Run};
use jiff::Timestamp;
use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// `schemaURL` of run events.
pub const RUN_EVENT_SCHEMA_URL: &str =
    "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent";
/// `schemaURL` of job events.
pub const JOB_EVENT_SCHEMA_URL: &str =
    "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent";
/// `schemaURL` of dataset events.
pub const DATASET_EVENT_SCHEMA_URL: &str =
    "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent";

/// The state transition a run event reports.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "UPPERCASE")]
pub enum EventType {
    /// The run started.
    Start,
    /// The run is in progress (carries intermediate metadata).
    Running,
    /// The run finished successfully.
    Complete,
    /// The run failed.
    Fail,
    /// The run was stopped before finishing.
    Abort,
    /// Metadata outside the lifecycle.
    Other,
}

impl EventType {
    /// `Complete`, `Fail` and `Abort` end a run.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Fail | Self::Abort)
    }

    /// The upper-case wire name, e.g. `"START"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "START",
            Self::Running => "RUNNING",
            Self::Complete => "COMPLETE",
            Self::Fail => "FAIL",
            Self::Abort => "ABORT",
            Self::Other => "OTHER",
        }
    }
}

/// What happened to a run of a job: the event producers emit most.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunEvent {
    /// The transition.
    #[serde(rename = "eventType")]
    pub event_type: EventType,
    /// When it happened.
    #[serde(rename = "eventTime")]
    pub event_time: Timestamp,
    /// The run.
    pub run: Run,
    /// The job.
    pub job: Job,
    /// Datasets read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<Dataset>,
    /// Datasets written.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outputs: Vec<Dataset>,
    /// URI of the program that emitted the event.
    pub producer: String,
    /// The event schema.
    #[serde(rename = "schemaURL")]
    pub schema_url: String,
    /// Members this crate does not know, kept verbatim.
    #[serde(flatten)]
    pub extra: Extra,
}

impl RunEvent {
    /// An event of `event_type` for run `run_id` of `job`, now. The producer is set by the
    /// client, or by [`RunEvent::with_producer`].
    pub fn new(event_type: EventType, run_id: Uuid, job: Job) -> Self {
        Self {
            event_type,
            event_time: Timestamp::now(),
            run: Run::new(run_id),
            job,
            inputs: Vec::new(),
            outputs: Vec::new(),
            producer: String::new(),
            schema_url: RUN_EVENT_SCHEMA_URL.into(),
            extra: Extra::new(),
        }
    }

    /// A `START` event.
    pub fn start(run_id: Uuid, job: Job) -> Self {
        Self::new(EventType::Start, run_id, job)
    }

    /// A `RUNNING` event.
    pub fn running(run_id: Uuid, job: Job) -> Self {
        Self::new(EventType::Running, run_id, job)
    }

    /// A `COMPLETE` event.
    pub fn complete(run_id: Uuid, job: Job) -> Self {
        Self::new(EventType::Complete, run_id, job)
    }

    /// A `FAIL` event.
    pub fn fail(run_id: Uuid, job: Job) -> Self {
        Self::new(EventType::Fail, run_id, job)
    }

    /// An `ABORT` event.
    pub fn abort(run_id: Uuid, job: Job) -> Self {
        Self::new(EventType::Abort, run_id, job)
    }

    /// Add an input dataset.
    pub fn input(mut self, dataset: Dataset) -> Self {
        self.inputs.push(dataset);
        self
    }

    /// Add an output dataset.
    pub fn output(mut self, dataset: Dataset) -> Self {
        self.outputs.push(dataset);
        self
    }

    /// Set the event time.
    pub fn at(mut self, time: Timestamp) -> Self {
        self.event_time = time;
        self
    }

    /// Set the producer and fill `_producer` on every facet that has none.
    pub fn with_producer(mut self, producer: impl Into<String>) -> Self {
        self.set_producer(producer);
        self
    }

    pub(crate) fn set_producer(&mut self, producer: impl Into<String>) {
        self.producer = producer.into();
        let p = self.producer.as_str();
        self.run.facets.fill_producer(p);
        self.job.facets.fill_producer(p);
        for dataset in self.inputs.iter_mut().chain(self.outputs.iter_mut()) {
            dataset.fill_producer(p);
        }
    }
}

/// Static metadata about a job, outside any run (e.g. its declared inputs and outputs).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JobEvent {
    /// When it was observed.
    #[serde(rename = "eventTime")]
    pub event_time: Timestamp,
    /// The job.
    pub job: Job,
    /// Datasets the job reads.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<Dataset>,
    /// Datasets the job writes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outputs: Vec<Dataset>,
    /// URI of the program that emitted the event.
    pub producer: String,
    /// The event schema.
    #[serde(rename = "schemaURL")]
    pub schema_url: String,
    /// Members this crate does not know, kept verbatim.
    #[serde(flatten)]
    pub extra: Extra,
}

impl JobEvent {
    /// A job event for `job`, now.
    pub fn new(job: Job) -> Self {
        Self {
            event_time: Timestamp::now(),
            job,
            inputs: Vec::new(),
            outputs: Vec::new(),
            producer: String::new(),
            schema_url: JOB_EVENT_SCHEMA_URL.into(),
            extra: Extra::new(),
        }
    }

    /// Add an input dataset.
    pub fn input(mut self, dataset: Dataset) -> Self {
        self.inputs.push(dataset);
        self
    }

    /// Add an output dataset.
    pub fn output(mut self, dataset: Dataset) -> Self {
        self.outputs.push(dataset);
        self
    }

    /// Set the producer and fill `_producer` on every facet that has none.
    pub fn with_producer(mut self, producer: impl Into<String>) -> Self {
        self.set_producer(producer);
        self
    }

    pub(crate) fn set_producer(&mut self, producer: impl Into<String>) {
        self.producer = producer.into();
        let p = self.producer.as_str();
        self.job.facets.fill_producer(p);
        for dataset in self.inputs.iter_mut().chain(self.outputs.iter_mut()) {
            dataset.fill_producer(p);
        }
    }
}

/// Static metadata about a dataset, outside any job (e.g. its schema or owners).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DatasetEvent {
    /// When it was observed.
    #[serde(rename = "eventTime")]
    pub event_time: Timestamp,
    /// The dataset.
    pub dataset: Dataset,
    /// URI of the program that emitted the event.
    pub producer: String,
    /// The event schema.
    #[serde(rename = "schemaURL")]
    pub schema_url: String,
    /// Members this crate does not know, kept verbatim.
    #[serde(flatten)]
    pub extra: Extra,
}

impl DatasetEvent {
    /// A dataset event for `dataset`, now.
    pub fn new(dataset: Dataset) -> Self {
        Self {
            event_time: Timestamp::now(),
            dataset,
            producer: String::new(),
            schema_url: DATASET_EVENT_SCHEMA_URL.into(),
            extra: Extra::new(),
        }
    }

    /// Set the producer and fill `_producer` on every facet that has none.
    pub fn with_producer(mut self, producer: impl Into<String>) -> Self {
        self.set_producer(producer);
        self
    }

    pub(crate) fn set_producer(&mut self, producer: impl Into<String>) {
        self.producer = producer.into();
        let p = self.producer.as_str();
        self.dataset.fill_producer(p);
    }
}

/// Any OpenLineage event. Parsed by shape: `eventType` or `run` → run event, `dataset` →
/// dataset event, otherwise `job` → job event.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(untagged)]
pub enum Event {
    /// A run event.
    Run(RunEvent),
    /// A job event.
    Job(JobEvent),
    /// A dataset event.
    Dataset(DatasetEvent),
}

impl Event {
    /// When the event happened.
    pub fn event_time(&self) -> Timestamp {
        match self {
            Self::Run(e) => e.event_time,
            Self::Job(e) => e.event_time,
            Self::Dataset(e) => e.event_time,
        }
    }

    /// The producer URI.
    pub fn producer(&self) -> &str {
        match self {
            Self::Run(e) => &e.producer,
            Self::Job(e) => &e.producer,
            Self::Dataset(e) => &e.producer,
        }
    }

    /// Set the producer and fill `_producer` on every facet that has none.
    pub fn with_producer(mut self, producer: impl Into<String>) -> Self {
        self.set_producer(producer);
        self
    }

    pub(crate) fn set_producer(&mut self, producer: impl Into<String>) {
        match self {
            Self::Run(e) => e.set_producer(producer),
            Self::Job(e) => e.set_producer(producer),
            Self::Dataset(e) => e.set_producer(producer),
        }
    }

    /// The run event, if this is one.
    pub fn as_run(&self) -> Option<&RunEvent> {
        match self {
            Self::Run(e) => Some(e),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EventKind {
    Run,
    Job,
    Dataset,
}

fn infer_event_kind(object: &serde_json::Map<String, Value>) -> Result<EventKind, &'static str> {
    let has = |key: &str| object.contains_key(key);
    if has("run") || has("eventType") {
        if has("dataset") {
            return Err("a run event must not have a `dataset` member");
        }
        if !has("job") {
            return Err("a run event must have a `job` member");
        }
        return Ok(EventKind::Run);
    }
    if has("dataset") {
        if has("job") {
            return Err("a dataset event must not have a `job` member");
        }
        return Ok(EventKind::Dataset);
    }
    if has("job") {
        return Ok(EventKind::Job);
    }
    Err("not an OpenLineage event: expected `run`/`eventType`, `job` or `dataset`")
}

impl<'de> Deserialize<'de> for Event {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        let object = value
            .as_object()
            .ok_or_else(|| D::Error::custom("an OpenLineage event must be a JSON object"))?;
        match infer_event_kind(object).map_err(D::Error::custom)? {
            EventKind::Run => serde_json::from_value(value).map(Event::Run),
            EventKind::Job => serde_json::from_value(value).map(Event::Job),
            EventKind::Dataset => serde_json::from_value(value).map(Event::Dataset),
        }
        .map_err(D::Error::custom)
    }
}

impl From<RunEvent> for Event {
    fn from(value: RunEvent) -> Self {
        Self::Run(value)
    }
}

impl From<JobEvent> for Event {
    fn from(value: JobEvent) -> Self {
        Self::Job(value)
    }
}

impl From<DatasetEvent> for Event {
    fn from(value: DatasetEvent) -> Self {
        Self::Dataset(value)
    }
}
