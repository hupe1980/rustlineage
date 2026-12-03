//! The in-memory view rebuilt from the event log: jobs, datasets, runs and the edges between them.

use super::{Limits, StoredEvent};
use crate::facets::ColumnLineage;
use crate::{Dataset, Event, EventType, Facets, Job, RunEvent};
use jiff::Timestamp;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use uuid::Uuid;

/// `(namespace, name)`.
pub(crate) type Key = (String, String);
/// `(namespace, name, field)`.
pub(crate) type ColumnKey = (String, String, String);

#[derive(Debug, Default)]
pub(crate) struct JobNode {
    pub facets: Map<String, Value>,
    pub inputs: BTreeSet<Key>,
    pub outputs: BTreeSet<Key>,
    /// Newest first.
    pub runs: VecDeque<Uuid>,
    pub updated: Option<Timestamp>,
    last_hash: u64,
}

#[derive(Debug, Default)]
pub(crate) struct DatasetNode {
    pub facets: Map<String, Value>,
    pub producers: BTreeSet<Key>,
    pub consumers: BTreeSet<Key>,
    /// Output field → the input fields it is computed from.
    pub columns: BTreeMap<String, BTreeSet<ColumnKey>>,
    pub updated: Option<Timestamp>,
    last_hash: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct RunEntry {
    pub stored: Arc<StoredEvent>,
    pub event_type: EventType,
    pub event_time: Timestamp,
}

#[derive(Debug)]
pub(crate) struct RunNode {
    pub job: Key,
    /// Ordered by event time.
    pub events: Vec<RunEntry>,
    pub state: EventType,
    state_time: Option<Timestamp>,
    pub started: Option<Timestamp>,
    pub ended: Option<Timestamp>,
    pub updated: Timestamp,
    pub facets: Map<String, Value>,
    pub inputs: BTreeSet<Key>,
    pub outputs: BTreeSet<Key>,
    pub parent: Option<Uuid>,
}

#[derive(Debug, Default)]
pub(crate) struct Index {
    pub jobs: BTreeMap<Key, JobNode>,
    pub datasets: BTreeMap<Key, DatasetNode>,
    pub runs: HashMap<Uuid, RunNode>,
    pub recent: VecDeque<Arc<StoredEvent>>,
    limits: Limits,
}

fn key(namespace: &str, name: &str) -> Key {
    (namespace.to_owned(), name.to_owned())
}

fn hash(json: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    json.hash(&mut hasher);
    hasher.finish()
}

/// Merge facets; one marked `_deleted: true` is removed.
fn merge(into: &mut Map<String, Value>, facets: &Facets) {
    for (name, value) in facets.iter() {
        if value.get("_deleted").and_then(Value::as_bool) == Some(true) {
            into.remove(name);
        } else {
            into.insert(name.clone(), value.clone());
        }
    }
}

impl Index {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }

    /// Whether `event` was already ingested: the same run event, or the same job or dataset
    /// event as the last one for that job or dataset.
    pub fn is_duplicate(&self, event: &Event, json: &str) -> bool {
        match event {
            Event::Run(e) => self.runs.get(&e.run.run_id).is_some_and(|run| {
                run.job == key(&e.job.namespace, &e.job.name)
                    && run.events.iter().any(|entry| {
                        entry.event_type == e.event_type && entry.event_time == e.event_time
                    })
            }),
            Event::Job(e) => self
                .jobs
                .get(&key(&e.job.namespace, &e.job.name))
                .is_some_and(|job| job.last_hash == hash(json)),
            Event::Dataset(e) => self
                .datasets
                .get(&key(&e.dataset.namespace, &e.dataset.name))
                .is_some_and(|dataset| dataset.last_hash == hash(json)),
        }
    }

    pub fn apply(&mut self, stored: Arc<StoredEvent>, event: &Event) {
        match event {
            Event::Run(e) => self.run_event(Arc::clone(&stored), e),
            Event::Job(e) => {
                let job = self.touch_job(&e.job, e.event_time, &e.inputs, &e.outputs);
                job.last_hash = hash(&stored.json);
            }
            Event::Dataset(e) => {
                let dataset = self.touch_dataset(&e.dataset, e.event_time);
                dataset.last_hash = hash(&stored.json);
            }
        }
        if self.recent.len() >= self.limits.recent_events {
            self.recent.pop_front();
        }
        self.recent.push_back(stored);
    }

    fn touch_job(
        &mut self,
        job: &Job,
        time: Timestamp,
        inputs: &[Dataset],
        outputs: &[Dataset],
    ) -> &mut JobNode {
        let job_key = key(&job.namespace, &job.name);
        for input in inputs {
            self.touch_dataset(input, time)
                .consumers
                .insert(job_key.clone());
        }
        for output in outputs {
            self.touch_dataset(output, time)
                .producers
                .insert(job_key.clone());
        }
        let node = self.jobs.entry(job_key).or_default();
        merge(&mut node.facets, &job.facets);
        node.inputs
            .extend(inputs.iter().map(|d| key(&d.namespace, &d.name)));
        node.outputs
            .extend(outputs.iter().map(|d| key(&d.namespace, &d.name)));
        node.updated = node.updated.max(Some(time));
        node
    }

    fn touch_dataset(&mut self, dataset: &Dataset, time: Timestamp) -> &mut DatasetNode {
        let node = self
            .datasets
            .entry(key(&dataset.namespace, &dataset.name))
            .or_default();
        merge(&mut node.facets, &dataset.facets);
        if let Ok(Some(lineage)) = dataset.facet::<ColumnLineage>() {
            for (field, inputs) in lineage.fields {
                let sources = inputs
                    .input_fields
                    .into_iter()
                    .map(|i| (i.namespace, i.name, i.field))
                    .collect();
                node.columns.insert(field, sources);
            }
        }
        node.updated = node.updated.max(Some(time));
        node
    }

    fn run_event(&mut self, stored: Arc<StoredEvent>, e: &RunEvent) {
        let job_key = key(&e.job.namespace, &e.job.name);
        let runs_per_job = self.limits.runs_per_job;
        let job = self.touch_job(&e.job, e.event_time, &e.inputs, &e.outputs);
        let id = e.run.run_id;
        let new_run = !job.runs.contains(&id);
        if new_run {
            job.runs.push_front(id);
        }
        let evicted = if job.runs.len() > runs_per_job {
            job.runs.pop_back()
        } else {
            None
        };
        if let Some(old) = evicted {
            self.runs.remove(&old);
        }
        let run = self.runs.entry(id).or_insert_with(|| RunNode {
            job: job_key,
            events: Vec::new(),
            state: e.event_type,
            state_time: None,
            started: None,
            ended: None,
            updated: e.event_time,
            facets: Map::new(),
            inputs: BTreeSet::new(),
            outputs: BTreeSet::new(),
            parent: None,
        });
        let entry = RunEntry {
            stored,
            event_type: e.event_type,
            event_time: e.event_time,
        };
        let at = run.events.partition_point(|x| x.event_time <= e.event_time);
        run.events.insert(at, entry);
        if run.events.len() > self.limits.events_per_run {
            run.events.remove(0);
        }
        run.transition(e.event_type, e.event_time);
        run.updated = run.updated.max(e.event_time);
        merge(&mut run.facets, &e.run.facets);
        if let Ok(Some(parent)) = e.run.facet::<crate::facets::Parent>() {
            run.parent = Some(parent.run.run_id);
        }
        run.inputs
            .extend(e.inputs.iter().map(|d| key(&d.namespace, &d.name)));
        run.outputs
            .extend(e.outputs.iter().map(|d| key(&d.namespace, &d.name)));
    }
}

impl RunNode {
    /// The state is the latest event by time; a terminal event outranks a later non-terminal one,
    /// and `OTHER` only adds facets.
    fn transition(&mut self, event_type: EventType, time: Timestamp) {
        if event_type == EventType::Start {
            self.started = Some(self.started.map_or(time, |t| t.min(time)));
        }
        if event_type == EventType::Other {
            return;
        }
        let terminal = self.state.is_terminal() && self.state_time.is_some();
        let later = self.state_time.is_none_or(|t| time >= t);
        let wins = if event_type.is_terminal() {
            !terminal || later
        } else {
            !terminal && later
        };
        if wins {
            self.state = event_type;
            self.state_time = Some(time);
            if event_type.is_terminal() {
                self.ended = Some(time);
            }
        }
    }
}
