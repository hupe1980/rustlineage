//! The in-memory view rebuilt from the event log: jobs, datasets, runs and the edges between them.

use super::flow::{Columns, Flow};
use super::{Limits, StoredEvent};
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

/// What a job reads and writes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Edges {
    pub inputs: BTreeSet<Key>,
    pub outputs: BTreeSet<Key>,
}

impl Edges {
    fn extend(&mut self, inputs: &BTreeSet<Key>, outputs: &BTreeSet<Key>) {
        self.inputs.extend(inputs.iter().cloned());
        self.outputs.extend(outputs.iter().cloned());
    }

    fn is_empty(&self) -> bool {
        self.inputs.is_empty() && self.outputs.is_empty()
    }
}

#[derive(Debug, Default)]
pub(crate) struct JobNode {
    pub facets: Map<String, Value>,
    /// What it reads and writes now (see [`Index::relink`]).
    pub edges: Edges,
    /// What job events declare.
    declared: Edges,
    /// The run that began last first.
    pub runs: VecDeque<Uuid>,
    pub updated: Option<Timestamp>,
    last_hash: u64,
}

#[derive(Debug, Default)]
pub(crate) struct DatasetNode {
    pub facets: Map<String, Value>,
    pub producers: BTreeSet<Key>,
    pub consumers: BTreeSet<Key>,
    /// Column lineage by who reported it: a job that writes the dataset, or `None` for others.
    columns: BTreeMap<Option<Key>, (Timestamp, Columns)>,
    pub updated: Option<Timestamp>,
    last_hash: u64,
}

impl DatasetNode {
    /// Every reported field with its sources; a field reported twice appears twice.
    pub fn columns(&self) -> impl Iterator<Item = (&String, &BTreeSet<ColumnKey>)> {
        self.columns.values().flat_map(|(_, columns)| columns)
    }

    /// The input fields `field` is computed from.
    pub fn sources(&self, field: &str) -> BTreeSet<ColumnKey> {
        let reported = self.columns.values().filter_map(|(_, c)| c.get(field));
        reported.flatten().cloned().collect()
    }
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
    /// Its earliest event time.
    pub began: Timestamp,
    pub started: Option<Timestamp>,
    pub ended: Option<Timestamp>,
    pub updated: Timestamp,
    pub facets: Map<String, Value>,
    pub edges: Edges,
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

/// Merge facets of an event at `time` into ones last updated at `updated`; one marked
/// `_deleted: true` is removed. An older event only fills in what is missing.
fn merge(
    into: &mut Map<String, Value>,
    facets: &Facets,
    updated: Option<Timestamp>,
    time: Timestamp,
) {
    let newer = updated.is_none_or(|updated| time >= updated);
    for (name, value) in facets.iter() {
        let deleted = value.get("_deleted").and_then(Value::as_bool) == Some(true);
        if deleted && newer {
            into.remove(name);
        } else if !deleted && (newer || !into.contains_key(name)) {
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

    /// Whether `event` was already ingested: an identical event of the same run, or the same job or
    /// dataset event as the last one for that job or dataset.
    pub fn is_duplicate(&self, event: &Event, json: &str) -> bool {
        match event {
            Event::Run(e) => self.runs.get(&e.run.run_id).is_some_and(|run| {
                let at = run.events.partition_point(|x| x.event_time < e.event_time);
                run.events[at..]
                    .iter()
                    .take_while(|entry| entry.event_time == e.event_time)
                    .any(|entry| *entry.stored.json == *json)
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

    pub fn apply(&mut self, stored: Arc<StoredEvent>, event: &Event, flow: &Flow) {
        let time = event.event_time();
        match event {
            Event::Run(e) => {
                self.describe(&e.inputs, time);
                self.describe(&e.outputs, time);
                let job = self.touch_job(&e.job, time);
                self.run_event(Arc::clone(&stored), e, flow);
                self.relink(&job, flow);
                self.report_columns(Some(&job), flow, time);
            }
            Event::Job(e) => {
                self.describe(&e.inputs, time);
                self.describe(&e.outputs, time);
                let key = self.touch_job(&e.job, time);
                let job = self.jobs.entry(key.clone()).or_default();
                job.last_hash = hash(&stored.json);
                if !flow.is_empty() && job.updated == Some(time) {
                    job.declared = Edges {
                        inputs: flow.inputs.clone(),
                        outputs: flow.outputs.clone(),
                    };
                }
                self.relink(&key, flow);
                self.report_columns(Some(&key), flow, time);
            }
            Event::Dataset(e) => {
                self.describe(std::slice::from_ref(&e.dataset), time);
                let key = key(&e.dataset.namespace, &e.dataset.name);
                self.datasets.entry(key).or_default().last_hash = hash(&stored.json);
                self.report_columns(None, flow, time);
            }
        }
        if self.recent.len() >= self.limits.recent_events {
            self.recent.pop_front();
        }
        self.recent.push_back(stored);
    }

    fn touch_job(&mut self, job: &Job, time: Timestamp) -> Key {
        let key = key(&job.namespace, &job.name);
        let node = self.jobs.entry(key.clone()).or_default();
        merge(&mut node.facets, &job.facets, node.updated, time);
        node.updated = node.updated.max(Some(time));
        key
    }

    fn describe(&mut self, datasets: &[Dataset], time: Timestamp) {
        for dataset in datasets {
            let key = key(&dataset.namespace, &dataset.name);
            let node = self.datasets.entry(key).or_default();
            merge(&mut node.facets, &dataset.facets, node.updated, time);
            node.updated = node.updated.max(Some(time));
        }
    }

    /// Set a job's edges to what it reads and writes now: what job events declare, and what its
    /// runs report from the newest back to the newest completed one that names datasets. A run
    /// still going, or failed, cannot tell that a dataset is no longer used, so without a completed
    /// one nothing is dropped.
    fn relink(&mut self, key: &Key, flow: &Flow) {
        let Some(job) = self.jobs.get(key) else {
            return;
        };
        let mut edges = job.declared.clone();
        let mut settled = job.runs.is_empty() && !edges.is_empty();
        for run in job.runs.iter().filter_map(|id| self.runs.get(id)) {
            edges.extend(&run.edges.inputs, &run.edges.outputs);
            if run.state == EventType::Complete && !run.edges.is_empty() {
                settled = true;
                break;
            }
        }
        if !settled {
            edges.extend(&job.edges.inputs, &job.edges.outputs);
            edges.extend(&flow.inputs, &flow.outputs);
        }
        if edges == job.edges {
            return;
        }
        let updated = job.updated;
        for (old, new, side) in [
            (&job.edges.inputs, &edges.inputs, Side::Consumer),
            (&job.edges.outputs, &edges.outputs, Side::Producer),
        ] {
            for gone in old.difference(new) {
                if let Some(dataset) = self.datasets.get_mut(gone) {
                    match side {
                        Side::Consumer => dataset.consumers.remove(key),
                        Side::Producer => {
                            dataset.columns.remove(&Some(key.clone()));
                            dataset.producers.remove(key)
                        }
                    };
                }
            }
            for added in new.difference(old) {
                let dataset = self.datasets.entry(added.clone()).or_default();
                // Named by a lineage facet only: nothing else has dated it.
                dataset.updated = dataset.updated.or(updated);
                match side {
                    Side::Consumer => dataset.consumers.insert(key.clone()),
                    Side::Producer => dataset.producers.insert(key.clone()),
                };
            }
        }
        if let Some(job) = self.jobs.get_mut(key) {
            job.edges = edges;
        }
    }

    /// Replace the column lineage `job` reported before for the datasets it still writes.
    fn report_columns(&mut self, job: Option<&Key>, flow: &Flow, time: Timestamp) {
        for (key, columns) in &flow.columns {
            let writer = job.filter(|_| flow.outputs.contains(key));
            let dataset = self.datasets.entry(key.clone()).or_default();
            if writer.is_some_and(|job| !dataset.producers.contains(job)) {
                continue; // an old run's output, no longer written
            }
            let known = dataset.columns.get(&writer.cloned());
            if known.is_none_or(|(at, _)| *at <= time) {
                let report = (time, columns.clone());
                dataset.columns.insert(writer.cloned(), report);
            }
        }
    }

    fn run_event(&mut self, stored: Arc<StoredEvent>, e: &RunEvent, flow: &Flow) {
        let id = e.run.run_id;
        let job_key = key(&e.job.namespace, &e.job.name);
        let new = !self.runs.contains_key(&id);
        let run = self.runs.entry(id).or_insert_with(|| RunNode {
            job: job_key.clone(),
            events: Vec::new(),
            state: e.event_type,
            state_time: None,
            began: e.event_time,
            started: None,
            ended: None,
            updated: e.event_time,
            facets: Map::new(),
            edges: Edges::default(),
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
        merge(
            &mut run.facets,
            &e.run.facets,
            Some(run.updated),
            e.event_time,
        );
        run.updated = run.updated.max(e.event_time);
        if let Ok(Some(parent)) = e.run.facet::<crate::facets::Parent>() {
            run.parent = Some(parent.run.run_id);
        }
        // A run id two jobs report stays with the first: its history is that job's.
        if run.job != job_key {
            return;
        }
        run.edges.extend(&flow.inputs, &flow.outputs);
        let moved = e.event_time < run.began;
        run.began = run.began.min(e.event_time);
        if new || moved {
            self.order_run(id, &job_key);
        }
    }

    /// Put a run in its place in its job's history, and forget the oldest past the cap.
    fn order_run(&mut self, id: Uuid, job: &Key) {
        let (Some(job), Some(run)) = (self.jobs.get_mut(job), self.runs.get(&id)) else {
            return;
        };
        job.runs.retain(|other| *other != id);
        let began = run.began;
        let at = job
            .runs
            .partition_point(|other| self.runs.get(other).is_some_and(|r| r.began > began));
        job.runs.insert(at, id);
        if job.runs.len() > self.limits.runs_per_job.max(1)
            && let Some(oldest) = job.runs.pop_back()
        {
            self.runs.remove(&oldest);
        }
    }
}

#[derive(Clone, Copy)]
enum Side {
    Consumer,
    Producer,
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
