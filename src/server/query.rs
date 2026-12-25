//! What the read API answers: lists, details and lineage graphs.

use super::index::{ColumnKey, DatasetNode, Index, JobNode, Key, RunNode};
use crate::EventType;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use uuid::Uuid;

/// The default page size.
pub const DEFAULT_PAGE_SIZE: usize = 100;
/// The largest page size.
pub const MAX_PAGE_SIZE: usize = 1_000;
/// The default graph depth.
pub const DEFAULT_DEPTH: usize = 3;
/// The largest graph depth.
pub const MAX_DEPTH: usize = 20;

/// A window of a list: `offset` items skipped, at most `limit` returned (capped at
/// [`MAX_PAGE_SIZE`]).
///
/// ```
/// use rustlineage::server::Page;
/// let page = Page { offset: 100, limit: 50 };
/// assert_eq!(Page::default().limit, 100);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Page {
    /// Items to skip.
    pub offset: usize,
    /// Items to return.
    pub limit: usize,
}

impl Default for Page {
    fn default() -> Self {
        Self {
            offset: 0,
            limit: DEFAULT_PAGE_SIZE,
        }
    }
}

/// One page of a list and the list's length.
///
/// Returned by [`Lineage::jobs`](super::Lineage::jobs), which shows it in use.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Paged<T> {
    /// The items on this page.
    pub items: Vec<T>,
    /// Items in the whole list.
    pub total: usize,
    /// Items skipped.
    pub offset: usize,
    /// The page size applied.
    pub limit: usize,
}

impl<T> Paged<T> {
    fn of<'a, S: 'a>(
        page: Page,
        all: impl ExactSizeIterator<Item = S>,
        map: impl Fn(S) -> T,
    ) -> Self {
        let limit = page.limit.clamp(1, MAX_PAGE_SIZE);
        let total = all.len();
        let items = all.skip(page.offset).take(limit).map(map).collect();
        Self {
            items,
            total,
            offset: page.offset,
            limit,
        }
    }
}

/// A job or dataset by namespace and name.
///
/// Returned by [`Lineage::job`](super::Lineage::job), which shows it in use.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct NodeRef {
    /// Namespace.
    pub namespace: String,
    /// Name.
    pub name: String,
}

impl From<&Key> for NodeRef {
    fn from((namespace, name): &Key) -> Self {
        Self {
            namespace: namespace.clone(),
            name: name.clone(),
        }
    }
}

fn refs<'a>(keys: impl IntoIterator<Item = &'a Key>) -> Vec<NodeRef> {
    keys.into_iter().map(NodeRef::from).collect()
}

/// A namespace and what it holds.
///
/// Returned by [`Lineage::namespaces`](super::Lineage::namespaces), which shows it in use.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct NamespaceSummary {
    /// Namespace.
    pub name: String,
    /// Jobs in it.
    pub jobs: usize,
    /// Datasets in it.
    pub datasets: usize,
}

/// A run, briefly.
///
/// Returned by [`Lineage::job`](super::Lineage::job), which shows it in use.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunSummary {
    /// Run id.
    pub id: Uuid,
    /// The latest state by event time.
    pub state: EventType,
    /// When it started.
    pub started: Option<Timestamp>,
    /// When it ended.
    pub ended: Option<Timestamp>,
    /// Its latest event time.
    pub updated: Timestamp,
}

/// A job in a list.
///
/// Returned by [`Lineage::jobs`](super::Lineage::jobs), which shows it in use.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobSummary {
    /// Namespace.
    pub namespace: String,
    /// Name.
    pub name: String,
    /// Datasets it reads.
    pub inputs: Vec<NodeRef>,
    /// Datasets it writes.
    pub outputs: Vec<NodeRef>,
    /// Its newest run.
    pub latest_run: Option<RunSummary>,
    /// Its latest event time.
    pub updated: Option<Timestamp>,
}

/// A job with its facets and recent runs.
///
/// Returned by [`Lineage::job`](super::Lineage::job), which shows it in use.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct JobDetail {
    /// The summary.
    #[serde(flatten)]
    pub summary: JobSummary,
    /// Latest facets.
    pub facets: Map<String, Value>,
    /// Recent runs, newest first.
    pub runs: Vec<RunSummary>,
}

/// A dataset in a list.
///
/// Returned by [`Lineage::datasets`](super::Lineage::datasets), which shows it in use.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DatasetSummary {
    /// Namespace.
    pub namespace: String,
    /// Name.
    pub name: String,
    /// Jobs that write it.
    pub producers: Vec<NodeRef>,
    /// Jobs that read it.
    pub consumers: Vec<NodeRef>,
    /// Its latest event time.
    pub updated: Option<Timestamp>,
}

/// A dataset with its facets and column lineage.
///
/// Returned by [`Lineage::dataset`](super::Lineage::dataset), which shows it in use.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DatasetDetail {
    /// The summary.
    #[serde(flatten)]
    pub summary: DatasetSummary,
    /// Latest facets.
    pub facets: Map<String, Value>,
    /// Field → the input fields it is computed from.
    pub columns: BTreeMap<String, Vec<ColumnRef>>,
}

/// A field of a dataset.
///
/// Returned by [`Lineage::dataset`](super::Lineage::dataset), which shows it in use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ColumnRef {
    /// Namespace.
    pub namespace: String,
    /// Dataset name.
    pub name: String,
    /// Field.
    pub field: String,
}

/// One event of a run.
///
/// Returned by [`Lineage::run`](super::Lineage::run), which shows it in use.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunEventRef {
    /// Its sequence number.
    pub seq: u64,
    /// Its type.
    pub event_type: EventType,
    /// Its time.
    pub event_time: Timestamp,
    /// The event as the producer sent it.
    pub event: Box<RawValue>,
}

impl PartialEq for RunEventRef {
    fn eq(&self, other: &Self) -> bool {
        (self.seq, self.event_type, self.event_time, self.event.get())
            == (
                other.seq,
                other.event_type,
                other.event_time,
                other.event.get(),
            )
    }
}

/// A run with its job, facets, datasets and events.
///
/// Returned by [`Lineage::run`](super::Lineage::run), which shows it in use.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RunDetail {
    /// The summary.
    #[serde(flatten)]
    pub summary: RunSummary,
    /// The job.
    pub job: NodeRef,
    /// The parent run, if any.
    pub parent: Option<Uuid>,
    /// Merged run facets.
    pub facets: Map<String, Value>,
    /// Datasets read.
    pub inputs: Vec<NodeRef>,
    /// Datasets written.
    pub outputs: Vec<NodeRef>,
    /// Its events by time (the most recent ones past the cap).
    pub events: Vec<RunEventRef>,
}

/// The default number of search hits.
pub const DEFAULT_SEARCH_HITS: usize = 20;
/// The most search hits.
pub const MAX_SEARCH_HITS: usize = 100;

/// A job or dataset whose name or namespace matches a search.
///
/// Returned by [`Lineage::search`](super::Lineage::search), which shows it in use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SearchHit {
    /// `job` or `dataset`.
    #[serde(rename = "type")]
    pub kind: NodeKind,
    /// Namespace.
    pub namespace: String,
    /// Name.
    pub name: String,
    /// For a job, the state of its latest run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<EventType>,
    /// Its latest event time.
    pub updated: Option<Timestamp>,
}

/// What a graph starts from.
///
/// Returned by [`Lineage::graph`](super::Lineage::graph), which shows it in use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeKind {
    /// A job.
    Job,
    /// A dataset.
    Dataset,
}

/// Which way a graph grows from its start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    /// Towards the sources.
    Upstream,
    /// Towards the consumers.
    Downstream,
    /// Both ways.
    #[default]
    Both,
}

/// A lineage graph request.
///
/// ```
/// use rustlineage::server::{Direction, GraphQuery};
/// let query = GraphQuery::dataset("s3://lake", "marts/daily_sales")
///     .direction(Direction::Upstream)
///     .depth(5);
/// let columns = GraphQuery::dataset("s3://lake", "marts/daily_sales").columns();
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GraphQuery {
    /// The start's kind.
    #[serde(rename = "type")]
    pub kind: NodeKind,
    /// The start's namespace.
    pub namespace: String,
    /// The start's name.
    pub name: String,
    /// Hops from the start (default [`DEFAULT_DEPTH`], at most [`MAX_DEPTH`]).
    #[serde(default = "default_depth")]
    pub depth: usize,
    /// Which way to go.
    #[serde(default)]
    pub direction: Direction,
    /// Column lineage instead of jobs and datasets (start must be a dataset).
    #[serde(default)]
    pub columns: bool,
}

fn default_depth() -> usize {
    DEFAULT_DEPTH
}

impl GraphQuery {
    /// Start from a job.
    pub fn job(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self::new(NodeKind::Job, namespace.into(), name.into())
    }

    /// Start from a dataset.
    pub fn dataset(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self::new(NodeKind::Dataset, namespace.into(), name.into())
    }

    fn new(kind: NodeKind, namespace: String, name: String) -> Self {
        Self {
            kind,
            namespace,
            name,
            depth: DEFAULT_DEPTH,
            direction: Direction::Both,
            columns: false,
        }
    }

    /// Set the depth.
    pub fn depth(mut self, depth: usize) -> Self {
        self.depth = depth;
        self
    }

    /// Set the direction.
    pub fn direction(mut self, direction: Direction) -> Self {
        self.direction = direction;
        self
    }

    /// Follow column lineage.
    pub fn columns(mut self) -> Self {
        self.columns = true;
        self
    }
}

/// A node of a lineage graph.
///
/// Returned by [`Lineage::graph`](super::Lineage::graph), which shows it in use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GraphNode {
    /// `job:{namespace}:{name}`, `dataset:{namespace}:{name}` or
    /// `column:{namespace}:{name}:{field}`: unique, but not meant to be parsed.
    pub id: String,
    /// `job`, `dataset` or `column`.
    #[serde(rename = "type")]
    pub kind: &'static str,
    /// Namespace.
    pub namespace: String,
    /// Name.
    pub name: String,
    /// The field, for a column.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    /// The state of a job's latest run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<EventType>,
}

/// An edge of a lineage graph, in the direction data flows.
///
/// Returned by [`Lineage::graph`](super::Lineage::graph), which shows it in use.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct GraphEdge {
    /// Where data comes from.
    pub from: String,
    /// Where it goes.
    pub to: String,
}

/// A lineage graph.
///
/// Returned by [`Lineage::graph`](super::Lineage::graph), which shows it in use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Graph {
    /// The nodes, the start first.
    pub nodes: Vec<GraphNode>,
    /// The edges among them.
    pub edges: Vec<GraphEdge>,
    /// Whether the node cap cut the graph short.
    pub truncated: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Id {
    Job(Key),
    Dataset(Key),
    Column(ColumnKey),
}

impl Id {
    fn node(&self, index: &Index) -> GraphNode {
        let (kind, ns, name, field) = match self {
            Id::Job((ns, name)) => ("job", ns, name, None),
            Id::Dataset((ns, name)) => ("dataset", ns, name, None),
            Id::Column((ns, name, field)) => ("column", ns, name, Some(field.clone())),
        };
        GraphNode {
            id: self.to_string(),
            kind,
            namespace: ns.clone(),
            name: name.clone(),
            field,
            state: match self {
                Id::Job(key) => index.latest_state(key),
                _ => None,
            },
        }
    }
}

impl std::fmt::Display for Id {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Id::Job((ns, name)) => write!(f, "job:{ns}:{name}"),
            Id::Dataset((ns, name)) => write!(f, "dataset:{ns}:{name}"),
            Id::Column((ns, name, field)) => write!(f, "column:{ns}:{name}:{field}"),
        }
    }
}

impl Index {
    pub fn namespaces(&self) -> Vec<NamespaceSummary> {
        let mut counts: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
        for (ns, _) in self.jobs.keys() {
            counts.entry(ns).or_default().0 += 1;
        }
        for (ns, _) in self.datasets.keys() {
            counts.entry(ns).or_default().1 += 1;
        }
        counts
            .into_iter()
            .map(|(name, (jobs, datasets))| NamespaceSummary {
                name: name.to_owned(),
                jobs,
                datasets,
            })
            .collect()
    }

    /// The entries of a namespace, most recently updated first, then by name.
    fn in_namespace<'a, T>(
        map: &'a BTreeMap<Key, T>,
        namespace: &str,
        updated: fn(&T) -> Option<Timestamp>,
    ) -> Vec<(&'a Key, &'a T)> {
        let mut entries: Vec<_> = map
            .range((namespace.to_owned(), String::new())..)
            .take_while(|((ns, _), _)| ns == namespace)
            .collect();
        entries.sort_by(|a, b| updated(b.1).cmp(&updated(a.1)).then_with(|| a.0.cmp(b.0)));
        entries
    }

    pub fn jobs(&self, namespace: &str, page: Page) -> Paged<JobSummary> {
        let all = Self::in_namespace(&self.jobs, namespace, |j| j.updated);
        Paged::of(page, all.into_iter(), |(k, job)| self.job_summary(k, job))
    }

    pub fn job(&self, namespace: &str, name: &str) -> Option<JobDetail> {
        let k = (namespace.to_owned(), name.to_owned());
        let job = self.jobs.get(&k)?;
        Some(JobDetail {
            summary: self.job_summary(&k, job),
            facets: job.facets.clone(),
            runs: job
                .runs
                .iter()
                .filter_map(|id| self.runs.get(id).map(|run| run_summary(*id, run)))
                .collect(),
        })
    }

    fn job_summary(&self, (namespace, name): &Key, job: &JobNode) -> JobSummary {
        JobSummary {
            namespace: namespace.clone(),
            name: name.clone(),
            inputs: refs(&job.edges.inputs),
            outputs: refs(&job.edges.outputs),
            latest_run: job
                .runs
                .front()
                .and_then(|id| self.runs.get(id).map(|run| run_summary(*id, run))),
            updated: job.updated,
        }
    }

    pub fn datasets(&self, namespace: &str, page: Page) -> Paged<DatasetSummary> {
        let all = Self::in_namespace(&self.datasets, namespace, |d| d.updated);
        Paged::of(page, all.into_iter(), |(k, d)| dataset_summary(k, d))
    }

    pub fn dataset(&self, namespace: &str, name: &str) -> Option<DatasetDetail> {
        let k = (namespace.to_owned(), name.to_owned());
        let dataset = self.datasets.get(&k)?;
        Some(DatasetDetail {
            summary: dataset_summary(&k, dataset),
            facets: dataset.facets.clone(),
            columns: dataset
                .columns()
                .map(|(field, _)| {
                    let sources = dataset.sources(field).into_iter();
                    let sources = sources.map(|(namespace, name, field)| ColumnRef {
                        namespace,
                        name,
                        field,
                    });
                    (field.clone(), sources.collect())
                })
                .collect(),
        })
    }

    pub fn run(&self, id: Uuid) -> Option<RunDetail> {
        let run = self.runs.get(&id)?;
        Some(RunDetail {
            summary: run_summary(id, run),
            job: NodeRef::from(&run.job),
            parent: run.parent,
            facets: run.facets.clone(),
            inputs: refs(&run.edges.inputs),
            outputs: refs(&run.edges.outputs),
            events: run
                .events
                .iter()
                .map(|e| RunEventRef {
                    seq: e.stored.seq,
                    event_type: e.event_type,
                    event_time: e.event_time,
                    event: RawValue::from_string(e.stored.json.to_string())
                        .expect("stored events are JSON"),
                })
                .collect(),
        })
    }

    pub fn graph(&self, query: &GraphQuery, max_nodes: usize) -> Option<Graph> {
        let start = (query.namespace.clone(), query.name.clone());
        let start = match query.kind {
            NodeKind::Job => self.jobs.contains_key(&start).then_some(Id::Job(start))?,
            NodeKind::Dataset => self
                .datasets
                .contains_key(&start)
                .then_some(Id::Dataset(start))?,
        };
        let up = query.direction != Direction::Downstream;
        let down = query.direction != Direction::Upstream;
        let consumers = (query.columns && down).then(|| self.column_consumers());
        // Neighbours of a node: (upstream ones, downstream ones).
        let neighbours = |id: &Id| -> (Vec<Id>, Vec<Id>) {
            match id {
                Id::Job(k) => self
                    .jobs
                    .get(k)
                    .map(|j| {
                        (
                            ids(&j.edges.inputs, Id::Dataset),
                            ids(&j.edges.outputs, Id::Dataset),
                        )
                    })
                    .unwrap_or_default(),
                Id::Dataset(k) => self
                    .datasets
                    .get(k)
                    .map(|d| (ids(&d.producers, Id::Job), ids(&d.consumers, Id::Job)))
                    .unwrap_or_default(),
                Id::Column(c) => {
                    let (ns, name, field) = c;
                    let sources = self
                        .datasets
                        .get(&(ns.clone(), name.clone()))
                        .map(|d| ids(&d.sources(field), Id::Column))
                        .unwrap_or_default();
                    let targets = consumers
                        .as_ref()
                        .and_then(|m| m.get(c))
                        .map(|t| ids(t, Id::Column))
                        .unwrap_or_default();
                    (sources, targets)
                }
            }
        };

        // Column lineage starts from every field of the dataset that has lineage either way.
        let roots: Vec<Id> = match (&start, query.columns) {
            (Id::Dataset(k), true) => {
                let mut fields: BTreeSet<&String> =
                    self.datasets[k].columns().map(|(field, _)| field).collect();
                if let Some(m) = &consumers {
                    let own = m.keys().filter(|(ns, name, _)| (ns, name) == (&k.0, &k.1));
                    fields.extend(own.map(|(_, _, field)| field));
                }
                let column = |f: &String| Id::Column((k.0.clone(), k.1.clone(), f.clone()));
                fields.into_iter().map(column).collect()
            }
            (Id::Job(_), true) => Vec::new(),
            _ => vec![start],
        };

        let mut seen: Vec<Id> = Vec::new();
        let mut known: HashSet<Id> = HashSet::new();
        let mut edges = BTreeSet::new();
        let mut queue: VecDeque<(Id, usize)> = VecDeque::new();
        let mut truncated = false;
        for root in roots {
            if known.insert(root.clone()) {
                seen.push(root.clone());
                queue.push_back((root, 0));
            }
        }
        if seen.len() > max_nodes {
            seen.truncate(max_nodes);
            truncated = true;
        }
        let depth = query.depth.min(MAX_DEPTH);
        while let Some((id, hops)) = queue.pop_front() {
            if hops >= depth || truncated {
                continue;
            }
            let (ups, downs) = neighbours(&id);
            let ups = ups
                .into_iter()
                .filter(|_| up)
                .map(|n| (n.clone(), (n, id.clone())));
            let downs = downs
                .into_iter()
                .filter(|_| down)
                .map(|n| (n.clone(), (id.clone(), n)));
            for (next, (from, to)) in ups.chain(downs) {
                if !known.contains(&next) {
                    if seen.len() >= max_nodes {
                        truncated = true;
                        break;
                    }
                    known.insert(next.clone());
                    seen.push(next.clone());
                    queue.push_back((next, hops + 1));
                }
                edges.insert(GraphEdge {
                    from: from.to_string(),
                    to: to.to_string(),
                });
            }
        }
        Some(Graph {
            nodes: seen.iter().map(|id| id.node(self)).collect(),
            edges: edges.into_iter().collect(),
            truncated,
        })
    }

    fn latest_state(&self, job: &Key) -> Option<EventType> {
        let id = self.jobs.get(job)?.runs.front()?;
        self.runs.get(id).map(|run| run.state)
    }

    pub fn search(&self, query: &str, limit: usize) -> Vec<SearchHit> {
        let q = query.trim().to_lowercase();
        if q.is_empty() {
            return Vec::new();
        }
        // Lower rank first: the exact name; a name that starts with it, or whose last segment
        // (`raw/orders`, `shop.public.orders`) is it; anywhere in the name; only in the namespace.
        let rank = |(ns, name): &Key| {
            let name = name.to_lowercase();
            let last = name.rsplit(['/', '.']).next().unwrap_or(&name);
            if name == q {
                Some(0)
            } else if name.starts_with(&q) || last == q {
                Some(1)
            } else if name.contains(&q) {
                Some(2)
            } else if ns.to_lowercase().contains(&q) {
                Some(3)
            } else {
                None
            }
        };
        let jobs = self.jobs.iter().filter_map(|(k, j)| {
            let hit = SearchHit {
                kind: NodeKind::Job,
                namespace: k.0.clone(),
                name: k.1.clone(),
                state: self.latest_state(k),
                updated: j.updated,
            };
            rank(k).map(|r| (r, hit))
        });
        let datasets = self.datasets.iter().filter_map(|(k, d)| {
            let hit = SearchHit {
                kind: NodeKind::Dataset,
                namespace: k.0.clone(),
                name: k.1.clone(),
                state: None,
                updated: d.updated,
            };
            rank(k).map(|r| (r, hit))
        });
        let mut hits: Vec<(u8, SearchHit)> = jobs.chain(datasets).collect();
        hits.sort_by(|(ra, a), (rb, b)| {
            ra.cmp(rb)
                .then(b.updated.cmp(&a.updated))
                .then(a.name.cmp(&b.name))
        });
        hits.into_iter()
            .take(limit.clamp(1, MAX_SEARCH_HITS))
            .map(|(_, hit)| hit)
            .collect()
    }

    /// Input field → the output fields computed from it.
    fn column_consumers(&self) -> HashMap<ColumnKey, BTreeSet<ColumnKey>> {
        let mut map: HashMap<ColumnKey, BTreeSet<ColumnKey>> = HashMap::new();
        for ((ns, name), dataset) in &self.datasets {
            for (field, sources) in dataset.columns() {
                for source in sources {
                    map.entry(source.clone()).or_default().insert((
                        ns.clone(),
                        name.clone(),
                        field.clone(),
                    ));
                }
            }
        }
        map
    }
}

fn ids<K: Clone>(keys: &BTreeSet<K>, id: fn(K) -> Id) -> Vec<Id> {
    keys.iter().cloned().map(id).collect()
}

fn run_summary(id: Uuid, run: &RunNode) -> RunSummary {
    RunSummary {
        id,
        state: run.state,
        started: run.started,
        ended: run.ended,
        updated: run.updated,
    }
}

fn dataset_summary((namespace, name): &Key, dataset: &DatasetNode) -> DatasetSummary {
    DatasetSummary {
        namespace: namespace.clone(),
        name: name.clone(),
        producers: refs(&dataset.producers),
        consumers: refs(&dataset.consumers),
        updated: dataset.updated,
    }
}
