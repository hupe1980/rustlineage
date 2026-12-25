//! An embeddable OpenLineage server: ingest events, keep them, query the lineage.
//!
//! [`Lineage`] opens on a [`Store`], rebuilds its index from it and serves the same data three
//! ways: Rust methods, an axum [`Router`](Lineage::router) and a live [`subscribe`](Lineage::subscribe)
//! channel. Ingest is Marquez-compatible (`POST /api/v1/lineage`), so every OpenLineage producer
//! can send to it unchanged.
//!
//! ```no_run
//! use rustlineage::server::{JsonlStore, Lineage};
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let lineage = Lineage::open(JsonlStore::open("lineage.jsonl")?).await?;
//! let app = axum::Router::new().merge(lineage.router());
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:5000").await?;
//! axum::serve(listener, app).await?;
//! # Ok(()) }
//! ```
//!
//! The parts:
//!
//! - a [`Store`] keeps every accepted event: [`MemoryStore`] (bounded), [`JsonlStore`] (an
//!   append-only file), or your own;
//! - the index, in memory, answers queries; [`Lineage::open`] rebuilds it from the store;
//! - the [`Router`](Lineage::router) is an axum 0.8 `Router`: ingest, the read API under
//!   `/api/v1`, a live stream, and with the `ui` feature the web console under `ui/`.
//!
//! A job's edges are what it reads and writes now: what job events declare, and what its runs
//! report back to the last completed one that names datasets.
//!
//! Only ingest is Marquez-compatible; the read API is this server's own, described by
//! `/api/v1/openapi.json`.
//!
//! The router has no authentication: mount it behind your own, or use the `rustlineage serve`
//! binary, which takes a token. Without the client:
//! `cargo add rustlineage --no-default-features --features server`.

mod batch;
mod flow;
mod http;
mod index;
mod query;
mod store;
#[cfg(feature = "ui")]
pub mod ui;

pub use async_trait::async_trait;
pub use batch::{BatchFailure, BatchReport, BatchStatus, BatchSummary};
pub use query::{
    ColumnRef, DEFAULT_DEPTH, DEFAULT_PAGE_SIZE, DEFAULT_SEARCH_HITS, DatasetDetail,
    DatasetSummary, Direction, Graph, GraphEdge, GraphNode, GraphQuery, JobDetail, JobSummary,
    MAX_DEPTH, MAX_PAGE_SIZE, MAX_SEARCH_HITS, NamespaceSummary, NodeKind, NodeRef, Page, Paged,
    RunDetail, RunEventRef, RunSummary, SearchHit,
};
pub use store::{DEFAULT_MEMORY_CAPACITY, Durability, JsonlStore, MemoryStore, Store, StoredEvent};

use crate::{Dataset, Event, Problems};
use flow::Flow;
use index::Index;
use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, RwLock, RwLockReadGuard};
use tokio::sync::{Mutex, broadcast};
use uuid::Uuid;

/// Caps that keep the server's memory and work bounded, whatever producers send.
///
/// ```
/// use rustlineage::server::Limits;
/// let limits = Limits { runs_per_job: 20, ..Limits::default() };
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Largest request body, before and after gzip (4 MiB).
    pub max_body: usize,
    /// Most events in one batch (1,000).
    pub max_batch: usize,
    /// Most facets in one event, all levels summed (1,000).
    pub max_facets: usize,
    /// Most sources and fields over all lineage facets of one event (10,000).
    pub max_column_edges: usize,
    /// Runs kept per job; the oldest is forgotten (100).
    pub runs_per_job: usize,
    /// Events kept per run; the oldest is forgotten (1,000).
    pub events_per_run: usize,
    /// Events kept for `/api/v1/events` and for resuming the live stream (10,000).
    pub recent_events: usize,
    /// Most nodes in one lineage graph; past it the graph is cut and says so (1,000).
    pub graph_nodes: usize,
    /// Events buffered for live subscribers; one that falls further behind is told how many it
    /// missed (1,024).
    pub stream_buffer: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_body: 4 * 1024 * 1024,
            max_batch: 1_000,
            max_facets: 1_000,
            max_column_edges: 10_000,
            runs_per_job: 100,
            events_per_run: 1_000,
            recent_events: 10_000,
            graph_nodes: 1_000,
            stream_buffer: 1_024,
        }
    }
}

/// What the server could not do.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The body is not JSON, or not an OpenLineage event.
    #[error("not an OpenLineage event: {0}")]
    Json(#[from] serde_json::Error),
    /// The event breaks the spec; every problem is listed.
    #[error(transparent)]
    Invalid(#[from] Problems),
    /// The request or event is over a [`Limits`] cap.
    #[error("{0}")]
    TooLarge(String),
    /// The request cannot be processed as sent.
    #[error("{0}")]
    BadRequest(String),
    /// The body is not JSON, or its encoding is not plain or gzip.
    #[error("{0}")]
    Unsupported(String),
    /// The request asks for something that is not there.
    #[error("{0}")]
    NotFound(String),
    /// The store failed; nothing was indexed.
    #[error("the store failed: {0}")]
    Store(#[from] std::io::Error),
}

/// The outcome of ingesting one event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ingested {
    /// Kept at this sequence number.
    Stored(u64),
    /// Already ingested (a retry); not kept again.
    Duplicate,
}

/// The lineage server: a store, the index rebuilt from it, and the ways to reach both.
///
/// Cheap to clone; every clone is the same server.
#[derive(Clone)]
pub struct Lineage {
    inner: Arc<Inner>,
}

struct Inner {
    store: Box<dyn Store>,
    index: RwLock<Index>,
    /// Serialises ingest and holds the last sequence number.
    ingest: Mutex<u64>,
    events: broadcast::Sender<Arc<StoredEvent>>,
    limits: Limits,
}

impl fmt::Debug for Lineage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let index = self.index();
        f.debug_struct("Lineage")
            .field("jobs", &index.jobs.len())
            .field("datasets", &index.datasets.len())
            .field("runs", &index.runs.len())
            .finish_non_exhaustive()
    }
}

impl Lineage {
    /// A server over a [`MemoryStore`]: nothing survives a restart.
    ///
    /// ```
    /// let lineage = rustlineage::server::Lineage::in_memory();
    /// ```
    pub fn in_memory() -> Self {
        let limits = Limits::default();
        Self::build(Box::new(MemoryStore::new()), limits, Index::new(limits), 0)
    }

    /// Open on `store` with the default [`Limits`] and replay it.
    ///
    /// ```no_run
    /// # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
    /// use rustlineage::server::{JsonlStore, Lineage, Limits, MemoryStore};
    ///
    /// let lineage = Lineage::open(JsonlStore::open("lineage.jsonl")?).await?;
    /// let small = Lineage::open_with(MemoryStore::with_capacity(1_000), Limits {
    ///     runs_per_job: 10,
    ///     ..Limits::default()
    /// }).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// The store cannot be replayed.
    pub async fn open(store: impl Store) -> Result<Self, Error> {
        Self::open_with(store, Limits::default()).await
    }

    /// Open on `store` with `limits` and replay it. Repeated events are skipped, and ones that no
    /// longer parse too, with a warning.
    ///
    /// # Errors
    ///
    /// The store cannot be replayed.
    pub async fn open_with(store: impl Store, limits: Limits) -> Result<Self, Error> {
        let mut index = Index::new(limits);
        let mut last = 0;
        store
            .replay(&mut |stored| {
                last = last.max(stored.seq);
                match serde_json::from_str::<Event>(&stored.json) {
                    Ok(event) if index.is_duplicate(&event, &stored.json) => {}
                    Ok(event) => index.apply(Arc::new(stored), &event, &Flow::of(&event)),
                    Err(error) => {
                        tracing::warn!(seq = stored.seq, %error, "skipping a stored event");
                    }
                }
            })
            .await?;
        Ok(Self::build(Box::new(store), limits, index, last))
    }

    fn build(store: Box<dyn Store>, limits: Limits, index: Index, last: u64) -> Self {
        let (events, _) = broadcast::channel(limits.stream_buffer.max(1));
        Self {
            inner: Arc::new(Inner {
                store,
                index: RwLock::new(index),
                ingest: Mutex::new(last),
                events,
                limits,
            }),
        }
    }

    /// The caps in force.
    pub fn limits(&self) -> Limits {
        self.inner.limits
    }

    /// Validate, store, index and broadcast an event. Once storing has begun it finishes, even when
    /// this future is dropped. Runs on tokio.
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), rustlineage::server::Error> {
    /// use rustlineage::server::{Ingested, Lineage};
    /// use rustlineage::{Job, RunEvent};
    ///
    /// let lineage = Lineage::in_memory();
    /// let event = RunEvent::start(uuid::Uuid::now_v7(), Job::new("ns", "job")).with_producer("https://example.com");
    /// assert_eq!(lineage.ingest(event.clone().into()).await?, Ingested::Stored(1));
    /// assert_eq!(lineage.ingest(event.into()).await?, Ingested::Duplicate);
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] with every problem, [`Error::TooLarge`] past a cap, [`Error::Store`]
    /// when the store fails (then nothing is indexed).
    pub async fn ingest(&self, event: Event) -> Result<Ingested, Error> {
        let json = serde_json::to_string(&event)?;
        self.ingest_parsed(event, json).await
    }

    /// Ingest one event from JSON bytes, kept as sent (line breaks become spaces).
    ///
    /// # Errors
    ///
    /// As [`ingest`](Self::ingest), and [`Error::Json`] when the bytes are not an event.
    pub async fn ingest_json(&self, json: &[u8]) -> Result<Ingested, Error> {
        let event: Event = serde_json::from_slice(json)?;
        self.ingest_parsed(event, one_line(&String::from_utf8_lossy(json)))
            .await
    }

    async fn ingest_parsed(&self, event: Event, json: String) -> Result<Ingested, Error> {
        let admitted = self.admit(event, json)?;
        let ingested = self.commit(vec![admitted]).await?;
        Ok(ingested[0])
    }

    /// Check an event against the spec and the caps.
    fn admit(&self, event: Event, json: String) -> Result<Admitted, Error> {
        event.validate()?;
        let limits = self.inner.limits;
        let facets = count_facets(&event);
        if facets > limits.max_facets {
            return Err(Error::TooLarge(format!(
                "the event has {facets} facets, the limit is {}",
                limits.max_facets
            )));
        }
        let flow = Flow::of(&event);
        if flow.sources > limits.max_column_edges {
            return Err(Error::TooLarge(format!(
                "the event has {} lineage sources and fields, the limit is {}",
                flow.sources, limits.max_column_edges
            )));
        }
        Ok(Admitted { event, json, flow })
    }

    /// Store and index in a task of its own: a caller that goes away in between must not leave an
    /// event stored but not shown.
    async fn commit(&self, events: Vec<Admitted>) -> Result<Vec<Ingested>, Error> {
        let lineage = self.clone();
        tokio::spawn(async move { lineage.store_and_index(events).await })
            .await
            .map_err(std::io::Error::other)?
    }

    async fn store_and_index(&self, events: Vec<Admitted>) -> Result<Vec<Ingested>, Error> {
        let mut last = self.inner.ingest.lock().await;
        let mut seq = *last;
        let mut outcome = Vec::with_capacity(events.len());
        let mut fresh = Vec::with_capacity(events.len());
        {
            let index = self.index();
            let mut batch = HashSet::new();
            for admitted in &events {
                // Job and dataset events repeat legitimately; a run event never does.
                let repeated = matches!(admitted.event, Event::Run(_))
                    && !batch.insert(admitted.json.as_str());
                if repeated || index.is_duplicate(&admitted.event, &admitted.json) {
                    outcome.push(Ingested::Duplicate);
                } else {
                    seq += 1;
                    outcome.push(Ingested::Stored(seq));
                    fresh.push((StoredEvent::new(seq, admitted.json.as_str()), admitted));
                }
            }
        }
        if fresh.is_empty() {
            return Ok(outcome);
        }
        let (stored, fresh): (Vec<_>, Vec<_>) = fresh.into_iter().unzip();
        self.inner.store.append(&stored).await?;
        *last = seq;
        let stored: Vec<_> = stored.into_iter().map(Arc::new).collect();
        {
            let mut index = self.inner.index.write().unwrap_or_else(|e| e.into_inner());
            for (stored, admitted) in stored.iter().zip(fresh) {
                index.apply(Arc::clone(stored), &admitted.event, &admitted.flow);
            }
        }
        for event in stored {
            // No subscriber is not an error.
            let _ = self.inner.events.send(event);
        }
        Ok(outcome)
    }

    /// Live events from now on.
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), rustlineage::server::Error> {
    /// use rustlineage::server::Lineage;
    /// use rustlineage::{Job, RunEvent};
    ///
    /// let lineage = Lineage::in_memory();
    /// let mut live = lineage.subscribe();
    /// let start = RunEvent::start(uuid::Uuid::now_v7(), Job::new("ns", "job"));
    /// lineage.ingest(start.with_producer("https://example.com").into()).await?;
    /// assert_eq!(live.recv().await.unwrap().seq, 1);
    /// # Ok(()) }
    /// ```
    ///
    /// A receiver that falls more than
    /// [`Limits::stream_buffer`] behind gets `RecvError::Lagged` with the number it missed;
    /// ingest never waits for it.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<StoredEvent>> {
        self.inner.events.subscribe()
    }

    /// Recent events with a sequence number above `after`, oldest first, at most `limit`
    /// (capped at [`MAX_PAGE_SIZE`]). Each is the JSON the producer sent.
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), rustlineage::server::Error> {
    /// let lineage = rustlineage::server::Lineage::in_memory();
    /// lineage.ingest_json(br#"{"eventType":"START","eventTime":"2026-12-03T10:00:00Z",
    ///     "run":{"runId":"0192f0c4-7b8a-7c3e-9a1b-2c3d4e5f6a7b"},"job":{"namespace":"ns","name":"job"},
    ///     "producer":"https://example.com",
    ///     "schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"}"#).await?;
    /// let events = lineage.events(0, 100);
    /// assert!(events[0].json.starts_with(r#"{"eventType":"START""#));
    /// # Ok(()) }
    /// ```
    pub fn events(&self, after: u64, limit: usize) -> Vec<Arc<StoredEvent>> {
        self.recent(after, limit.clamp(1, MAX_PAGE_SIZE))
    }

    fn recent(&self, after: u64, limit: usize) -> Vec<Arc<StoredEvent>> {
        let index = self.index();
        let start = index.recent.partition_point(|e| e.seq <= after);
        index.recent.range(start..).take(limit).cloned().collect()
    }

    /// Every namespace with its job and dataset counts, by name.
    ///
    /// The other queries work the same way: plain values, ready to serialise.
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), rustlineage::server::Error> {
    /// use rustlineage::server::{Lineage, Page};
    /// use rustlineage::{Dataset, EventType, Job, RunEvent};
    ///
    /// let lineage = Lineage::in_memory();
    /// let run = uuid::Uuid::now_v7();
    /// let done = RunEvent::complete(run, Job::new("etl", "load"))
    ///     .input(Dataset::postgres("db:5432", "shop.public.sales"))
    ///     .output(Dataset::s3("lake", "raw/sales"))
    ///     .with_producer("https://example.com");
    /// lineage.ingest(done.into()).await?;
    ///
    /// assert_eq!(lineage.namespaces().len(), 3); // etl, postgres://db:5432, s3://lake
    /// let jobs = lineage.jobs("etl", Page::default());
    /// assert_eq!((jobs.total, jobs.items[0].name.as_str()), (1, "load"));
    /// let load = lineage.job("etl", "load").unwrap();
    /// assert_eq!(load.summary.outputs[0].name, "raw/sales");
    /// let sales = lineage.dataset("s3://lake", "raw/sales").unwrap();
    /// assert_eq!(sales.summary.producers[0].name, "load");
    /// assert_eq!(lineage.run(run).unwrap().summary.state, EventType::Complete);
    /// # Ok(()) }
    /// ```
    pub fn namespaces(&self) -> Vec<NamespaceSummary> {
        self.index().namespaces()
    }

    /// The jobs of a namespace, most recently updated first (see [`namespaces`](Self::namespaces)).
    pub fn jobs(&self, namespace: &str, page: Page) -> Paged<JobSummary> {
        self.index().jobs(namespace, page)
    }

    /// One job: latest facets, inputs, outputs, recent runs.
    pub fn job(&self, namespace: &str, name: &str) -> Option<JobDetail> {
        self.index().job(namespace, name)
    }

    /// The datasets of a namespace, most recently updated first.
    pub fn datasets(&self, namespace: &str, page: Page) -> Paged<DatasetSummary> {
        self.index().datasets(namespace, page)
    }

    /// One dataset: latest facets, the jobs that write and read it, column lineage.
    pub fn dataset(&self, namespace: &str, name: &str) -> Option<DatasetDetail> {
        self.index().dataset(namespace, name)
    }

    /// Jobs and datasets whose name (or namespace) contains `query`, ignoring case: exact names
    /// first, then names that start with it or whose last `/`- or `.`-separated segment is it
    /// (`raw/orders`, `shop.public.orders`), then names that contain it, then namespaces; within each, the most recently updated first. At
    /// most `limit` (capped at [`MAX_SEARCH_HITS`]).
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), rustlineage::server::Error> {
    /// use rustlineage::server::Lineage;
    /// use rustlineage::{Dataset, Job, RunEvent};
    ///
    /// let lineage = Lineage::in_memory();
    /// let event = RunEvent::complete(uuid::Uuid::now_v7(), Job::new("etl", "sales_daily"))
    ///     .output(Dataset::s3("lake", "marts/sales"))
    ///     .with_producer("https://example.com");
    /// lineage.ingest(event.into()).await?;
    /// let names: Vec<_> = lineage.search("Sale", 20).into_iter().map(|h| h.name).collect();
    /// assert_eq!(names, ["sales_daily", "marts/sales"]);
    /// # Ok(()) }
    /// ```
    pub fn search(&self, query: &str, limit: usize) -> Vec<SearchHit> {
        self.index().search(query, limit)
    }

    /// One run: state by event time, facets, datasets, its events as sent.
    pub fn run(&self, id: Uuid) -> Option<RunDetail> {
        self.index().run(id)
    }

    /// The lineage graph around a job or dataset, or `None` when the start is unknown.
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use rustlineage::server::{Direction, GraphQuery, Lineage};
    /// use rustlineage::{Dataset, Job, RunEvent};
    ///
    /// let lineage = Lineage::in_memory();
    /// let event = RunEvent::complete(uuid::Uuid::now_v7(), Job::new("etl", "load"))
    ///     .input(Dataset::new("db", "raw"))
    ///     .output(Dataset::new("db", "clean"))
    ///     .with_producer("https://example.com");
    /// lineage.ingest(event.into()).await.unwrap();
    ///
    /// let graph = lineage.graph(&GraphQuery::dataset("db", "clean").direction(Direction::Upstream)).unwrap();
    /// let ids: Vec<_> = graph.nodes.iter().map(|n| n.id.as_str()).collect();
    /// assert_eq!(ids, ["dataset:db:clean", "job:etl:load", "dataset:db:raw"]);
    /// # }
    /// ```
    pub fn graph(&self, query: &GraphQuery) -> Option<Graph> {
        self.index().graph(query, self.inner.limits.graph_nodes)
    }

    /// The newest sequence number still in the recent events.
    fn newest(&self) -> u64 {
        self.index().recent.back().map_or(0, |event| event.seq)
    }

    fn index(&self) -> RwLockReadGuard<'_, Index> {
        self.inner.index.read().unwrap_or_else(|e| e.into_inner())
    }
}

/// An event that passed every check, ready to store.
struct Admitted {
    event: Event,
    json: String,
    flow: Flow,
}

/// Valid JSON has raw line breaks only between tokens, where a space means the same.
fn one_line(json: &str) -> String {
    json.trim().replace(['\n', '\r'], " ")
}

fn count_facets(event: &Event) -> usize {
    let of = |datasets: &[Dataset]| -> usize {
        let each = datasets.iter();
        each.map(|d| d.facets.len() + d.input_facets.len() + d.output_facets.len())
            .sum()
    };
    match event {
        Event::Run(e) => e.run.facets.len() + e.job.facets.len() + of(&e.inputs) + of(&e.outputs),
        Event::Job(e) => e.job.facets.len() + of(&e.inputs) + of(&e.outputs),
        Event::Dataset(e) => of(std::slice::from_ref(&e.dataset)),
    }
}
