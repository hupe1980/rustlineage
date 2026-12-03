//! The client: configuration, emitting, the run guard and the delivery queue.

mod delivery;
mod run;

pub use delivery::{FlushReport, RetryPolicy, Stats};
pub use run::{ActiveRun, RunBuilder};

use crate::config::{self, Extras};
use crate::facets::{EnvironmentVariables, JobTags, RunTags, Tag};
use crate::transport::{ConsoleTransport, Disabled, HttpTransport};
use crate::{Error, Event, Result, Transport};
use delivery::{Counters, Delivery, Queue};
use secrecy::SecretString;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// The producer URI this crate puts on events unless told otherwise.
pub const DEFAULT_PRODUCER: &str = concat!(
    "https://github.com/hupe1980/rustlineage/tree/v",
    env!("CARGO_PKG_VERSION")
);

/// Capacity of the `spawn_emit` queue unless configured (the Python client's default).
pub const DEFAULT_QUEUE_CAPACITY: usize = 10_000;

/// Emits OpenLineage events. Cheap to clone; clones share the transport, queue and statistics.
///
/// ```no_run
/// # async fn job() -> rustlineage::Result<()> {
/// use rustlineage::{Client, Dataset};
///
/// let client = Client::from_env()?; // openlineage.yml / OPENLINEAGE_*; console if unset
/// let run = client
///     .run("analytics", "daily_sales")
///     .input(Dataset::postgres("db:5432", "shop.public.orders"))
///     .output(Dataset::s3("lake", "sales/daily"))
///     .start()
///     .await?;
/// // … the job's work …
/// run.complete().await?;
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    delivery: Arc<Delivery>,
    producer: String,
    extras: Extras,
    disabled: bool,
    capacity: usize,
    queue: Mutex<Slot>,
}

enum Slot {
    Idle,
    Running(Arc<Queue>),
    Closed,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("transport", &self.inner.delivery.transport)
            .field("producer", &self.inner.producer)
            .field("retry", &self.inner.delivery.policy)
            .field("disabled", &self.inner.disabled)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// A client configured like every other OpenLineage client: `OPENLINEAGE_DISABLED`,
    /// `openlineage.yml` (from `OPENLINEAGE_CONFIG`, the working directory or
    /// `~/.openlineage/`), `OPENLINEAGE__…` variables, `OPENLINEAGE_URL` /
    /// `OPENLINEAGE_API_KEY`; the console when none is set. Logs once which source it used.
    ///
    /// # Errors
    ///
    /// [`Error::Config`], naming the file or variable and the key that is wrong.
    pub fn from_env() -> Result<Self> {
        let loaded = config::from_env()?;
        let mut builder = Self::builder()
            .transport_arc(loaded.transport)
            .extras(loaded.extras);
        builder.disabled = loaded.disabled;
        if let Some(capacity) = loaded.queue_capacity {
            builder = builder.queue_capacity(capacity);
        }
        if let Some(retry) = loaded.retry {
            builder = builder.retry(retry);
        }
        builder.build()
    }

    /// A client built in code.
    ///
    /// ```
    /// # fn main() -> rustlineage::Result<()> {
    /// let client = rustlineage::Client::builder()
    ///     .url("https://lineage.example.com")
    ///     .api_key("secret")
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    /// A client that accepts everything and sends nothing.
    pub fn disabled() -> Self {
        let mut builder = Self::builder().transport(Disabled);
        builder.disabled = true;
        builder.build().expect("a disabled client always builds")
    }

    /// Start describing a run of job `namespace`/`name`.
    pub fn run(&self, namespace: impl Into<String>, name: impl Into<String>) -> RunBuilder {
        RunBuilder::new(self.clone(), namespace.into(), name.into())
    }

    /// Validate and send `event`, returning when the transport accepted it or retries are
    /// exhausted. Bounded by the retry policy's `max_elapsed`.
    ///
    /// Configured tags, environment-variable facets and the producer are added first. A disabled
    /// client, or a run of a job the configured filters match, returns `Ok(())` and sends nothing.
    /// `emit` takes a [`RunEvent`](crate::RunEvent), [`JobEvent`](crate::JobEvent) or
    /// [`DatasetEvent`](crate::DatasetEvent).
    ///
    /// # Errors
    ///
    /// [`Error::Validation`] (nothing sent), [`Error::Closed`] after [`shutdown`](Self::shutdown),
    /// [`Error::Timeout`] when an attempt is still running at `max_elapsed`, or the transport's
    /// last error. Failures are also logged and counted in [`stats`](Self::stats).
    pub async fn emit(&self, event: impl Into<Event>) -> Result<()> {
        match self.prepare(event.into())? {
            Some(event) => self.inner.delivery.send(&event).await,
            None => Ok(()),
        }
    }

    /// Validate `event` and queue it for delivery in the background; never waits. Tags, filters
    /// and a disabled client apply as for [`emit`](Self::emit). Call [`shutdown`](Self::shutdown)
    /// before the program exits, or queued events are lost.
    ///
    /// # Errors
    ///
    /// [`Error::Validation`] (nothing queued), [`Error::QueueFull`] (dropped and counted in
    /// [`Stats::dropped`]), [`Error::Closed`] after `shutdown`, [`Error::NoRuntime`] outside a
    /// Tokio runtime.
    pub fn spawn_emit(&self, event: impl Into<Event>) -> Result<()> {
        let Some(event) = self.prepare(event.into())? else {
            return Ok(());
        };
        let mut slot = self.slot();
        if matches!(*slot, Slot::Idle) {
            *slot = Slot::Running(Arc::new(Queue::start(
                Arc::clone(&self.inner.delivery),
                self.inner.capacity,
            )?));
        }
        let Slot::Running(queue) = &*slot else {
            return Err(Error::Closed);
        };
        let result = queue.push(event);
        if matches!(result, Err(Error::QueueFull)) {
            let dropped = self.inner.delivery.counters.dropped();
            // 1st, 2nd, 4th, 8th … drop: visible without flooding the log under sustained overload.
            if dropped.is_power_of_two() {
                tracing::warn!(
                    dropped,
                    capacity = self.inner.capacity,
                    "lineage queue full; events dropped"
                );
            }
        }
        result
    }

    /// Wait until every event queued so far is sent or failed, at most `timeout`.
    pub async fn flush(&self, timeout: Duration) -> FlushReport {
        let queue = match &*self.slot() {
            Slot::Running(queue) => Some(Arc::clone(queue)),
            _ => None,
        };
        let pending = match queue {
            Some(queue) => queue.flush(timeout).await,
            None => 0,
        };
        FlushReport {
            stats: self.stats(),
            pending,
        }
    }

    /// Stop accepting events, deliver what is queued within `timeout`, and stop the worker.
    pub async fn shutdown(&self, timeout: Duration) -> FlushReport {
        let previous = std::mem::replace(&mut *self.slot(), Slot::Closed);
        let pending = match previous {
            Slot::Running(queue) => queue.shutdown(timeout).await,
            _ => 0,
        };
        FlushReport {
            stats: self.stats(),
            pending,
        }
    }

    /// Cumulative delivery counters.
    pub fn stats(&self) -> Stats {
        self.inner.delivery.counters.snapshot()
    }

    /// The producer URI put on events that have none.
    pub fn producer(&self) -> &str {
        &self.inner.producer
    }

    fn slot(&self) -> MutexGuard<'_, Slot> {
        self.inner.queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Filters, configured tags and environment variables, producer, validation.
    fn prepare(&self, mut event: Event) -> Result<Option<Event>> {
        if self.inner.disabled {
            return Ok(None);
        }
        if matches!(*self.slot(), Slot::Closed) {
            return Err(Error::Closed);
        }
        let extras = &self.inner.extras;
        if let Event::Run(run) = &mut event {
            if extras.filters.iter().any(|f| f.matches(&run.job.name)) {
                return Ok(None);
            }
            if !extras.env_names.is_empty() && !run.run.facets.contains_key("environmentVariables")
            {
                run.run
                    .set_facet(EnvironmentVariables::from_names(&extras.env_names));
            }
            let mut run_tags = extras.run_tags.clone();
            run_tags.push(Tag {
                key: "openlineage_client_version".into(),
                value: env!("CARGO_PKG_VERSION").into(),
                source: Some("OPENLINEAGE_CLIENT".into()),
            });
            let mut facet: RunTags = run.run.facet().ok().flatten().unwrap_or_default();
            merge_tags(&mut facet.tags, run_tags);
            run.run.set_facet(facet);
            add_job_tags(&mut run.job, &extras.job_tags);
        }
        if let Event::Job(job) = &mut event {
            add_job_tags(&mut job.job, &extras.job_tags);
        }
        let producer = match event.producer() {
            "" => self.inner.producer.clone(),
            existing => existing.to_owned(),
        };
        event.set_producer(producer);
        event.validate()?;
        Ok(Some(event))
    }
}

fn add_job_tags(job: &mut crate::Job, tags: &[Tag]) {
    if tags.is_empty() {
        return;
    }
    let mut facet: JobTags = job.facet().ok().flatten().unwrap_or_default();
    merge_tags(&mut facet.tags, tags.to_vec());
    job.set_facet(facet);
}

/// Configured tags override existing ones with the same key (case-insensitive).
fn merge_tags(existing: &mut Vec<Tag>, configured: Vec<Tag>) {
    for tag in configured {
        existing.retain(|t| !t.key.eq_ignore_ascii_case(&tag.key));
        existing.push(tag);
    }
}

/// Builds a [`Client`] in code. Without a URL or transport the client writes to the console.
///
/// ```
/// # fn main() -> rustlineage::Result<()> {
/// use rustlineage::{Client, RetryPolicy};
///
/// let client = Client::builder()
///     .url("https://lineage.example.com")
///     .api_key("secret")
///     .producer("https://github.com/acme/etl")
///     .retry(RetryPolicy::default().attempts(3))
///     .queue_capacity(1_000)
///     .build()?;
/// # Ok(()) }
/// ```
#[derive(Default)]
pub struct ClientBuilder {
    url: Option<String>,
    api_key: Option<SecretString>,
    transport: Option<Arc<dyn Transport>>,
    producer: Option<String>,
    retry: Option<RetryPolicy>,
    capacity: Option<usize>,
    extras: Extras,
    disabled: bool,
}

impl std::fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("url", &self.url.as_deref().map(crate::config::redact_url))
            .field("api_key", &self.api_key.as_ref().map(|_| "***"))
            .field("transport", &self.transport)
            .field("producer", &self.producer)
            .finish_non_exhaustive()
    }
}

impl ClientBuilder {
    /// Post events over HTTP to `url` (`/api/v1/lineage` is appended).
    pub fn url(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self
    }

    /// Bearer token for [`url`](Self::url).
    pub fn api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(SecretString::from(api_key.into()));
        self
    }

    /// Send through `transport` instead of HTTP.
    pub fn transport(self, transport: impl Transport + 'static) -> Self {
        self.transport_arc(Arc::new(transport))
    }

    /// Send through a shared transport.
    pub fn transport_arc(mut self, transport: Arc<dyn Transport>) -> Self {
        self.transport = Some(transport);
        self
    }

    /// Producer URI for events that have none (default: [`DEFAULT_PRODUCER`]).
    pub fn producer(mut self, producer: impl Into<String>) -> Self {
        self.producer = Some(producer.into());
        self
    }

    /// How to retry failed sends (default: [`RetryPolicy::default`]).
    pub fn retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = Some(retry);
        self
    }

    /// Capacity of the `spawn_emit` queue (default: [`DEFAULT_QUEUE_CAPACITY`]).
    pub fn queue_capacity(mut self, capacity: usize) -> Self {
        self.capacity = Some(capacity);
        self
    }

    pub(crate) fn extras(mut self, extras: Extras) -> Self {
        self.extras = extras;
        self
    }

    /// The client.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when the URL is not an absolute http(s) URL with a host, a
    /// certificate or key does not parse, or a custom header is invalid.
    pub fn build(self) -> Result<Client> {
        let transport: Arc<dyn Transport> = match (self.transport, self.url) {
            (Some(transport), _) => transport,
            (None, Some(url)) => {
                let mut http = HttpTransport::builder(url);
                if let Some(key) = self.api_key {
                    http = http.api_key_secret(key);
                }
                Arc::new(http.build()?)
            }
            (None, None) => Arc::new(ConsoleTransport::new()),
        };
        Ok(Client {
            inner: Arc::new(Inner {
                delivery: Arc::new(Delivery {
                    transport,
                    policy: self.retry.unwrap_or_default(),
                    counters: Counters::default(),
                }),
                producer: self.producer.unwrap_or_else(|| DEFAULT_PRODUCER.into()),
                extras: self.extras,
                disabled: self.disabled,
                capacity: self.capacity.unwrap_or(DEFAULT_QUEUE_CAPACITY),
                queue: Mutex::new(Slot::Idle),
            }),
        })
    }
}
