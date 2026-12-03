//! The run guard: START, then exactly one of COMPLETE, FAIL or ABORT.

use crate::facets::{ErrorMessage, JobFacet, Parent, ParentJob, ParentRun, Root, RunFacet};
use crate::{Client, Dataset, Error, EventType, Job, Result, Run, RunEvent};
use std::fmt::{Debug, Display};
use uuid::Uuid;

/// Describes a run before it starts. From [`Client::run`].
///
/// ```no_run
/// # async fn job(client: rustlineage::Client, parent: &rustlineage::ActiveRun) -> rustlineage::Result<()> {
/// use rustlineage::Dataset;
/// use rustlineage::facets::Sql;
///
/// let run = client
///     .run("analytics", "daily_sales")
///     .input(Dataset::postgres("db:5432", "shop.public.orders"))
///     .job_facet(Sql::new("SELECT …"))
///     .parent(parent)
///     .start()
///     .await?;
/// run.complete().await?;
/// # Ok(()) }
/// ```
#[derive(Debug)]
#[must_use = "a run builder does nothing until `start` or `scope`"]
pub struct RunBuilder {
    client: Client,
    run: Run,
    job: Job,
    inputs: Vec<Dataset>,
    outputs: Vec<Dataset>,
}

impl RunBuilder {
    pub(crate) fn new(client: Client, namespace: String, name: String) -> Self {
        Self {
            client,
            run: Run::new(Uuid::now_v7()),
            job: Job::new(namespace, name),
            inputs: Vec::new(),
            outputs: Vec::new(),
        }
    }

    /// Use `run_id` instead of a fresh UUIDv7.
    pub fn id(mut self, run_id: Uuid) -> Self {
        self.run.run_id = run_id;
        self
    }

    /// A dataset the run reads.
    pub fn input(mut self, dataset: Dataset) -> Self {
        self.inputs.push(dataset);
        self
    }

    /// A dataset the run writes.
    pub fn output(mut self, dataset: Dataset) -> Self {
        self.outputs.push(dataset);
        self
    }

    /// A run facet, sent with every event of the run.
    pub fn facet<F: RunFacet>(mut self, facet: F) -> Self {
        self.run.set_facet(facet);
        self
    }

    /// A job facet, sent with every event of the run.
    pub fn job_facet<F: JobFacet>(mut self, facet: F) -> Self {
        self.job.set_facet(facet);
        self
    }

    /// Make this run a child of `parent` (the `parent` facet, with the root of `parent`'s tree).
    pub fn parent(mut self, parent: &ActiveRun) -> Self {
        let mut facet = Parent::new(parent.id(), &parent.job.namespace, &parent.job.name);
        facet.root = match parent.run.facet::<Parent>() {
            Ok(Some(grandparent)) => Some(grandparent.root.unwrap_or(Root {
                run: grandparent.run,
                job: grandparent.job,
            })),
            _ => Some(Root {
                run: ParentRun {
                    run_id: parent.id(),
                    facets: None,
                },
                job: ParentJob {
                    namespace: parent.job.namespace.clone(),
                    name: parent.job.name.clone(),
                    facets: None,
                },
            }),
        };
        self.run.set_facet(facet);
        self
    }

    /// Emit START and return the guard that ends the run.
    pub async fn start(self) -> Result<ActiveRun> {
        let (run, started) = self.start_inner().await;
        started.map(|()| run)
    }

    /// START, run `body`, then COMPLETE if it returns `Ok` or FAIL if it returns `Err`; returns
    /// `body`'s result unchanged. Lineage failures are logged and counted, never returned.
    ///
    /// ```no_run
    /// # async fn job(client: rustlineage::Client) -> Result<u64, std::io::Error> {
    /// let rows = client
    ///     .run("analytics", "daily_sales")
    ///     .scope(async |run| {
    ///         // run.facet(…) adds facets while the run is in flight
    ///         Ok::<_, std::io::Error>(42)
    ///     })
    ///     .await?;
    /// # Ok(rows) }
    /// ```
    pub async fn scope<T, E>(
        self,
        body: impl AsyncFnOnce(&mut ActiveRun) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: Display + Debug,
    {
        let (mut run, started) = self.start_inner().await;
        unsent(started);
        let result = body(&mut run).await;
        match &result {
            Ok(_) => unsent(run.complete().await),
            Err(error) => {
                let facet = ErrorMessage {
                    message: error.to_string(),
                    programming_language: "RUST".into(),
                    stack_trace: Some(format!("{error:?}")),
                };
                unsent(run.finish(EventType::Fail, Some(facet)).await);
            }
        }
        result
    }

    async fn start_inner(self) -> (ActiveRun, Result<()>) {
        let run = ActiveRun {
            client: self.client,
            run: self.run,
            job: self.job,
            inputs: self.inputs,
            outputs: self.outputs,
            finished: false,
        };
        let started = run.client.emit(run.event(EventType::Start)).await;
        (run, started)
    }
}

/// A started run. End it with [`complete`](Self::complete), [`fail`](Self::fail) or
/// [`abort`](Self::abort); dropping it without doing so logs a warning (and fails
/// `testing::Recorder::assert_all_finished` in tests).
///
/// ```no_run
/// # async fn job(client: rustlineage::Client) -> rustlineage::Result<()> {
/// # async fn load() -> Result<u64, std::io::Error> { Ok(1) }
/// let mut run = client.run("warehouse", "load").start().await?;
/// run.running().await?; // optional progress event
/// match load().await {
///     Ok(_) => run.complete().await?,
///     Err(error) => run.fail(&error).await?, // errorMessage facet with the cause chain
/// }
/// # Ok(()) }
/// ```
#[derive(Debug)]
#[must_use = "end the run with `complete`, `fail` or `abort`"]
pub struct ActiveRun {
    client: Client,
    run: Run,
    job: Job,
    inputs: Vec<Dataset>,
    outputs: Vec<Dataset>,
    finished: bool,
}

impl ActiveRun {
    /// The run id.
    pub fn id(&self) -> Uuid {
        self.run.run_id
    }

    /// The job this run belongs to.
    pub fn job(&self) -> &Job {
        &self.job
    }

    /// Add a run facet to the events still to come.
    pub fn facet<F: RunFacet>(&mut self, facet: F) {
        self.run.set_facet(facet);
    }

    /// Add an input discovered while running.
    pub fn input(&mut self, dataset: Dataset) {
        self.inputs.push(dataset);
    }

    /// Add an output discovered while running.
    pub fn output(&mut self, dataset: Dataset) {
        self.outputs.push(dataset);
    }

    /// Emit RUNNING with the current datasets and facets.
    pub async fn running(&self) -> Result<()> {
        self.client.emit(self.event(EventType::Running)).await
    }

    /// Emit COMPLETE and end the run.
    pub async fn complete(self) -> Result<()> {
        self.finish(EventType::Complete, None).await
    }

    /// Emit FAIL with the error's message and cause chain, and end the run.
    pub async fn fail(self, error: &(dyn std::error::Error + 'static)) -> Result<()> {
        self.finish(EventType::Fail, Some(ErrorMessage::from_error(error)))
            .await
    }

    /// Emit ABORT and end the run.
    pub async fn abort(self) -> Result<()> {
        self.finish(EventType::Abort, None).await
    }

    async fn finish(mut self, event_type: EventType, error: Option<ErrorMessage>) -> Result<()> {
        self.finished = true;
        if let Some(error) = error {
            self.run.set_facet(error);
        }
        self.client.emit(self.event(event_type)).await
    }

    fn event(&self, event_type: EventType) -> RunEvent {
        let mut event = RunEvent::new(event_type, self.run.run_id, self.job.clone());
        event.run = self.run.clone();
        event.inputs = self.inputs.clone();
        event.outputs = self.outputs.clone();
        event
    }
}

impl Drop for ActiveRun {
    fn drop(&mut self) {
        if !self.finished {
            tracing::warn!(
                run_id = %self.run.run_id,
                job = %format_args!("{}/{}", self.job.namespace, self.job.name),
                "run dropped without COMPLETE, FAIL or ABORT"
            );
        }
    }
}

/// `scope` never hands lineage errors to the job. Delivery failures are already logged and counted
/// by the client; this logs the rest — an event that failed validation, a client already shut down —
/// so that no event is dropped without a word.
fn unsent(result: Result<()>) {
    if let Err(error @ (Error::Validation(_) | Error::Closed)) = result {
        tracing::warn!(%error, "lineage event not sent");
    }
}
