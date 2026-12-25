//! Batches: many events in one request, stored in one write.

use super::{Error, Ingested, Lineage, one_line};
use serde::Serialize;
use serde_json::value::RawValue;

/// What became of a batch, in the OpenLineage API's response format.
///
/// Returned by [`Lineage::ingest_batch`], which shows it in use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BatchReport {
    /// The outcome in a word.
    pub status: BatchStatus,
    /// The counts.
    pub summary: BatchSummary,
    /// The events that were refused.
    pub failed_events: Vec<BatchFailure>,
}

/// The outcome of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchStatus {
    /// Every event was accepted.
    Success,
    /// Some events were accepted.
    PartialSuccess,
    /// No event was accepted.
    Failure,
}

/// How many events of a batch were accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct BatchSummary {
    /// Events in the batch.
    pub received: usize,
    /// Accepted ones, duplicates included.
    pub successful: usize,
    /// Refused ones.
    pub failed: usize,
    /// Refused ones worth sending again: none, a failing store refuses the whole batch.
    pub retriable: usize,
    /// Refused ones that will be refused again.
    pub non_retriable: usize,
}

/// An event of a batch that was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BatchFailure {
    /// Its position in the batch, from 0.
    pub index: usize,
    /// Why.
    pub reason: String,
    /// Whether to send it again.
    pub retriable: bool,
}

impl Lineage {
    /// Ingest a JSON array of events. Good events are kept, all in one write, whatever is wrong with the
    /// others; the report names those by position.
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), rustlineage::server::Error> {
    /// use rustlineage::server::{BatchStatus, Lineage};
    /// use rustlineage::{Event, Job, RunEvent};
    ///
    /// let good: Event = RunEvent::start(uuid::Uuid::now_v7(), Job::new("ns", "job"))
    ///     .with_producer("https://example.com")
    ///     .into();
    /// let batch = serde_json::json!([good, {"not": "an event"}]).to_string();
    /// let report = Lineage::in_memory().ingest_batch(batch.as_bytes()).await?;
    /// assert_eq!(report.status, BatchStatus::PartialSuccess);
    /// assert_eq!((report.summary.successful, report.failed_events[0].index), (1, 1));
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::BadRequest`] when the bytes are not a JSON array, [`Error::TooLarge`] past
    /// [`Limits::max_batch`](super::Limits::max_batch), [`Error::Store`] when the store fails (then
    /// nothing is kept).
    pub async fn ingest_batch(&self, json: &[u8]) -> Result<BatchReport, Error> {
        let items: Vec<&RawValue> = serde_json::from_slice(json)
            .map_err(|e| Error::BadRequest(format!("not a JSON array of events: {e}")))?;
        let limit = self.limits().max_batch;
        if items.len() > limit {
            return Err(Error::TooLarge(format!(
                "the batch has {} events, the limit is {limit}",
                items.len()
            )));
        }
        let mut admitted = Vec::with_capacity(items.len());
        let mut failed_events = Vec::new();
        for (index, item) in items.iter().enumerate() {
            let event = serde_json::from_str(item.get()).map_err(Error::from);
            match event.and_then(|event| self.admit(event, one_line(item.get()))) {
                Ok(event) => admitted.push(event),
                Err(error) => failed_events.push(BatchFailure {
                    index,
                    reason: error.to_string(),
                    retriable: false,
                }),
            }
        }
        let kept: Vec<Ingested> = self.commit(admitted).await?;
        let (successful, failed) = (kept.len(), failed_events.len());
        Ok(BatchReport {
            status: match (successful, failed) {
                (_, 0) => BatchStatus::Success,
                (0, _) => BatchStatus::Failure,
                _ => BatchStatus::PartialSuccess,
            },
            summary: BatchSummary {
                received: items.len(),
                successful,
                failed,
                retriable: 0,
                non_retriable: failed,
            },
            failed_events,
        })
    }
}
