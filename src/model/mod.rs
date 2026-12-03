//! The OpenLineage model: events, runs, jobs, datasets and facets.

mod dataset;
mod event;
pub mod facets;
mod job;
mod run;
mod validate;

pub use dataset::Dataset;
pub use event::{
    DATASET_EVENT_SCHEMA_URL, DatasetEvent, Event, EventType, JOB_EVENT_SCHEMA_URL, JobEvent,
    RUN_EVENT_SCHEMA_URL, RunEvent,
};
pub use facets::{Facet, FacetError, Facets};
pub use job::Job;
pub use run::Run;
pub use validate::{MAX_FACET_DEPTH, Problem, Problems};

/// Members of an object this crate does not know, kept verbatim.
pub type Extra = serde_json::Map<String, serde_json::Value>;
