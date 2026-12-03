use crate::model::Extra;
use crate::model::facets::{FacetError, Facets, RunFacet};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// One execution of a job, identified by a UUID (v7 recommended).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Run {
    /// The run id; the same for every event of the run.
    #[serde(rename = "runId")]
    pub run_id: Uuid,
    /// Run facets.
    #[serde(default, skip_serializing_if = "Facets::is_empty")]
    pub facets: Facets,
    /// Members this crate does not know, kept verbatim.
    #[serde(flatten)]
    pub extra: Extra,
}

impl Run {
    /// Run `run_id` without facets.
    pub fn new(run_id: Uuid) -> Self {
        Self {
            run_id,
            facets: Facets::new(),
            extra: Extra::new(),
        }
    }

    /// The typed facet `F`, if present.
    pub fn facet<F: RunFacet>(&self) -> Result<Option<F>, FacetError> {
        self.facets.get()
    }

    /// Set facet `F`.
    pub fn set_facet<F: RunFacet>(&mut self, facet: F) {
        self.facets.set(facet);
    }

    /// With facet `F`.
    pub fn with<F: RunFacet>(mut self, facet: F) -> Self {
        self.facets.set(facet);
        self
    }
}
