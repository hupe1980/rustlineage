use crate::model::Extra;
use crate::model::facets::{FacetError, Facets, JobFacet};
use serde::{Deserialize, Serialize};

/// A recurring piece of work, identified by namespace and name (e.g. an Airflow task, a
/// compaction, a dbt model).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Job {
    /// The namespace, usually the scheduler or system that runs the job.
    pub namespace: String,
    /// The job name, unique within the namespace.
    pub name: String,
    /// Job facets.
    #[serde(default, skip_serializing_if = "Facets::is_empty")]
    pub facets: Facets,
    /// Members this crate does not know, kept verbatim.
    #[serde(flatten)]
    pub extra: Extra,
}

impl Job {
    /// Job `name` in `namespace`.
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            facets: Facets::new(),
            extra: Extra::new(),
        }
    }

    /// The typed facet `F`, if present.
    pub fn facet<F: JobFacet>(&self) -> Result<Option<F>, FacetError> {
        self.facets.get()
    }

    /// Set facet `F`.
    pub fn set_facet<F: JobFacet>(&mut self, facet: F) {
        self.facets.set(facet);
    }

    /// With facet `F`.
    pub fn with<F: JobFacet>(mut self, facet: F) -> Self {
        self.facets.set(facet);
        self
    }
}
