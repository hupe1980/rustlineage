//! Job facets.

use super::{Owner, Tag};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

/// `sql`: the query the job runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sql {
    /// The SQL text.
    pub query: String,
    /// SQL dialect, e.g. `"postgres"` or `"datafusion"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dialect: Option<String>,
}
facet!(
    Sql,
    "sql",
    "1-1-0",
    "SQLJobFacet",
    "SQLJobFacet",
    [JobFacet]
);

impl Sql {
    /// A query without a dialect.
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            dialect: None,
        }
    }
}

/// `sourceCode`: the job's source code itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceCode {
    /// Language, e.g. `"rust"`.
    pub language: String,
    /// The code.
    pub source_code: String,
}
facet!(
    SourceCode,
    "sourceCode",
    "1-0-1",
    "SourceCodeJobFacet",
    "SourceCodeJobFacet",
    [JobFacet]
);

/// `sourceCodeLocation`: where the job's code lives.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceCodeLocation {
    /// Version control system, e.g. `"git"`.
    #[serde(rename = "type")]
    pub kind: String,
    /// URL to the code (absolute URI).
    pub url: String,
    /// Repository URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_url: Option<String>,
    /// Path within the repository.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Commit or version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Tag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    /// Branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Pull request number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_request_number: Option<String>,
}
facet!(
    SourceCodeLocation,
    "sourceCodeLocation",
    "1-1-0",
    "SourceCodeLocationJobFacet",
    "SourceCodeLocationJobFacet",
    [JobFacet]
);

impl SourceCodeLocation {
    /// A git location.
    pub fn git(url: impl Into<String>) -> Self {
        Self {
            kind: "git".into(),
            url: url.into(),
            ..Self::default()
        }
    }
}

/// `documentation` on a job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobDocumentation {
    /// The documentation.
    pub description: String,
    /// MIME type of `description`, e.g. `"text/markdown"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}
facet!(
    JobDocumentation,
    "documentation",
    "1-1-0",
    "DocumentationJobFacet",
    "DocumentationJobFacet",
    [JobFacet]
);

impl JobDocumentation {
    /// Plain-text documentation.
    pub fn new(description: impl Into<String>) -> Self {
        Self {
            description: description.into(),
            content_type: None,
        }
    }
}

/// `ownership` of a job.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobOwnership {
    /// The owners.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owners: Vec<Owner>,
}
facet!(
    JobOwnership,
    "ownership",
    "1-0-1",
    "OwnershipJobFacet",
    "OwnershipJobFacet",
    [JobFacet]
);

/// `jobType`: how the job runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobType {
    /// `"BATCH"` or `"STREAMING"`.
    pub processing_type: String,
    /// The integration, e.g. `"SPARK"`, `"DBT"`, or your program's name.
    pub integration: String,
    /// Kind of job, e.g. `"QUERY"`, `"DAG"`, `"TASK"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_type: Option<String>,
    /// How and what the job emits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emission_pattern: Option<EmissionPattern>,
}
facet!(
    JobType,
    "jobType",
    "2-0-4",
    "JobTypeJobFacet",
    "JobTypeJobFacet",
    [JobFacet]
);

impl JobType {
    /// A batch job of `integration`.
    pub fn batch(integration: impl Into<String>) -> Self {
        Self {
            processing_type: "BATCH".into(),
            integration: integration.into(),
            job_type: None,
            emission_pattern: None,
        }
    }

    /// A streaming job of `integration`.
    pub fn streaming(integration: impl Into<String>) -> Self {
        Self {
            processing_type: "STREAMING".into(),
            ..Self::batch(integration)
        }
    }
}

/// When and how completely a job emits events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmissionPattern {
    /// `"EVENT_BASED"` or `"PERIODIC"`.
    pub event_trigger: String,
    /// `"ACCUMULATIVE"` or `"COMPLETE_SNAPSHOT"`.
    pub event_content_mode: String,
    /// Window in seconds for periodic emission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_duration: Option<u64>,
}

/// `tags` on a job.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobTags {
    /// The tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<Tag>,
}
facet!(
    JobTags,
    "tags",
    "1-0-0",
    "TagsJobFacet",
    "TagsJobFacet",
    [JobFacet]
);

/// `parent` on a job: the job this one belongs to by design, such as the DAG of a task. A run's
/// [`Parent`](super::Parent) takes precedence.
///
/// ```
/// use rustlineage::{Job, facets::JobParent};
/// let task = Job::new("airflow", "daily.load").with(JobParent::new("airflow", "daily"));
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobParent {
    /// The parent job.
    pub job: super::ParentJob,
    /// The root of the hierarchy, when the parent has a parent itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<JobRoot>,
}
facet!(
    JobParent,
    "parent",
    "1-0-0",
    "ParentJobFacet",
    "ParentJobFacet",
    [JobFacet]
);

impl JobParent {
    /// The job `namespace`/`name`.
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            job: super::ParentJob {
                namespace: namespace.into(),
                name: name.into(),
                facets: None,
            },
            root: None,
        }
    }
}

/// The root of a design-time job hierarchy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobRoot {
    /// The root job.
    pub job: super::ParentJob,
}

/// `lineage` on a job: explicit lineage declared by the job, or observed in a run.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct JobLineage {
    /// Targets and the sources that feed them.
    pub entries: Vec<LineageEntry>,
}
facet!(
    JobLineage,
    "lineage",
    "1-0-0",
    "LineageFacet",
    "LineageJobFacet",
    [JobFacet]
);

/// A lineage target: a dataset (with field-level inputs) or a job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "UPPERCASE")]
pub enum LineageEntry {
    /// A dataset target.
    Dataset {
        /// Dataset namespace.
        namespace: String,
        /// Dataset name.
        name: String,
        /// Dataset-level sources.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        inputs: Vec<LineageInput>,
        /// Field name → its sources.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        fields: BTreeMap<String, LineageFieldEntry>,
    },
    /// A job target.
    Job {
        /// Job namespace.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        namespace: Option<String>,
        /// Job name.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// A specific run.
        #[serde(default, rename = "runId", skip_serializing_if = "Option::is_none")]
        run_id: Option<Uuid>,
        /// Sources.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        inputs: Vec<LineageInput>,
    },
}

/// A lineage source: a dataset (optionally one field) or a job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "UPPERCASE")]
pub enum LineageInput {
    /// A dataset source.
    Dataset {
        /// Dataset namespace.
        namespace: String,
        /// Dataset name.
        name: String,
        /// The source field, when field-level.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        field: Option<String>,
        /// How the source is transformed.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        transformations: Vec<LineageTransformation>,
    },
    /// A job source.
    Job {
        /// Job namespace.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        namespace: Option<String>,
        /// Job name.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// A specific run.
        #[serde(default, rename = "runId", skip_serializing_if = "Option::is_none")]
        run_id: Option<Uuid>,
        /// How the source is transformed.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        transformations: Vec<LineageTransformation>,
    },
}

/// The sources of one field.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LineageFieldEntry {
    /// The sources.
    pub inputs: Vec<LineageInput>,
}

/// A transformation applied between a source and a target.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineageTransformation {
    /// `"DIRECT"` or `"INDIRECT"`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Subtype, e.g. `"AGGREGATION"`, `"FILTER"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subtype: Option<String>,
    /// Description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Whether the transformation masks data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub masking: Option<bool>,
}
