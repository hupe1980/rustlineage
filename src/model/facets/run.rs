//! Run facets.

use super::{Extra, Tag};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;
use uuid::Uuid;

/// `errorMessage`: why a run failed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorMessage {
    /// The error message.
    pub message: String,
    /// Language the program is written in, e.g. `"RUST"`.
    pub programming_language: String,
    /// Stack trace or error chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack_trace: Option<String>,
}
facet!(
    ErrorMessage,
    "errorMessage",
    "1-0-1",
    "ErrorMessageRunFacet",
    "ErrorMessageRunFacet",
    [RunFacet]
);

impl ErrorMessage {
    /// A Rust error: the message is `error`'s display, the trace its `source()` chain.
    pub fn from_error(error: &(dyn std::error::Error + 'static)) -> Self {
        let mut chain = Vec::new();
        let mut source = error.source();
        while let Some(cause) = source {
            chain.push(format!("caused by: {cause}"));
            source = cause.source();
        }
        Self {
            message: error.to_string(),
            programming_language: "RUST".into(),
            stack_trace: (!chain.is_empty()).then(|| chain.join("\n")),
        }
    }

    /// A message from a Rust program, without a trace.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            programming_language: "RUST".into(),
            stack_trace: None,
        }
    }
}

/// `nominalTime`: the time window the run is scheduled for.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NominalTime {
    /// Start of the window.
    pub nominal_start_time: Timestamp,
    /// End of the window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nominal_end_time: Option<Timestamp>,
}
facet!(
    NominalTime,
    "nominalTime",
    "1-0-1",
    "NominalTimeRunFacet",
    "NominalTimeRunFacet",
    [RunFacet]
);

impl NominalTime {
    /// A window from `start` to `end`.
    pub fn new(start: Timestamp, end: Option<Timestamp>) -> Self {
        Self {
            nominal_start_time: start,
            nominal_end_time: end,
        }
    }
}

/// `parent`: the run that started this one (an orchestrator task, a parent job).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Parent {
    /// The parent run.
    pub run: ParentRun,
    /// The parent job.
    pub job: ParentJob,
    /// The root of the hierarchy, when the parent has a parent itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<Root>,
}
facet!(
    Parent,
    "parent",
    "1-2-0",
    "ParentRunFacet",
    "ParentRunFacet",
    [RunFacet]
);

impl Parent {
    /// The run `run_id` of job `namespace`/`name`.
    pub fn new(run_id: Uuid, namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            run: ParentRun {
                run_id,
                facets: None,
            },
            job: ParentJob {
                namespace: namespace.into(),
                name: name.into(),
                facets: None,
            },
            root: None,
        }
    }
}

/// The parent's run identity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParentRun {
    /// The parent run id.
    pub run_id: Uuid,
    /// Selected facets of the parent run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facets: Option<BTreeMap<String, Value>>,
}

/// The parent's job identity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParentJob {
    /// Job namespace.
    pub namespace: String,
    /// Job name.
    pub name: String,
    /// Selected facets of the parent job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facets: Option<BTreeMap<String, Value>>,
}

/// The root run and job of a hierarchy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Root {
    /// The root run.
    pub run: ParentRun,
    /// The root job.
    pub job: ParentJob,
}

/// `processing_engine`: what executed the run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessingEngine {
    /// Engine version.
    pub version: String,
    /// Engine name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Version of the OpenLineage integration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub openlineage_adapter_version: Option<String>,
}
facet!(
    ProcessingEngine,
    "processing_engine",
    "1-1-1",
    "ProcessingEngineRunFacet",
    "ProcessingEngineRunFacet",
    [RunFacet]
);

impl ProcessingEngine {
    /// `name` at `version`, with this crate as the adapter.
    pub fn new(name: impl Into<String>, version: impl Into<String>) -> Self {
        Self {
            version: version.into(),
            name: Some(name.into()),
            openlineage_adapter_version: Some(env!("CARGO_PKG_VERSION").into()),
        }
    }
}

/// `externalQuery`: the id of the query in an external system (a warehouse, a trace).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalQuery {
    /// Query id in the external system.
    pub external_query_id: String,
    /// The external system.
    pub source: String,
}
facet!(
    ExternalQuery,
    "externalQuery",
    "1-0-2",
    "ExternalQueryRunFacet",
    "ExternalQueryRunFacet",
    [RunFacet]
);

/// `extractionError`: lineage extraction partly failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtractionError {
    /// Tasks attempted.
    pub total_tasks: u64,
    /// Tasks that failed.
    pub failed_tasks: u64,
    /// One entry per failure.
    pub errors: Vec<ExtractionErrorEntry>,
}
facet!(
    ExtractionError,
    "extractionError",
    "1-1-2",
    "ExtractionErrorRunFacet",
    "ExtractionErrorRunFacet",
    [RunFacet]
);

/// One extraction failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtractionErrorEntry {
    /// The error.
    pub error_message: String,
    /// Stack trace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack_trace: Option<String>,
    /// The task that failed, e.g. an SQL statement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    /// Index of the task, from 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_number: Option<u64>,
}

/// `environmentVariables`: selected environment variables of the run.
///
/// Built only from names you list ([`EnvironmentVariables::from_names`]); values are never
/// printed by `Debug`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnvironmentVariables {
    /// The variables.
    pub environment_variables: Vec<EnvironmentVariable>,
}
facet!(
    EnvironmentVariables,
    "environmentVariables",
    "1-0-0",
    "EnvironmentVariablesRunFacet",
    "EnvironmentVariablesRunFacet",
    [RunFacet]
);

impl EnvironmentVariables {
    /// The current values of the listed variables; unset ones are skipped.
    pub fn from_names<I, S>(names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self {
            environment_variables: names
                .into_iter()
                .filter_map(|name| {
                    let name = name.as_ref();
                    std::env::var(name).ok().map(|value| EnvironmentVariable {
                        name: name.to_string(),
                        value,
                    })
                })
                .collect(),
        }
    }
}

impl fmt::Debug for EnvironmentVariables {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries(self.environment_variables.iter().map(|v| &v.name))
            .finish()
    }
}

/// One environment variable.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvironmentVariable {
    /// Name.
    pub name: String,
    /// Value.
    pub value: String,
}

impl fmt::Debug for EnvironmentVariable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnvironmentVariable")
            .field("name", &self.name)
            .field("value", &"<redacted>")
            .finish()
    }
}

/// `executionParameters`: parameters the run was started with.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionParameters {
    /// The parameters.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parameters: Vec<ExecutionParameter>,
}
facet!(
    ExecutionParameters,
    "executionParameters",
    "1-0-0",
    "ExecutionParametersRunFacet",
    "ExecutionParametersRunFacet",
    [RunFacet]
);

/// One execution parameter.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionParameter {
    /// Parameter key.
    pub key: String,
    /// Display name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Value as a string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

/// `jobDependencies`: upstream and downstream jobs of this run.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct JobDependencies {
    /// Jobs this run waited for.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upstream: Vec<JobDependency>,
    /// Jobs waiting for this run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub downstream: Vec<JobDependency>,
    /// How dependencies combine, e.g. `"ALL_SUCCESS"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_rule: Option<String>,
}
facet!(
    JobDependencies,
    "jobDependencies",
    "1-0-1",
    "JobDependenciesRunFacet",
    "JobDependenciesRunFacet",
    [RunFacet]
);

/// A dependency on another job (and possibly a specific run of it).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobDependency {
    /// The job.
    pub job: JobIdentifier,
    /// The run, if specific.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunIdentifier>,
    /// Kind of dependency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependency_type: Option<String>,
    /// Sequence trigger rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence_trigger_rule: Option<String>,
    /// Status trigger rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_trigger_rule: Option<String>,
    /// Other members.
    #[serde(flatten)]
    pub extra: Extra,
}

/// A job's identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobIdentifier {
    /// Namespace.
    pub namespace: String,
    /// Name.
    pub name: String,
}

/// A run's identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunIdentifier {
    /// Run id.
    pub run_id: Uuid,
}

/// `tags` on a run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunTags {
    /// The tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<Tag>,
}
facet!(
    RunTags,
    "tags",
    "1-0-0",
    "TagsRunFacet",
    "TagsRunFacet",
    [RunFacet]
);

/// `test`: tests executed by the run (e.g. dbt tests).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TestRun {
    /// The tests.
    pub tests: Vec<TestExecution>,
}
facet!(
    TestRun,
    "test",
    "1-0-2",
    "TestRunFacet",
    "TestRunFacet",
    [RunFacet]
);

/// One executed test.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestExecution {
    /// Test name.
    pub name: String,
    /// `"pass"`, `"fail"`, `"error"` (could not be evaluated) or `"skip"` (not executed).
    pub status: String,
    /// Configured severity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<String>,
    /// Test type.
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Expected value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<String>,
    /// Actual value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual: Option<String>,
    /// Test body, e.g. SQL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    /// Content type of `content`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// Check-specific inputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Extra>,
}
