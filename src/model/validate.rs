//! Structural validation: every problem of an event, each with its location.

use crate::model::facets::Facets;
use crate::model::{Dataset, DatasetEvent, Event, JobEvent, RunEvent};
use crate::uri::is_uri_like_format;
use serde_json::Value;
use std::fmt;

/// Deepest facet JSON nesting accepted; deeper values are reported, not walked.
pub const MAX_FACET_DEPTH: usize = 64;
const MAX_ECHO: usize = 128;

/// One thing wrong with an event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    /// Where: a dotted path such as `inputs[0].facets.schema._producer`.
    pub path: String,
    /// What is wrong, with any echoed input escaped and shortened.
    pub message: String,
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.message)
    }
}

/// Every problem found in one event (never empty when returned as an error).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problems(pub Vec<Problem>);

impl Problems {
    /// The problems.
    pub fn iter(&self) -> std::slice::Iter<'_, Problem> {
        self.0.iter()
    }

    /// Number of problems.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Display for Problems {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let n = self.0.len();
        write!(f, "{n} problem{} in event", if n == 1 { "" } else { "s" })?;
        for problem in &self.0 {
            write!(f, "\n  {problem}")?;
        }
        Ok(())
    }
}

impl std::error::Error for Problems {}

impl IntoIterator for Problems {
    type Item = Problem;
    type IntoIter = std::vec::IntoIter<Problem>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl Event {
    /// Check the event's structure and return every problem at once.
    ///
    /// ```
    /// use rustlineage::{Job, RunEvent, Event};
    /// let event: Event = RunEvent::start(uuid::Uuid::now_v7(), Job::new("ns", "")).into();
    /// let problems = event.validate().unwrap_err();
    /// let paths: Vec<_> = problems.iter().map(|p| p.path.as_str()).collect();
    /// assert_eq!(paths, ["producer", "job.name"]);
    /// ```
    pub fn validate(&self) -> Result<(), Problems> {
        let mut v = Validator::default();
        match self {
            Event::Run(e) => v.run_event(e),
            Event::Job(e) => v.job_event(e),
            Event::Dataset(e) => v.dataset_event(e),
        }
        if v.problems.is_empty() {
            Ok(())
        } else {
            Err(Problems(v.problems))
        }
    }
}

#[derive(Default)]
struct Validator {
    problems: Vec<Problem>,
}

impl Validator {
    fn push(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.problems.push(Problem {
            path: path.into(),
            message: message.into(),
        });
    }

    fn envelope(&mut self, producer: &str, schema_url: &str) {
        self.uri("producer", producer);
        self.uri("schemaURL", schema_url);
    }

    fn uri(&mut self, path: &str, value: &str) {
        if value.is_empty() {
            self.push(path, "is empty; expected an absolute URI");
        } else if !is_uri_like_format(value) {
            self.push(path, format!("{} is not an absolute URI", echo(value)));
        }
    }

    fn non_empty(&mut self, path: &str, value: &str) {
        if value.trim().is_empty() {
            self.push(path, "is empty");
        }
    }

    fn run_event(&mut self, e: &RunEvent) {
        self.envelope(&e.producer, &e.schema_url);
        self.non_empty("job.namespace", &e.job.namespace);
        self.non_empty("job.name", &e.job.name);
        self.facets("run.facets", &e.run.facets);
        self.facets("job.facets", &e.job.facets);
        self.datasets("inputs", &e.inputs);
        self.datasets("outputs", &e.outputs);
    }

    fn job_event(&mut self, e: &JobEvent) {
        self.envelope(&e.producer, &e.schema_url);
        self.non_empty("job.namespace", &e.job.namespace);
        self.non_empty("job.name", &e.job.name);
        self.facets("job.facets", &e.job.facets);
        self.datasets("inputs", &e.inputs);
        self.datasets("outputs", &e.outputs);
    }

    fn dataset_event(&mut self, e: &DatasetEvent) {
        self.envelope(&e.producer, &e.schema_url);
        self.dataset("dataset", &e.dataset);
    }

    fn datasets(&mut self, path: &str, datasets: &[Dataset]) {
        for (i, dataset) in datasets.iter().enumerate() {
            self.dataset(&format!("{path}[{i}]"), dataset);
        }
    }

    fn dataset(&mut self, path: &str, d: &Dataset) {
        self.non_empty(&format!("{path}.namespace"), &d.namespace);
        self.non_empty(&format!("{path}.name"), &d.name);
        self.facets(&format!("{path}.facets"), &d.facets);
        self.facets(&format!("{path}.inputFacets"), &d.input_facets);
        self.facets(&format!("{path}.outputFacets"), &d.output_facets);
    }

    fn facets(&mut self, path: &str, facets: &Facets) {
        for (key, value) in facets {
            let path = format!("{path}.{}", echo_key(key));
            let Value::Object(object) = value else {
                self.push(path, "a facet must be a JSON object");
                continue;
            };
            if object.get("_deleted").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            for member in ["_producer", "_schemaURL"] {
                match object.get(member) {
                    None => self.push(format!("{path}.{member}"), "is missing"),
                    Some(Value::String(s)) => self.uri(&format!("{path}.{member}"), s),
                    Some(_) => self.push(format!("{path}.{member}"), "must be a string"),
                }
            }
            if depth_exceeds(value, MAX_FACET_DEPTH) {
                self.push(path, format!("nests deeper than {MAX_FACET_DEPTH} levels"));
            }
        }
    }
}

/// Iterative depth check: no recursion, stops at the first value past `max`.
fn depth_exceeds(value: &Value, max: usize) -> bool {
    let mut stack = vec![(value, 1usize)];
    while let Some((value, depth)) = stack.pop() {
        if depth > max {
            return true;
        }
        match value {
            Value::Object(map) => stack.extend(map.values().map(|v| (v, depth + 1))),
            Value::Array(items) => stack.extend(items.iter().map(|v| (v, depth + 1))),
            _ => {}
        }
    }
    false
}

/// A user value inside a message: quoted, control characters escaped, at most 128 characters.
fn echo(value: &str) -> String {
    let mut out = String::from("\"");
    for (i, c) in value.chars().enumerate() {
        if i == MAX_ECHO {
            out.push('…');
            break;
        }
        out.extend(c.escape_debug());
    }
    out.push('"');
    out
}

/// A facet key inside a path: escaped like a value, but unquoted when it is plain.
fn echo_key(key: &str) -> String {
    if !key.is_empty()
        && key.len() <= MAX_ECHO
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        key.to_string()
    } else {
        echo(key)
    }
}
