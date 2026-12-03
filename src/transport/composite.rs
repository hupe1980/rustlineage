//! Composite transport: several destinations at once.

use crate::config;
use crate::{Destination, Error, Event, Result, Transport};
use std::sync::Arc;

/// Sends each event to several transports in order. Succeeds when at least one accepted it;
/// failures of the others are logged with their names. With
/// [`stop_on_failure`](Self::stop_on_failure), the first failure fails the send, and is not retried
/// when an earlier transport already took the event.
///
/// ```
/// use rustlineage::{CompositeTransport, ConsoleTransport, FileTransport};
/// let both = CompositeTransport::new()
///     .with("console", ConsoleTransport::new())
///     .with("file", FileTransport::append("lineage.jsonl"));
/// ```
#[derive(Debug, Default)]
pub struct CompositeTransport {
    children: Vec<(String, Arc<dyn Transport>)>,
    continue_on_failure: bool,
    continue_on_success: bool,
}

impl CompositeTransport {
    /// No transports yet; continues after failures and after successes.
    pub fn new() -> Self {
        Self {
            children: Vec::new(),
            continue_on_failure: true,
            continue_on_success: true,
        }
    }

    /// Add a transport called `name`.
    pub fn with(mut self, name: impl Into<String>, transport: impl Transport + 'static) -> Self {
        self.children.push((name.into(), Arc::new(transport)));
        self
    }

    /// Stop at the first failure (default: try the others).
    pub fn stop_on_failure(mut self) -> Self {
        self.continue_on_failure = false;
        self
    }

    /// Stop at the first success, as a fallback chain (default: send to all).
    pub fn stop_on_success(mut self) -> Self {
        self.continue_on_success = false;
        self
    }
}

#[async_trait::async_trait]
impl Transport for CompositeTransport {
    async fn send(&self, event: &Event) -> Result<()> {
        let mut errors = Vec::new();
        let mut delivered = false;
        for (name, transport) in &self.children {
            match transport.send(event).await {
                Ok(()) => {
                    delivered = true;
                    if !self.continue_on_success {
                        break;
                    }
                }
                Err(error) => {
                    tracing::warn!(transport = %name, %error, "lineage transport failed");
                    if !self.continue_on_failure {
                        // An earlier child has the event: retrying would send it to that one again.
                        let error = if delivered {
                            Error::permanent(format!(
                                "{error} (after an earlier transport took it)"
                            ))
                        } else {
                            error
                        };
                        errors.push((name.clone(), error));
                        return Err(Error::Composite(errors));
                    }
                    errors.push((name.clone(), error));
                }
            }
        }
        if delivered {
            Ok(())
        } else {
            Err(Error::Composite(errors))
        }
    }

    fn destination(&self) -> Destination {
        Destination::Composite(self.children.iter().map(|(_, t)| t.destination()).collect())
    }
}

/// Builds one child transport from its configuration section and key.
pub(crate) type BuildChild<'a> =
    dyn Fn(&serde_json::Value, &str) -> Result<Arc<dyn Transport>> + 'a;

/// Build from a `composite` section; `build_child` builds each child section. Children run in
/// list order (a map runs in key order), or by descending `priority` with `sort_transports`.
pub(crate) fn from_config(
    value: &serde_json::Value,
    origin: &str,
    key: &str,
    build_child: &BuildChild<'_>,
) -> Result<CompositeTransport> {
    #[derive(serde::Deserialize)]
    struct Cfg {
        transports: serde_json::Value,
        #[serde(default)]
        continue_on_failure: Option<bool>,
        #[serde(default)]
        continue_on_success: Option<bool>,
        #[serde(default)]
        sort_transports: Option<bool>,
    }
    let cfg: Cfg = config::parse(value, origin, key)?;
    let mut children: Vec<(String, i64, serde_json::Value)> = match cfg.transports {
        serde_json::Value::Array(items) => items
            .into_iter()
            .enumerate()
            .map(|(i, child)| {
                (
                    child_name(&child).unwrap_or_else(|| format!("transport {i}")),
                    priority(&child),
                    child,
                )
            })
            .collect(),
        serde_json::Value::Object(map) => map
            .into_iter()
            .filter(|(_, child)| child.as_object().is_some_and(|o| !o.is_empty()))
            .map(|(name, child)| (child_name(&child).unwrap_or(name), priority(&child), child))
            .collect(),
        _ => {
            return Err(Error::config(
                origin,
                &format!("{key}.transports"),
                "expected a list or a map of transports",
            ));
        }
    };
    if children.is_empty() {
        return Err(Error::config(
            origin,
            &format!("{key}.transports"),
            "a composite needs at least one transport",
        ));
    }
    if cfg.sort_transports.unwrap_or(false) {
        children.sort_by_key(|(_, priority, _)| std::cmp::Reverse(*priority));
    }
    let mut composite = CompositeTransport::new();
    composite.continue_on_failure = cfg.continue_on_failure.unwrap_or(true);
    composite.continue_on_success = cfg.continue_on_success.unwrap_or(true);
    for (name, _, child) in children {
        let transport = build_child(&child, &format!("{key}.transports.{name}"))?;
        composite.children.push((name, transport));
    }
    Ok(composite)
}

fn child_name(child: &serde_json::Value) -> Option<String> {
    child
        .get("name")
        .and_then(|n| n.as_str())
        .map(str::to_owned)
}

fn priority(child: &serde_json::Value) -> i64 {
    match child.get("priority") {
        Some(serde_json::Value::Number(n)) => n.as_i64().unwrap_or(0),
        Some(serde_json::Value::String(s)) => s.parse().unwrap_or(0),
        _ => 0,
    }
}
