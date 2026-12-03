//! Configuration the way every OpenLineage client reads it: `openlineage.yml` and
//! `OPENLINEAGE_*` variables (the Python client's contract at 1.55.0).

mod env;

use crate::client::RetryPolicy;
use crate::facets::Tag;
use crate::transport::{self, ConsoleTransport, Disabled};
use crate::{Error, Result, Transport};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// Configuration files larger than this are refused.
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;

/// Python-only transport types, refused by name.
const PYTHON_ONLY: [&str; 5] = [
    "transform",
    "msk_iam",
    "amazon_datazone",
    "datadog",
    "gcplineage",
];

/// What the configuration adds to events, besides where they go.
#[derive(Debug, Default)]
pub(crate) struct Extras {
    pub(crate) env_names: Vec<String>,
    pub(crate) job_tags: Vec<Tag>,
    pub(crate) run_tags: Vec<Tag>,
    pub(crate) filters: Vec<Filter>,
}

/// Drops run events of matching jobs.
#[derive(Debug)]
pub(crate) enum Filter {
    Exact(String),
    /// The pattern as written, and its anchored form.
    Pattern(String, regex_lite::Regex),
}

impl Filter {
    /// The rule as configured: `exact noisy_job`, `regex tmp_.*`.
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Exact(name) => format!("exact {name}"),
            Self::Pattern(pattern, _) => format!("regex {pattern}"),
        }
    }

    pub(crate) fn matches(&self, job_name: &str) -> bool {
        match self {
            Self::Exact(name) => name == job_name,
            Self::Pattern(_, regex) => regex.is_match(job_name),
        }
    }
}

/// Where a client's configuration came from, as [`Client::source`](crate::Client::source)
/// reports it.
///
/// ```
/// use rustlineage::{Client, ConfigSource};
///
/// # fn main() -> rustlineage::Result<()> {
/// let client = Client::builder().build()?;
/// assert_eq!(client.source(), &ConfigSource::Code);
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConfigSource {
    /// An `openlineage.yml`, possibly overlaid by variables.
    File(PathBuf),
    /// `OPENLINEAGE_URL`, `OPENLINEAGE__…` variables or `OPENLINEAGE_DISABLED`.
    Env,
    /// [`Client::builder`](crate::Client::builder) or [`Client::disabled`](crate::Client::disabled).
    Code,
    /// Nothing was configured: the console.
    Default,
}

impl std::fmt::Display for ConfigSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File(path) => write!(f, "{}", path.display()),
            Self::Env => f.write_str("environment variables"),
            Self::Code => f.write_str("code"),
            Self::Default => f.write_str("defaults"),
        }
    }
}

pub(crate) struct Loaded {
    pub(crate) source: ConfigSource,
    pub(crate) transport: Arc<dyn Transport>,
    pub(crate) extras: Extras,
    pub(crate) disabled: bool,
    pub(crate) queue_capacity: Option<usize>,
    pub(crate) retry: Option<RetryPolicy>,
}

/// Load from the process environment.
pub(crate) fn from_env() -> Result<Loaded> {
    let vars: BTreeMap<String, String> = std::env::vars().collect();
    from_vars(&vars, Lookup::Discover(std::env::current_dir().ok()))
}

/// Load `path` with the process environment's overlays.
pub(crate) fn from_file(path: &Path) -> Result<Loaded> {
    let vars: BTreeMap<String, String> = std::env::vars().collect();
    from_vars(&vars, Lookup::Explicit(path))
}

/// How to find `openlineage.yml`.
pub(crate) enum Lookup<'a> {
    /// `OPENLINEAGE_CONFIG`, then this working directory, then `$HOME/.openlineage/`.
    Discover(Option<PathBuf>),
    /// This file and no other.
    Explicit(&'a Path),
}

/// Load from `vars`, finding the file by `lookup`.
pub(crate) fn from_vars(vars: &BTreeMap<String, String>, lookup: Lookup<'_>) -> Result<Loaded> {
    let var = |name: &str| {
        vars.get(name)
            .map(String::as_str)
            .filter(|v| !v.trim().is_empty())
    };
    if var("OPENLINEAGE_DISABLED").is_some_and(|v| v.trim().eq_ignore_ascii_case("true")) {
        tracing::info!("OpenLineage is disabled (OPENLINEAGE_DISABLED=true)");
        return Ok(Loaded {
            source: ConfigSource::Env,
            transport: Arc::new(Disabled),
            extras: Extras::default(),
            disabled: true,
            queue_capacity: None,
            retry: None,
        });
    }

    let file = match lookup {
        Lookup::Explicit(path) => Some(explicit_file(path, "Client::from_file")?),
        Lookup::Discover(cwd) => config_file(
            var("OPENLINEAGE_CONFIG"),
            cwd,
            var("HOME").or(var("USERPROFILE")),
        )?,
    };
    let yaml = match &file {
        Some(path) => read_yaml(path)?,
        None => json!({}),
    };
    let env = env::tree(vars.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    let from_file = |key: &str| yaml.get(key).is_some();
    let origin_of = |key: &str| match (&file, from_file(key)) {
        (Some(path), true) => path.display().to_string(),
        _ => "OPENLINEAGE__ variables".to_owned(),
    };
    let mut config = env::merge(env, yaml.clone());

    // OPENLINEAGE_URL: the transport when none is typed, or an extra `default_http` child of a
    // composite one.
    let legacy = var("OPENLINEAGE_URL").map(|url| {
        let mut http = json!({"type": "http", "url": url, "endpoint": var("OPENLINEAGE_ENDPOINT").unwrap_or("api/v1/lineage")});
        if let Some(key) = var("OPENLINEAGE_API_KEY") {
            http["auth"] = json!({"type": "api_key", "apiKey": key});
        }
        http
    });
    let typed = config
        .pointer("/transport/type")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let (transport_value, origin, source) = match (typed, legacy) {
        (Some(kind), legacy) => {
            if let (true, Some(http)) = (kind == "composite", legacy)
                && let Some(children) = config
                    .pointer_mut("/transport/transports")
                    .and_then(Value::as_object_mut)
                && !children.contains_key("default_http")
            {
                children.insert("default_http".into(), http);
            }
            let source = match (&file, from_file("transport")) {
                (Some(path), true) => ConfigSource::File(path.clone()),
                _ => ConfigSource::Env,
            };
            (config["transport"].clone(), origin_of("transport"), source)
        }
        (None, Some(http)) => (http, "OPENLINEAGE_URL".to_owned(), ConfigSource::Env),
        (None, None) => {
            tracing::warn!(
                "no OpenLineage transport configured; printing events to the console (standard error)"
            );
            (
                json!({"type": "console"}),
                "defaults".to_owned(),
                ConfigSource::Default,
            )
        }
    };

    let built = build(&transport_value, &origin, "transport")?;
    tracing::info!(source = %origin, destination = %built.transport.destination(), "OpenLineage client configured");

    let extras_origin = file
        .as_ref()
        .map_or("OPENLINEAGE__ variables".to_owned(), |p| {
            p.display().to_string()
        });
    let extras = extras(&mut config, &extras_origin)?;
    let retry = built.retry.map(|r| {
        let mut policy = RetryPolicy::default();
        if let Some(total) = r.total {
            policy = policy.attempts(total.clamp(0.0, 20.0) as u32 + 1);
        }
        if let Some(factor) = r.backoff_factor.filter(|f| f.is_finite() && *f >= 0.0) {
            policy = policy.backoff(Duration::from_secs_f64(factor));
        }
        policy
    });
    Ok(Loaded {
        source,
        transport: built.transport,
        extras,
        disabled: false,
        queue_capacity: built.queue_capacity,
        retry,
    })
}

fn config_file(
    explicit: Option<&str>,
    cwd: Option<PathBuf>,
    home: Option<&str>,
) -> Result<Option<PathBuf>> {
    if let Some(path) = explicit {
        return explicit_file(Path::new(path), "OPENLINEAGE_CONFIG").map(Some);
    }
    let candidates = [
        cwd.map(|d| d.join("openlineage.yml")),
        home.map(|h| Path::new(h).join(".openlineage").join("openlineage.yml")),
    ];
    Ok(candidates.into_iter().flatten().find(|p| p.is_file()))
}

/// `path` when it is a file; an error under `origin` otherwise, never a fallback.
fn explicit_file(path: &Path, origin: &str) -> Result<PathBuf> {
    if path.is_file() {
        Ok(path.to_path_buf())
    } else {
        Err(Error::config(
            origin,
            "(file)",
            format!("{} is not a readable file", path.display()),
        ))
    }
}

fn read_yaml(path: &Path) -> Result<Value> {
    let origin = path.display().to_string();
    let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    if size > MAX_CONFIG_BYTES {
        return Err(Error::config(
            &origin,
            "(file)",
            format!("{size} bytes is larger than the 1 MiB limit for configuration"),
        ));
    }
    let text = std::fs::read_to_string(path)
        .map_err(|e| Error::config(&origin, "(file)", e.to_string()))?;
    if text.trim().is_empty() {
        return Ok(json!({}));
    }
    // A configuration file has a handful of aliases at most: refuse alias bombs after 10,000
    // replayed events instead of the parser's default million.
    let options = serde_saphyr::options! {
        alias_limits: serde_saphyr::alias_limits! { max_total_replayed_events: 10_000 },
    };
    let value: Value = serde_saphyr::from_str_with_options(&text, options)
        .map_err(|e| Error::config(&origin, "(file)", e.to_string()))?;
    match value {
        Value::Object(_) => Ok(value),
        Value::Null => Ok(json!({})),
        _ => Err(Error::config(
            &origin,
            "(file)",
            "expected a mapping at the top level",
        )),
    }
}

struct Built {
    transport: Arc<dyn Transport>,
    retry: Option<transport::RetryConfig>,
    queue_capacity: Option<usize>,
}

fn build(value: &Value, origin: &str, key: &str) -> Result<Built> {
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let plain = |transport: Arc<dyn Transport>| Built {
        transport,
        retry: None,
        queue_capacity: None,
    };
    Ok(match kind {
        "http" | "async_http" => {
            let (http, retry) = transport::http_from_config(value, origin, key)?;
            let queue_capacity = value.get("max_queue_size").and_then(|v| match v {
                Value::Number(n) => n.as_u64(),
                Value::String(s) => s.parse().ok(),
                _ => None,
            });
            Built {
                transport: Arc::new(http),
                retry,
                queue_capacity: queue_capacity.map(|n| n as usize),
            }
        }
        "console" => plain(Arc::new(ConsoleTransport::new())),
        "noop" => plain(Arc::new(Disabled)),
        "file" => plain(Arc::new(transport::file_from_config(value, origin, key)?)),
        "composite" => {
            let child = |v: &Value, k: &str| build(v, origin, k).map(|b| b.transport);
            plain(Arc::new(transport::composite_from_config(
                value, origin, key, &child,
            )?))
        }
        #[cfg(feature = "kafka")]
        "kafka" => plain(Arc::new(transport::kafka_from_config(value, origin, key)?)),
        #[cfg(not(feature = "kafka"))]
        "kafka" => {
            return Err(Error::config(
                origin,
                &format!("{key}.type"),
                "the kafka transport needs the crate's `kafka` feature",
            ));
        }
        "" => {
            return Err(Error::config(
                origin,
                &format!("{key}.type"),
                "is missing; expected http, console, file, composite, kafka or noop",
            ));
        }
        other if PYTHON_ONLY.contains(&other) || other.contains('.') => {
            return Err(Error::config(
                origin,
                &format!("{key}.type"),
                format!(
                    "{other:?} is a Python-only transport; the Rust client supports http, console, file, composite, kafka and noop"
                ),
            ));
        }
        other => {
            return Err(Error::config(
                origin,
                &format!("{key}.type"),
                format!(
                    "unknown transport {other:?}; expected http, console, file, composite, kafka or noop"
                ),
            ));
        }
    })
}

/// `url` without user info, query and fragment.
pub(crate) fn redact_url(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(mut parsed) => {
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
            parsed.set_query(None);
            parsed.set_fragment(None);
            parsed.to_string()
        }
        Err(_) => "<invalid URL>".into(),
    }
}

fn extras(config: &mut Value, origin: &str) -> Result<Extras> {
    #[derive(Deserialize, Default)]
    struct Cfg {
        #[serde(default)]
        facets: Option<FacetsCfg>,
        #[serde(default)]
        tags: Option<TagsCfg>,
        #[serde(default)]
        filters: Vec<Value>,
    }
    #[derive(Deserialize, Default)]
    struct FacetsCfg {
        #[serde(default)]
        environment_variables: Vec<String>,
    }
    #[derive(Deserialize, Default)]
    struct TagsCfg {
        #[serde(default)]
        job: BTreeMap<String, Value>,
        #[serde(default)]
        run: BTreeMap<String, Value>,
    }
    if let Some(map) = config.as_object_mut() {
        map.remove("transport");
    }
    let cfg: Cfg = parse(config, origin, "")?;
    let mut filters = Vec::new();
    for (i, filter) in cfg.filters.iter().enumerate() {
        let key = format!("filters[{i}]");
        let text = |k: &str| filter.get(k).and_then(Value::as_str);
        match (text("type"), text("match"), text("regex")) {
            (Some("exact"), Some(name), _) => filters.push(Filter::Exact(name.to_owned())),
            (Some("regex"), _, Some(pattern)) => {
                let regex = regex_lite::Regex::new(&format!("^(?:{pattern})"))
                    .map_err(|e| Error::config(origin, &format!("{key}.regex"), e.to_string()))?;
                filters.push(Filter::Pattern(pattern.to_owned(), regex));
            }
            _ => {
                tracing::warn!(filter = %key, "ignoring a filter that is neither {{type: exact, match}} nor {{type: regex, regex}}")
            }
        }
    }
    let tags = cfg.tags.unwrap_or_default();
    Ok(Extras {
        env_names: cfg.facets.unwrap_or_default().environment_variables,
        job_tags: to_tags(tags.job),
        run_tags: to_tags(tags.run),
        filters,
    })
}

fn to_tags(map: BTreeMap<String, Value>) -> Vec<Tag> {
    map.into_iter()
        .filter_map(|(key, value)| {
            let value = match value {
                Value::String(s) if !s.is_empty() => s,
                Value::Bool(b) => b.to_string(),
                Value::Number(n) => n.to_string(),
                _ => {
                    tracing::warn!(tag = %key, "ignoring a tag whose value is empty, a list or a map");
                    return None;
                }
            };
            Some(Tag { key, value, source: Some("USER".into()) })
        })
        .collect()
}

/// Deserialise a configuration section, naming the exact key on error. Values of secret-looking
/// keys are never echoed.
pub(crate) fn parse<T: DeserializeOwned>(value: &Value, origin: &str, key: &str) -> Result<T> {
    serde_path_to_error::deserialize(value).map_err(|e| {
        let path = e.path().to_string();
        let full = match (key, path.as_str()) {
            (k, ".") => k.to_owned(),
            ("", p) => p.to_owned(),
            (k, p) => format!("{k}.{p}"),
        };
        let lower = full.to_ascii_lowercase();
        let message = if ["key", "secret", "password", "token"]
            .iter()
            .any(|s| lower.contains(s))
        {
            "has an invalid value".to_owned()
        } else {
            e.into_inner().to_string()
        };
        Error::config(
            origin,
            if full.is_empty() { "(root)" } else { &full },
            message,
        )
    })
}

/// A number given as JSON number or text (environment variables are text).
pub(crate) fn lenient_f64<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<f64>, D::Error> {
    match Option::<Value>::deserialize(d)? {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => Ok(n.as_f64()),
        Some(Value::String(s)) => s.trim().parse().map(Some).map_err(serde::de::Error::custom),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected a number, found {other}"
        ))),
    }
}

#[cfg(test)]
mod tests;
