//! Kafka transport (feature `kafka`), configured by Kafka property name like the Python client.

use crate::config;
use crate::facets::Parent;
use crate::{Destination, Error, Event, Result, Transport};
use krafka::producer::{Producer, ProducerBuilder};
use krafka::{Kafka, KrafkaError, Properties, Record};
use secrecy::{ExposeSecret, SecretString};
use std::collections::BTreeMap;
use tokio::sync::OnceCell;

/// Produces events to a Kafka topic. Connects on the first send.
///
/// ```
/// # fn main() -> rustlineage::Result<()> {
/// use rustlineage::KafkaTransport;
/// let kafka = KafkaTransport::builder("broker:9092", "openlineage.events")
///     .property("compression.type", "lz4")
///     .property("linger.ms", "5")
///     .build()?;
/// # Ok(()) }
/// ```
pub struct KafkaTransport {
    /// Checked by [`KafkaTransportBuilder::build`].
    settings: KafkaTransportBuilder,
    brokers: String,
    tls: bool,
    producer: OnceCell<Producer>,
}

impl std::fmt::Debug for KafkaTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaTransport")
            .field("topic", &self.settings.topic)
            .field("brokers", &self.brokers)
            .field("tls", &self.tls)
            .field("message_key", &self.settings.message_key)
            .finish_non_exhaustive()
    }
}

/// Builds a [`KafkaTransport`], which shows it in use.
#[derive(Debug, Clone)]
pub struct KafkaTransportBuilder {
    topic: String,
    message_key: Option<String>,
    properties: BTreeMap<String, SecretString>,
}

impl KafkaTransportBuilder {
    /// Set a connection or producer property by its Java or librdkafka name: `acks`, `linger.ms`,
    /// `security.protocol`, `sasl.username`, `ssl.ca.location` and so on. Values are treated as
    /// secrets.
    pub fn property(mut self, name: impl Into<String>, value: impl Into<SecretString>) -> Self {
        self.properties.insert(name.into(), value.into());
        self
    }

    /// Use this message key for every event instead of the per-event default.
    pub fn message_key(mut self, key: impl Into<String>) -> Self {
        self.message_key = Some(key.into());
        self
    }

    /// Check the settings, without connecting.
    ///
    /// # Errors
    ///
    /// A property is unknown, not supported, malformed or missing. The error names it, never its
    /// value.
    pub fn build(self) -> Result<KafkaTransport> {
        self.build_from("KafkaTransport", "properties")
    }

    fn build_from(self, origin: &str, key: &str) -> Result<KafkaTransport> {
        let get = |name: &str| self.properties.get(name).map(|v| v.expose_secret());
        let brokers = get("bootstrap.servers").or(get("metadata.broker.list"));
        let brokers = brokers.unwrap_or_default().trim().to_owned();
        let protocol = get("security.protocol").unwrap_or_default().trim();
        let tls = ["SSL", "SASL_SSL"]
            .iter()
            .any(|p| p.eq_ignore_ascii_case(protocol));
        if let Err(error) = self.producer() {
            let error = match error {
                KrafkaError::Config { message, .. } => message.to_string(),
                other => other.to_string(),
            };
            return Err(Error::config(origin, key, error));
        }
        Ok(KafkaTransport {
            settings: self,
            brokers,
            tls,
            producer: OnceCell::new(),
        })
    }

    fn producer(&self) -> krafka::Result<ProducerBuilder> {
        let mut properties = Properties::new();
        properties.insert("client.id", "rustlineage");
        for (name, value) in &self.properties {
            properties.insert(name.as_str(), value.expose_secret());
        }
        let settings = Kafka::builder_from_properties(&properties)?
            // Like librdkafka: a topic the producer has not seen is fetched (and created if the
            // broker allows it) instead of failing.
            .allow_auto_create_topics(true)
            .producer()
            .properties(&properties)?;
        settings.validate()?;
        Ok(settings)
    }
}

impl KafkaTransport {
    /// Produce to `topic` on the cluster reachable at `bootstrap_servers`.
    pub fn builder(
        bootstrap_servers: impl Into<String>,
        topic: impl Into<String>,
    ) -> KafkaTransportBuilder {
        KafkaTransportBuilder {
            topic: topic.into(),
            message_key: None,
            properties: BTreeMap::new(),
        }
        .property("bootstrap.servers", bootstrap_servers.into())
    }

    /// What the retry policy should make of a failure: a refused login or topic stays refused.
    fn error(&self, what: &str, error: &KrafkaError) -> Error {
        let message = format!("kafka: {what} {} failed: {error}", self.settings.topic);
        if error.is_retriable() {
            Error::retryable(message)
        } else {
            Error::permanent(message)
        }
    }

    /// The Python client's default keys: `run:{ns}/{name}` of the root (else parent, else own)
    /// job, `job:{ns}/{name}`, `dataset:{ns}/{name}`.
    fn key_for(event: &Event) -> String {
        match event {
            Event::Run(run) => {
                let (ns, name) = match run.run.facet::<Parent>() {
                    Ok(Some(Parent {
                        root: Some(root), ..
                    })) => (root.job.namespace, root.job.name),
                    Ok(Some(parent)) => (parent.job.namespace, parent.job.name),
                    _ => (run.job.namespace.clone(), run.job.name.clone()),
                };
                format!("run:{ns}/{name}")
            }
            Event::Job(job) => format!("job:{}/{}", job.job.namespace, job.job.name),
            Event::Dataset(ds) => format!("dataset:{}/{}", ds.dataset.namespace, ds.dataset.name),
        }
    }
}

#[async_trait::async_trait]
impl Transport for KafkaTransport {
    async fn send(&self, event: &Event) -> Result<()> {
        let payload = super::to_json(event)?;
        let producer = self
            .producer
            .get_or_try_init(|| async { self.settings.producer()?.build().await })
            .await
            .map_err(|e| self.error("connecting for", &e))?;
        let key = self
            .settings
            .message_key
            .clone()
            .unwrap_or_else(|| Self::key_for(event));
        producer
            .send(Record::new(self.settings.topic.as_str(), payload).key(key))
            .await
            .map(|_| ())
            .map_err(|e| self.error("send to", &e))
    }

    fn destination(&self) -> Destination {
        Destination::Kafka {
            brokers: self.brokers.clone(),
            topic: self.settings.topic.clone(),
            tls: self.tls,
        }
    }
}

pub(crate) fn from_config(
    value: &serde_json::Value,
    origin: &str,
    key: &str,
) -> Result<KafkaTransport> {
    #[derive(serde::Deserialize)]
    struct Cfg {
        topic: String,
        config: BTreeMap<String, serde_json::Value>,
        #[serde(
            default,
            alias = "message_key",
            alias = "messagekey",
            rename = "messageKey"
        )]
        message_key: Option<String>,
        #[serde(default)]
        flush: Option<bool>,
    }
    let cfg: Cfg = config::parse(value, origin, key)?;
    let _ = cfg.flush;
    let properties = cfg.config.into_iter().map(|(name, value)| {
        let value = match value {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        };
        (name, SecretString::from(value))
    });
    KafkaTransportBuilder {
        topic: cfg.topic,
        message_key: cfg.message_key,
        properties: properties.collect(),
    }
    .build_from(origin, &format!("{key}.config"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(properties: &[(&str, &str)]) -> Result<KafkaTransport> {
        let builder = KafkaTransport::builder("b:9092", "t");
        properties
            .iter()
            .fold(builder, |b, (name, value)| b.property(*name, *value))
            .build()
    }

    #[test]
    fn every_sasl_mechanism_composes_with_tls() {
        for mechanism in ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] {
            for (protocol, tls) in [("SASL_SSL", true), ("sasl_plaintext", false)] {
                let kafka = build(&[
                    ("security.protocol", protocol),
                    ("sasl.mechanism", mechanism),
                    ("sasl.username", "u"),
                    ("sasl.password", "p"),
                ]);
                assert_eq!(kafka.unwrap().tls, tls, "{mechanism} {protocol}");
            }
        }
    }

    #[test]
    fn bad_settings_are_refused_at_build_and_named_without_their_value() {
        for (properties, expected) in [
            (vec![("liger.ms", "s3cr3t")], "linger.ms"),
            (vec![("acks", "s3cr3t")], "acks"),
            (vec![("compression.type", "zstd")], "zstd"),
            (vec![("ssl.keystore.location", "s3cr3t")], "PEM"),
            (vec![("security.protocol", "s3cr3t")], "security.protocol"),
            (
                vec![
                    ("security.protocol", "SASL_SSL"),
                    ("sasl.password", "s3cr3t"),
                ],
                "sasl",
            ),
            (
                vec![
                    ("security.protocol", "SASL_SSL"),
                    ("sasl.mechanism", "GSSAPI"),
                ],
                "sasl.mechanism",
            ),
            (vec![("bootstrap.servers", " ")], "bootstrap.servers"),
        ] {
            let error = build(&properties).unwrap_err();
            let text = error.to_string();
            assert!(
                text.contains(expected) && !text.contains("s3cr3t"),
                "{properties:?}: {text}"
            );
            assert!(!error.is_retryable());
        }
    }

    #[test]
    fn keys_follow_the_python_client() {
        let root = crate::Job::new("ns", "dag");
        let event: Event = crate::RunEvent::start(uuid::Uuid::now_v7(), root).into();
        assert_eq!(KafkaTransport::key_for(&event), "run:ns/dag");
        let job: Event = crate::JobEvent::new(crate::Job::new("ns", "j")).into();
        assert_eq!(KafkaTransport::key_for(&job), "job:ns/j");
    }
}
