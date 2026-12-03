//! Kafka transport (feature `kafka`), configured with librdkafka-style properties like the
//! Python client.

use crate::config;
use crate::facets::Parent;
use crate::{Destination, Error, Event, Result, Transport};
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::producer::{Acks, Producer};
use krafka::{Kafka, Record};
use secrecy::{ExposeSecret, SecretString};
use std::collections::BTreeMap;
use tokio::sync::OnceCell;

/// Produces events to a Kafka topic. Connects on the first send.
///
/// ```
/// # fn main() -> rustlineage::Result<()> {
/// use rustlineage::KafkaTransport;
/// let kafka = KafkaTransport::new("broker:9092", "openlineage.events");
/// # Ok(()) }
/// ```
pub struct KafkaTransport {
    topic: String,
    properties: BTreeMap<String, SecretString>,
    message_key: Option<String>,
    producer: OnceCell<(Kafka, Producer)>,
}

impl std::fmt::Debug for KafkaTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaTransport")
            .field("topic", &self.topic)
            .field("properties", &self.properties.keys().collect::<Vec<_>>())
            .field("message_key", &self.message_key)
            .finish()
    }
}

impl KafkaTransport {
    /// Produce to `topic` on the cluster reachable at `bootstrap_servers`.
    pub fn new(bootstrap_servers: impl Into<String>, topic: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            properties: BTreeMap::from([(
                "bootstrap.servers".into(),
                SecretString::from(bootstrap_servers.into()),
            )]),
            message_key: None,
            producer: OnceCell::new(),
        }
    }

    /// Set a producer property: `client.id`, `acks`, `compression.type`, `security.protocol`,
    /// `sasl.mechanism`, `sasl.username`, `sasl.password`, `ssl.ca.location`,
    /// `ssl.certificate.location`, `ssl.key.location`. Values are treated as secrets.
    pub fn property(mut self, name: impl Into<String>, value: impl Into<SecretString>) -> Self {
        self.properties.insert(name.into(), value.into());
        self
    }

    /// Use this message key for every event instead of the per-event default.
    pub fn message_key(mut self, key: impl Into<String>) -> Self {
        self.message_key = Some(key.into());
        self
    }

    fn get(&self, name: &str) -> Option<&str> {
        self.properties.get(name).map(|v| v.expose_secret())
    }

    async fn connect(&self) -> Result<(Kafka, Producer)> {
        let servers = self
            .get("bootstrap.servers")
            .ok_or_else(|| Error::permanent("kafka: `bootstrap.servers` is not set"))?;
        let mut kafka = Kafka::builder(servers)
            .client_id(self.get("client.id").unwrap_or("rustlineage"))
            // Like librdkafka: a topic the producer has not seen is fetched (and created if the
            // broker allows it) instead of failing.
            .allow_auto_create_topics(true);
        if let Some(auth) = self.auth()? {
            kafka = kafka.security(auth);
        }
        let kafka = kafka
            .connect()
            .await
            .map_err(|e| Error::retryable(format!("kafka: cannot connect: {e}")))?;
        let mut producer = kafka.producer();
        producer = match self.get("acks") {
            None | Some("all" | "-1") => producer.acks(Acks::All),
            Some("1") => producer.acks(Acks::Leader),
            Some("0") => producer.acks(Acks::None),
            Some(other) => {
                return Err(Error::permanent(format!(
                    "kafka: unsupported acks {other:?}; expected all, 1 or 0"
                )));
            }
        };
        producer = match self
            .get("compression.type")
            .or(self.get("compression.codec"))
        {
            None | Some("none") => producer,
            Some("gzip") => producer.compression(krafka::Compression::Gzip),
            Some("snappy") => producer.compression(krafka::Compression::Snappy),
            Some("lz4") => producer.compression(krafka::Compression::Lz4),
            Some(other) => {
                return Err(Error::permanent(format!(
                    "kafka: unsupported compression {other:?}; expected gzip, snappy, lz4 or none"
                )));
            }
        };
        let producer = producer
            .build()
            .await
            .map_err(|e| Error::retryable(format!("kafka: cannot start the producer: {e}")))?;
        Ok((kafka, producer))
    }

    fn auth(&self) -> Result<Option<AuthConfig>> {
        let protocol = self
            .get("security.protocol")
            .unwrap_or("PLAINTEXT")
            .to_ascii_uppercase();
        let mechanism = self
            .get("sasl.mechanism")
            .or(self.get("sasl.mechanisms"))
            .unwrap_or("PLAIN")
            .to_ascii_uppercase();
        let user = self.get("sasl.username").unwrap_or_default();
        let password = self.get("sasl.password").unwrap_or_default();
        let sasl = match mechanism.as_str() {
            "PLAIN" => AuthConfig::sasl_plain(user, password),
            "SCRAM-SHA-256" => AuthConfig::sasl_scram_sha256(user, password),
            "SCRAM-SHA-512" => AuthConfig::sasl_scram_sha512(user, password),
            other => {
                return Err(Error::permanent(format!(
                    "kafka: sasl.mechanism {other} is not supported; expected PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512"
                )));
            }
        };
        Ok(match protocol.as_str() {
            "PLAINTEXT" => None,
            "SSL" => Some(AuthConfig::ssl(self.tls())),
            "SASL_PLAINTEXT" => Some(sasl),
            "SASL_SSL" => Some(sasl.with_tls(self.tls())),
            other => {
                return Err(Error::permanent(format!(
                    "kafka: security.protocol {other} is not supported; expected PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL"
                )));
            }
        })
    }

    fn tls(&self) -> TlsConfig {
        let mut tls = TlsConfig::new();
        if let Some(ca) = self.get("ssl.ca.location") {
            tls = tls.with_ca_cert(ca);
        }
        if let (Some(cert), Some(key)) = (
            self.get("ssl.certificate.location"),
            self.get("ssl.key.location"),
        ) {
            tls = tls.with_client_cert(cert, key);
        }
        tls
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
        let producer = self.producer.get_or_try_init(|| self.connect()).await?;
        let key = self
            .message_key
            .clone()
            .unwrap_or_else(|| Self::key_for(event));
        let (_, producer) = producer;
        producer
            .send(Record::new(self.topic.as_str(), payload).key(key))
            .await
            .map(|_| ())
            .map_err(|e| Error::retryable(format!("kafka: send to {} failed: {e}", self.topic)))
    }

    fn destination(&self) -> Destination {
        let protocol = self.get("security.protocol").unwrap_or("PLAINTEXT");
        Destination::Kafka {
            brokers: self.get("bootstrap.servers").unwrap_or_default().to_owned(),
            topic: self.topic.clone(),
            tls: protocol.eq_ignore_ascii_case("SSL") || protocol.eq_ignore_ascii_case("SASL_SSL"),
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
    let mut transport = KafkaTransport {
        topic: cfg.topic,
        properties: BTreeMap::new(),
        message_key: cfg.message_key,
        producer: OnceCell::new(),
    };
    for (name, value) in cfg.config {
        let value = match value {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        };
        transport.properties.insert(name, SecretString::from(value));
    }
    if transport.get("bootstrap.servers").is_none() {
        return Err(Error::config(
            origin,
            &format!("{key}.config.bootstrap.servers"),
            "is required",
        ));
    }
    Ok(transport)
}

#[cfg(test)]
mod tests {
    use super::*;
    use krafka::auth::SecurityProtocol;

    fn auth(protocol: &str, mechanism: &str) -> Result<Option<AuthConfig>> {
        KafkaTransport::new("b:9092", "t")
            .property("security.protocol", protocol)
            .property("sasl.mechanism", mechanism)
            .property("sasl.username", "u")
            .property("sasl.password", "p")
            .auth()
    }

    #[test]
    fn every_sasl_mechanism_composes_with_tls() {
        for mechanism in ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] {
            let config = auth("SASL_SSL", mechanism).unwrap().unwrap();
            assert_eq!(
                config.security_protocol(),
                &SecurityProtocol::SaslSsl,
                "{mechanism}"
            );
            let config = auth("sasl_plaintext", mechanism).unwrap().unwrap();
            assert_eq!(config.security_protocol(), &SecurityProtocol::SaslPlaintext);
        }
        assert!(auth("PLAINTEXT", "PLAIN").unwrap().is_none());
    }

    #[test]
    fn unsupported_settings_are_named() {
        let error = auth("SASL_SSL", "GSSAPI").unwrap_err().to_string();
        assert!(
            error.contains("GSSAPI") && error.contains("SCRAM-SHA-512"),
            "{error}"
        );
        let error = auth("QUIC", "PLAIN").unwrap_err().to_string();
        assert!(error.contains("QUIC"), "{error}");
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
