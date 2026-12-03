//! Where a transport sends events, as a value the application can check.

use std::fmt;
use std::path::PathBuf;

/// Where events go, as [`Client::destination`](crate::Client::destination) reports it. Holds no
/// credentials: URLs lose user info, query and fragment, and Kafka keeps only brokers and topic.
///
/// ```
/// use rustlineage::{Client, Destination};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let client = Client::builder().url("http://lineage.internal:5000").build()?;
/// assert!(client.destination().plaintext()); // http:// to a host that is not loopback
/// assert_eq!(client.destination().to_string(), "http://lineage.internal:5000/api/v1/lineage");
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Destination {
    /// An HTTP backend; the endpoint URL without credentials, query or fragment.
    Http {
        /// The endpoint URL.
        url: String,
    },
    /// A Kafka topic.
    Kafka {
        /// `bootstrap.servers` as configured.
        brokers: String,
        /// The topic.
        topic: String,
        /// Whether `security.protocol` is `SSL` or `SASL_SSL`.
        tls: bool,
    },
    /// A file, or the prefix of one file per event.
    File {
        /// The path.
        path: PathBuf,
    },
    /// Standard error, one JSON line per event.
    Console,
    /// Several destinations; see [`CompositeTransport`](crate::CompositeTransport).
    Composite(Vec<Destination>),
    /// Nothing is sent.
    Disabled,
    /// A transport of the application's own.
    Custom {
        /// Its type name.
        name: &'static str,
    },
}

impl Destination {
    /// Whether any part of it sends without TLS to a host that is not loopback (`localhost`,
    /// `127.0.0.0/8`, `::1`): an `http://` URL, or Kafka without `SSL`/`SASL_SSL`.
    pub fn plaintext(&self) -> bool {
        match self {
            Self::Http { url } => url::Url::parse(url)
                .is_ok_and(|u| u.scheme() == "http" && !u.host_str().is_some_and(is_loopback)),
            Self::Kafka { brokers, tls, .. } => {
                !tls && brokers
                    .split(',')
                    .map(str::trim)
                    .filter(|b| !b.is_empty())
                    .any(|broker| !is_loopback(broker_host(broker)))
            }
            Self::Composite(children) => children.iter().any(Self::plaintext),
            _ => false,
        }
    }
}

impl fmt::Display for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http { url } => f.write_str(url),
            Self::Kafka { brokers, topic, .. } => write!(f, "kafka topic {topic} at {brokers}"),
            Self::File { path } => write!(f, "file {}", path.display()),
            Self::Console => f.write_str("console (standard error)"),
            Self::Composite(children) => {
                f.write_str("composite of ")?;
                for (i, child) in children.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{child}")?;
                }
                Ok(())
            }
            Self::Disabled => f.write_str("disabled"),
            Self::Custom { name } => write!(f, "custom transport {name}"),
        }
    }
}

/// `localhost`, `127.0.0.0/8` or `::1` (brackets allowed).
pub(crate) fn is_loopback(host: &str) -> bool {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// The host of `host:port`, `[v6]:port` or a bare host.
fn broker_host(broker: &str) -> &str {
    if let Some(rest) = broker.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest);
    }
    match broker.rsplit_once(':') {
        Some((host, _)) if !host.contains(':') => host,
        _ => broker,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn http(url: &str) -> Destination {
        Destination::Http { url: url.into() }
    }

    fn kafka(brokers: &str, tls: bool) -> Destination {
        Destination::Kafka {
            brokers: brokers.into(),
            topic: "t".into(),
            tls,
        }
    }

    #[test]
    fn plaintext_means_unencrypted_to_a_remote_host() {
        assert!(http("http://lineage.internal:5000/api/v1/lineage").plaintext());
        for local in [
            "http://localhost:5000/",
            "http://LOCALHOST/",
            "http://127.0.0.1:5000/",
            "http://127.1.2.3/",
            "http://[::1]:5000/",
        ] {
            assert!(!http(local).plaintext(), "{local}");
        }
        assert!(!http("https://lineage.internal/").plaintext());
        assert!(kafka("kafka.internal:9092", false).plaintext());
        assert!(kafka("localhost:9092, kafka.internal:9092", false).plaintext());
        assert!(!kafka("localhost:9092,[::1]:9093,127.0.0.1", false).plaintext());
        assert!(!kafka("kafka.internal:9092", true).plaintext());
        assert!(!Destination::Console.plaintext());
    }

    #[test]
    fn a_composite_is_plaintext_when_any_child_is() {
        let both = Destination::Composite(vec![
            http("https://a/"),
            Destination::Composite(vec![http("http://b/")]),
        ]);
        assert!(both.plaintext());
        assert_eq!(
            both.to_string(),
            "composite of https://a/, composite of http://b/"
        );
    }
}
