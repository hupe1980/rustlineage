//! Where events go. A transport sends one event; retries, validation and queueing are the
//! client's job, so a custom transport is a single method:
//!
//! ```
//! use rustlineage::{Event, Result, Transport, async_trait};
//!
//! #[derive(Debug)]
//! struct Stdout;
//!
//! #[async_trait]
//! impl Transport for Stdout {
//!     async fn send(&self, event: &Event) -> Result<()> {
//!         println!("{}", serde_json::to_string(event).expect("events serialise"));
//!         Ok(())
//!     }
//! }
//! ```
//!
//! Return [`Error::retryable`](crate::Error::retryable) for failures worth retrying.

mod auth;
mod composite;
mod console;
mod destination;
mod file;
mod http;
#[cfg(feature = "kafka")]
mod kafka;

pub use composite::CompositeTransport;
pub use console::ConsoleTransport;
pub use destination::Destination;
pub(crate) use destination::is_loopback;
pub use file::FileTransport;
pub use http::{HttpTransport, HttpTransportBuilder};
#[cfg(feature = "kafka")]
pub use kafka::{KafkaTransport, KafkaTransportBuilder};

pub(crate) use composite::from_config as composite_from_config;
pub(crate) use file::from_config as file_from_config;
pub(crate) use http::{RetryConfig, from_config as http_from_config};
#[cfg(feature = "kafka")]
pub(crate) use kafka::from_config as kafka_from_config;

use crate::{Event, Result};

/// Sends events somewhere.
///
/// ```
/// use rustlineage::{Error, Event, Result, Transport, async_trait};
///
/// #[derive(Debug)]
/// struct Webhook(String);
///
/// #[async_trait]
/// impl Transport for Webhook {
///     async fn send(&self, event: &Event) -> Result<()> {
///         // Return Error::retryable(…) for failures worth another try.
///         Err(Error::permanent(format!("{} is not implemented", self.0)))
///     }
/// }
/// # fn main() -> rustlineage::Result<()> {
/// let client = rustlineage::Client::builder().transport(Webhook("demo".into())).build()?;
/// # Ok(()) }
/// ```
#[async_trait::async_trait]
pub trait Transport: Send + Sync + std::fmt::Debug {
    /// Deliver one event; return when the destination accepted it.
    async fn send(&self, event: &Event) -> Result<()>;

    /// Where it sends, for [`Client::destination`](crate::Client::destination). The default
    /// names the type; override it when the application checks destinations.
    fn destination(&self) -> Destination {
        Destination::Custom {
            name: std::any::type_name::<Self>(),
        }
    }
}

/// Discards everything; used when lineage is disabled.
#[derive(Debug)]
pub(crate) struct Disabled;

#[async_trait::async_trait]
impl Transport for Disabled {
    async fn send(&self, _event: &Event) -> Result<()> {
        Ok(())
    }

    fn destination(&self) -> Destination {
        Destination::Disabled
    }
}

/// Upper bound for one serialised event (large column-lineage facets are legitimate).
pub(crate) const MAX_PAYLOAD: usize = 8 * 1024 * 1024;

/// `event` as JSON, refused when larger than [`MAX_PAYLOAD`].
pub(crate) fn to_json(event: &Event) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(event).expect("events always serialise");
    if bytes.len() > MAX_PAYLOAD {
        return Err(crate::Error::PayloadTooLarge {
            size: bytes.len(),
            limit: MAX_PAYLOAD,
        });
    }
    Ok(bytes)
}
