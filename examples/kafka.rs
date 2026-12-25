//! Produce lineage events to Kafka (feature `kafka`).
//!
//! ```sh
//! cargo run --example kafka --features kafka -- localhost:9092
//! ```
//!
//! The same from configuration, in `openlineage.yml`:
//!
//! ```yaml
//! transport:
//!   type: kafka
//!   topic: openlineage.events
//!   config:
//!     bootstrap.servers: localhost:9092
//!     acks: all
//! ```

use rustlineage::{Client, KafkaTransport};
use std::time::Duration;

#[tokio::main]
async fn main() -> rustlineage::Result<()> {
    let brokers = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "localhost:9092".into());
    let kafka = KafkaTransport::builder(brokers, "openlineage.events")
        .property("acks", "all")
        .build()?;
    let client = Client::builder().transport(kafka).build()?;

    client
        .run("streaming", "enrich_clicks")
        .start()
        .await?
        .complete()
        .await?;
    client.shutdown(Duration::from_secs(5)).await;
    Ok(())
}
