//! Console transport: one JSON line per event on standard output.

use crate::{Event, Result, Transport};
use std::io::Write;

/// Writes each event as one JSON line to standard output — pipe it into `jq`. The default when
/// nothing is configured.
///
/// ```
/// # fn main() -> rustlineage::Result<()> {
/// let client = rustlineage::Client::builder().transport(rustlineage::ConsoleTransport::new()).build()?;
/// # Ok(()) }
/// ```
#[derive(Debug, Default)]
pub struct ConsoleTransport(());

impl ConsoleTransport {
    /// The console transport.
    pub fn new() -> Self {
        Self(())
    }
}

#[async_trait::async_trait]
impl Transport for ConsoleTransport {
    async fn send(&self, event: &Event) -> Result<()> {
        let mut line = super::to_json(event)?;
        line.push(b'\n');
        std::io::stdout().lock().write_all(&line)?;
        Ok(())
    }
}
