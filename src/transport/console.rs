//! Console transport: one JSON line per event on standard error.

use crate::{Destination, Event, Result, Transport};
use std::io::Write;

/// Writes each event as one JSON line to standard error, like the Python and Java clients' console
/// transports, so a program's standard output stays its own. The default when nothing is
/// configured. For standard output, use [`FileTransport::append("/dev/stdout")`](crate::FileTransport).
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
        std::io::stderr().lock().write_all(&line)?;
        Ok(())
    }

    fn destination(&self) -> Destination {
        Destination::Console
    }
}
