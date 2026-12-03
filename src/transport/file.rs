//! File transport: JSON lines in one file, or one file per event.

use crate::config;
use crate::{Destination, Event, Result, Transport};
use serde::Deserialize;
use std::path::PathBuf;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

/// Writes events to files, like the Python client's file transport.
///
/// ```
/// use rustlineage::FileTransport;
/// let lines = FileTransport::append("lineage.jsonl");     // one JSON line per event
/// let files = FileTransport::per_event("lineage/event");   // lineage/event-20261202-101112.123456.json
/// ```
#[derive(Debug)]
pub struct FileTransport {
    path: PathBuf,
    append: bool,
    lock: Mutex<()>,
}

impl FileTransport {
    /// Append each event as one JSON line to `path`.
    pub fn append(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            append: true,
            lock: Mutex::new(()),
        }
    }

    /// Write each event to its own file `{path}-{YYYYmmdd-HHMMSS.ffffff}.json` (UTC, microseconds).
    pub fn per_event(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            append: false,
            lock: Mutex::new(()),
        }
    }
}

#[async_trait::async_trait]
impl Transport for FileTransport {
    async fn send(&self, event: &Event) -> Result<()> {
        let mut line = super::to_json(event)?;
        let _order = self.lock.lock().await;
        let mut options = tokio::fs::OpenOptions::new();
        let path = if self.append {
            line.push(b'\n');
            options.create(true).append(true);
            self.path.clone()
        } else {
            options.create_new(true).write(true);
            let stamp = jiff::Timestamp::now().strftime("%Y%m%d-%H%M%S.%6f");
            let mut name = self.path.clone().into_os_string();
            name.push(format!("-{stamp}.json"));
            name.into()
        };
        let mut file = options.open(&path).await?;
        file.write_all(&line).await?;
        file.flush().await?;
        Ok(())
    }

    fn destination(&self) -> Destination {
        Destination::File {
            path: self.path.clone(),
        }
    }
}

#[derive(Deserialize)]
struct FileConfig {
    log_file_path: String,
    #[serde(default)]
    append: Option<bool>,
}

pub(crate) fn from_config(
    value: &serde_json::Value,
    origin: &str,
    key: &str,
) -> Result<FileTransport> {
    let cfg: FileConfig = config::parse(value, origin, key)?;
    Ok(if cfg.append.unwrap_or(false) {
        FileTransport::append(cfg.log_file_path)
    } else {
        FileTransport::per_event(cfg.log_file_path)
    })
}
