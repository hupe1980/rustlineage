//! Where events are kept: the [`Store`] trait, [`MemoryStore`] and [`JsonlStore`].

use async_trait::async_trait;
use std::collections::VecDeque;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// One ingested event: its sequence number and the producer's JSON, unchanged.
///
/// ```
/// use rustlineage::server::StoredEvent;
/// let event = StoredEvent::new(1, r#"{"eventType":"START"}"#);
/// assert_eq!((event.seq, &*event.json), (1, r#"{"eventType":"START"}"#));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEvent {
    /// Position in the log, from 1, strictly increasing.
    pub seq: u64,
    /// The event as the producer sent it, on one line.
    pub json: Arc<str>,
}

impl StoredEvent {
    /// An event at `seq`.
    pub fn new(seq: u64, json: impl Into<Arc<str>>) -> Self {
        Self {
            seq,
            json: json.into(),
        }
    }
}

/// Durable storage for the event log: append one event, replay them all in order.
///
/// Everything the server shows is rebuilt from [`replay`](Store::replay) at start, so a store needs
/// no schema beyond a sequence number and the JSON. A table `(seq bigint primary key, json text)`
/// is enough.
///
/// ```
/// use rustlineage::server::{Store, StoredEvent};
/// use std::sync::Mutex;
///
/// #[derive(Default)]
/// struct VecStore(Mutex<Vec<StoredEvent>>);
///
/// #[rustlineage::server::async_trait]
/// impl Store for VecStore {
///     async fn append(&self, event: &StoredEvent) -> std::io::Result<()> {
///         self.0.lock().unwrap().push(event.clone());
///         Ok(())
///     }
///     async fn replay(&self) -> std::io::Result<Vec<StoredEvent>> {
///         Ok(self.0.lock().unwrap().clone())
///     }
/// }
/// ```
#[async_trait]
pub trait Store: Send + Sync + 'static {
    /// Keep `event`. Called one at a time, in sequence order; an error means it was not kept.
    async fn append(&self, event: &StoredEvent) -> io::Result<()>;
    /// Every kept event, in sequence order.
    async fn replay(&self) -> io::Result<Vec<StoredEvent>>;
}

/// The default memory store capacity.
pub const DEFAULT_MEMORY_CAPACITY: usize = 100_000;

/// Keeps the newest events in memory; the oldest are dropped past the capacity.
///
/// ```
/// use rustlineage::server::MemoryStore;
/// let store = MemoryStore::with_capacity(1_000);
/// ```
#[derive(Debug)]
pub struct MemoryStore {
    events: Mutex<VecDeque<StoredEvent>>,
    capacity: usize,
}

impl MemoryStore {
    /// A store of [`DEFAULT_MEMORY_CAPACITY`] events.
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_MEMORY_CAPACITY)
    }

    /// A store of at most `capacity` events (at least one).
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            events: Mutex::default(),
            capacity: capacity.max(1),
        }
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Store for MemoryStore {
    async fn append(&self, event: &StoredEvent) -> io::Result<()> {
        let mut events = self.events.lock().unwrap_or_else(|e| e.into_inner());
        if events.len() == self.capacity {
            events.pop_front();
        }
        events.push_back(event.clone());
        Ok(())
    }

    async fn replay(&self) -> io::Result<Vec<StoredEvent>> {
        let events = self.events.lock().unwrap_or_else(|e| e.into_inner());
        Ok(events.iter().cloned().collect())
    }
}

/// How far [`JsonlStore`] pushes each event before ingest answers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Durability {
    /// Handed to the operating system: survives the process crashing, not the machine.
    #[default]
    Write,
    /// Synced to disk (`fdatasync`): survives power loss, costs a disk flush per event.
    Sync,
}

/// The event log as a file of OpenLineage events, one JSON per line.
///
/// The format is the client's [`FileTransport`](crate::FileTransport) output, so a file written
/// by a producer can be served as is. One process owns the file: a second one is refused. A last
/// line cut short by a crash is truncated, with a warning, when the store is replayed.
///
/// ```no_run
/// use rustlineage::server::{Durability, JsonlStore};
/// let store = JsonlStore::open("lineage.jsonl")?.durability(Durability::Sync);
/// # Ok::<(), std::io::Error>(())
/// ```
#[derive(Debug)]
pub struct JsonlStore {
    path: PathBuf,
    file: Arc<Mutex<File>>,
    durability: Durability,
}

impl JsonlStore {
    /// Open or create `path`, and any missing parent directories, and lock it for this process.
    ///
    /// # Errors
    ///
    /// The file cannot be opened, or another process holds it.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(&path)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!("{} is in use by another process", path.display()),
                ));
            }
            Err(TryLockError::Error(error)) => return Err(error),
        }
        Ok(Self {
            path,
            file: Arc::new(Mutex::new(file)),
            durability: Durability::default(),
        })
    }

    /// Set how far each append is pushed (default [`Durability::Write`]).
    pub fn durability(mut self, durability: Durability) -> Self {
        self.durability = durability;
        self
    }

    /// The file.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[async_trait]
impl Store for JsonlStore {
    async fn append(&self, event: &StoredEvent) -> io::Result<()> {
        let file = Arc::clone(&self.file);
        let mut line = Vec::with_capacity(event.json.len() + 1);
        line.extend_from_slice(event.json.as_bytes());
        line.push(b'\n');
        let sync = self.durability == Durability::Sync;
        blocking(move || {
            let mut file = file.lock().unwrap_or_else(|e| e.into_inner());
            file.write_all(&line)?;
            if sync {
                file.sync_data()?;
            }
            Ok(())
        })
        .await
    }

    async fn replay(&self) -> io::Result<Vec<StoredEvent>> {
        let file = Arc::clone(&self.file);
        let path = self.path.clone();
        let (events, torn, skipped) = blocking(move || {
            let file = file.lock().unwrap_or_else(|e| e.into_inner());
            let bytes = std::fs::read(&path)?;
            let complete = bytes.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
            if complete < bytes.len() {
                file.set_len(complete as u64)?;
            }
            let mut events = Vec::new();
            let mut skipped = Vec::new();
            for (number, line) in bytes[..complete].split(|&b| b == b'\n').enumerate() {
                let line = line.trim_ascii();
                if line.is_empty() {
                    continue;
                }
                match std::str::from_utf8(line) {
                    Ok(json) => events.push(StoredEvent::new(events.len() as u64 + 1, json)),
                    Err(_) => skipped.push(number + 1),
                }
            }
            Ok((events, bytes.len() - complete, skipped))
        })
        .await?;
        let path = self.path.display();
        if torn > 0 {
            tracing::warn!(%path, bytes = torn, "truncated an unfinished last line");
        }
        for line in skipped {
            tracing::warn!(%path, line, "skipped a line that is not UTF-8");
        }
        Ok(events)
    }
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(io::Error::other)?
}
