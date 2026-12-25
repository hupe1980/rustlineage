//! Where events are kept: the [`Store`] trait, [`MemoryStore`] and [`JsonlStore`].

use async_trait::async_trait;
use std::collections::VecDeque;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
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

/// Durable storage for the event log: append events, replay them all in order.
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
///     async fn append(&self, events: &[StoredEvent]) -> std::io::Result<()> {
///         self.0.lock().unwrap().extend_from_slice(events);
///         Ok(())
///     }
///     async fn replay(&self, each: &mut (dyn FnMut(StoredEvent) + Send)) -> std::io::Result<()> {
///         self.0.lock().unwrap().iter().cloned().for_each(each);
///         Ok(())
///     }
/// }
/// ```
#[async_trait]
pub trait Store: Send + Sync + 'static {
    /// Keep `events`, all or none: an error means none was kept. Called with at least one event,
    /// one call at a time, in sequence order.
    async fn append(&self, events: &[StoredEvent]) -> io::Result<()>;
    /// Hand every kept event to `each`, in sequence order. Pass them on as they are read: the
    /// caller keeps only what it needs.
    async fn replay(&self, each: &mut (dyn FnMut(StoredEvent) + Send)) -> io::Result<()>;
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
    async fn append(&self, events: &[StoredEvent]) -> io::Result<()> {
        let mut kept = self.events.lock().unwrap_or_else(|e| e.into_inner());
        for event in events {
            if kept.len() == self.capacity {
                kept.pop_front();
            }
            kept.push_back(event.clone());
        }
        Ok(())
    }

    async fn replay(&self, each: &mut (dyn FnMut(StoredEvent) + Send)) -> io::Result<()> {
        let events = self.events.lock().unwrap_or_else(|e| e.into_inner());
        events.iter().cloned().for_each(each);
        Ok(())
    }
}

/// How far [`JsonlStore`] pushes events before ingest answers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Durability {
    /// Handed to the operating system: survives the process crashing, not the machine.
    #[default]
    Write,
    /// Synced to disk (`fdatasync`): survives power loss, costs a disk flush per event or batch.
    Sync,
}

/// The event log as a file of OpenLineage events, one JSON per line.
///
/// The format is the client's [`FileTransport`](crate::FileTransport) output, so a file written
/// by a producer can be served as is. One process owns the file: a second one is refused. An
/// append that fails, on a full disk for instance, is taken back, and a last line cut short by a
/// crash is truncated, with a warning, when the store is replayed.
///
/// ```no_run
/// use rustlineage::server::{Durability, JsonlStore};
/// let store = JsonlStore::open("lineage.jsonl")?.durability(Durability::Sync);
/// # Ok::<(), std::io::Error>(())
/// ```
#[derive(Debug)]
pub struct JsonlStore {
    path: PathBuf,
    log: Arc<Mutex<Log<File>>>,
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
        let len = file.metadata()?.len();
        Ok(Self {
            path,
            log: Arc::new(Mutex::new(Log {
                file,
                len: Some(len),
            })),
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

/// What [`Log`] needs of a file; tests fail each step.
trait LogFile: Write {
    fn sync(&mut self) -> io::Result<()>;
    fn truncate(&mut self, len: u64) -> io::Result<()>;
}

impl LogFile for File {
    fn sync(&mut self) -> io::Result<()> {
        self.sync_data()
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.set_len(len)
    }
}

/// An append-only file that only ever grows by whole appends.
#[derive(Debug)]
struct Log<F> {
    file: F,
    /// Bytes of acknowledged events; `None` when a failed append could not be taken back.
    len: Option<u64>,
}

impl<F: LogFile> Log<F> {
    fn append(&mut self, lines: &[u8], sync: bool) -> io::Result<()> {
        let Some(len) = self.len else {
            return Err(io::Error::other(
                "an earlier write failed and could not be undone; restart to recover the file",
            ));
        };
        let written = self
            .file
            .write_all(lines)
            .and_then(|()| if sync { self.file.sync() } else { Ok(()) });
        self.len = match &written {
            Ok(()) => Some(len + lines.len() as u64),
            Err(_) => self.file.truncate(len).is_ok().then_some(len),
        };
        written
    }
}

/// Events read ahead of the index while replaying: chunks in flight, and events per chunk.
const REPLAY_CHUNKS: usize = 4;
const REPLAY_CHUNK: usize = 256;

#[async_trait]
impl Store for JsonlStore {
    async fn append(&self, events: &[StoredEvent]) -> io::Result<()> {
        let log = Arc::clone(&self.log);
        let mut lines = Vec::with_capacity(events.iter().map(|e| e.json.len() + 1).sum());
        for event in events {
            lines.extend_from_slice(event.json.as_bytes());
            lines.push(b'\n');
        }
        let sync = self.durability == Durability::Sync;
        blocking(move || {
            let mut log = log.lock().unwrap_or_else(|e| e.into_inner());
            log.append(&lines, sync)
        })
        .await
    }

    async fn replay(&self, each: &mut (dyn FnMut(StoredEvent) + Send)) -> io::Result<()> {
        let log = Arc::clone(&self.log);
        let path = self.path.display().to_string();
        let (chunks, mut read) = tokio::sync::mpsc::channel(REPLAY_CHUNKS);
        let reader = tokio::spawn(blocking(move || {
            let mut log = log.lock().unwrap_or_else(|e| e.into_inner());
            read_log(&mut log, &path, &chunks)
        }));
        while let Some(chunk) = read.recv().await {
            let chunk: Vec<StoredEvent> = chunk;
            chunk.into_iter().for_each(&mut *each);
        }
        reader.await.map_err(io::Error::other)?
    }
}

/// Send every event in the file, in chunks, and leave the file ending in a line break.
fn read_log(
    log: &mut Log<File>,
    path: &str,
    chunks: &tokio::sync::mpsc::Sender<Vec<StoredEvent>>,
) -> io::Result<()> {
    log.file.seek(SeekFrom::Start(0))?;
    let mut reader = BufReader::with_capacity(1 << 16, Read::by_ref(&mut log.file));
    let mut chunk = Vec::with_capacity(REPLAY_CHUNK);
    let (mut line, mut len, mut number, mut seq) = (Vec::new(), 0_u64, 0_u64, 0_u64);
    let mut unterminated = false;
    loop {
        line.clear();
        let read = reader.read_until(b'\n', &mut line)?;
        if read == 0 {
            break;
        }
        number += 1;
        if line.last() != Some(&b'\n') {
            // A whole document only lacks its line break; anything else was cut short by a crash.
            if serde_json::from_slice::<serde::de::IgnoredAny>(&line).is_err() {
                tracing::warn!(%path, bytes = read, "truncated an unfinished last line");
                break;
            }
            unterminated = true;
        }
        len += read as u64;
        let text = line.trim_ascii();
        if text.is_empty() {
            continue;
        }
        let Ok(json) = std::str::from_utf8(text) else {
            tracing::warn!(%path, line = number, "skipped a line that is not UTF-8");
            continue;
        };
        seq += 1;
        chunk.push(StoredEvent::new(seq, json));
        if chunk.len() == REPLAY_CHUNK {
            let full = std::mem::replace(&mut chunk, Vec::with_capacity(REPLAY_CHUNK));
            if chunks.blocking_send(full).is_err() {
                return Ok(()); // the replay was dropped
            }
        }
    }
    let _ = chunks.blocking_send(chunk);
    log.file.set_len(len)?;
    log.len = Some(len);
    if unterminated {
        log.append(b"\n", false)?;
    }
    Ok(())
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(io::Error::other)?
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A disk that fails on demand.
    #[derive(Default)]
    struct Disk {
        bytes: Vec<u8>,
        room: Option<usize>,
        sync_fails: bool,
        truncate_fails: bool,
    }

    impl Write for Disk {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let n = buf.len().min(self.room.unwrap_or(usize::MAX));
            if n == 0 {
                return Err(io::ErrorKind::StorageFull.into());
            }
            self.room = self.room.map(|room| room - n);
            self.bytes.extend_from_slice(&buf[..n]);
            Ok(n)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl LogFile for Disk {
        fn sync(&mut self) -> io::Result<()> {
            if self.sync_fails {
                return Err(io::ErrorKind::Other.into());
            }
            Ok(())
        }

        fn truncate(&mut self, len: u64) -> io::Result<()> {
            if self.truncate_fails {
                return Err(io::ErrorKind::Other.into());
            }
            self.bytes.truncate(len as usize);
            Ok(())
        }
    }

    fn log() -> Log<Disk> {
        let mut log = Log {
            file: Disk::default(),
            len: Some(0),
        };
        log.append(b"one\n", true).unwrap();
        log
    }

    #[test]
    fn a_partial_write_is_taken_back() {
        let mut log = log();
        log.file.room = Some(2);
        assert!(log.append(b"two\n", false).is_err());
        log.file.room = None;
        log.append(b"three\n", false).unwrap();
        assert_eq!(log.file.bytes, b"one\nthree\n");
    }

    #[test]
    fn an_unsynced_write_is_taken_back() {
        let mut log = log();
        log.file.sync_fails = true;
        assert!(log.append(b"two\n", true).is_err());
        assert_eq!(log.file.bytes, b"one\n");
    }

    #[test]
    fn a_write_that_cannot_be_taken_back_stops_the_store() {
        let mut log = log();
        (log.file.room, log.file.truncate_fails) = (Some(2), true);
        assert!(log.append(b"two\n", false).is_err());
        log.file.room = None;
        let error = log.append(b"three\n", false).unwrap_err().to_string();
        assert!(error.contains("restart"), "{error}");
        assert_eq!(log.file.bytes, b"one\ntw");
    }
}
