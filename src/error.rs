//! The client's one error type.

use crate::Problems;
use std::fmt;
use std::time::Duration;

/// Everything the client can report. Each variant says what went wrong and, where it helps, what
/// to do next. Errors never contain credentials.
///
/// ```
/// # async fn send(client: rustlineage::Client, event: rustlineage::RunEvent) {
/// use rustlineage::Error;
///
/// match client.emit(event).await {
///     Ok(()) => {}
///     Err(Error::Validation(problems)) => eprintln!("fix the event: {problems}"),
///     Err(Error::Http { status, body, .. }) => eprintln!("backend said {status}: {body}"),
///     Err(other) => eprintln!("lineage not delivered: {other}"),
/// }
/// # }
/// ```
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The configuration is unusable.
    #[error("configuration error in {origin} at `{key}`: {message}")]
    Config {
        /// Where the configuration came from: a file path or an environment variable.
        origin: String,
        /// The offending key, e.g. `transport.timeout`.
        key: String,
        /// What is wrong and how to fix it.
        message: String,
    },
    /// The event is not valid OpenLineage; it was not sent.
    #[error("event not sent: {0}")]
    Validation(#[from] Problems),
    /// The backend answered with a non-success status.
    #[error("lineage backend answered HTTP {status}{}", body_suffix(.body))]
    Http {
        /// The HTTP status code.
        status: u16,
        /// At most 4 KiB of the response body, control characters escaped.
        body: String,
        /// Whether the status is worth retrying.
        retryable: bool,
        /// The backend's `Retry-After`, if it sent one.
        retry_after: Option<Duration>,
    },
    /// A transport failed for another reason (connection refused, broker unavailable, …).
    #[error("{message}")]
    Transport {
        /// What failed.
        message: String,
        /// Whether trying again may succeed.
        retryable: bool,
        /// How long to wait before trying again, if known.
        retry_after: Option<Duration>,
    },
    /// The serialised event is larger than the transport accepts.
    #[error("event of {size} bytes exceeds the {limit}-byte payload limit")]
    PayloadTooLarge {
        /// Size of the serialised event.
        size: usize,
        /// The transport's limit.
        limit: usize,
    },
    /// The emit did not finish within the retry policy's `max_elapsed`.
    #[error("emit gave up after {0:?} (retry policy `max_elapsed`)")]
    Timeout(Duration),
    /// Reading or writing a file failed.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// The `spawn_emit` queue is full; the event was dropped and counted.
    #[error("the delivery queue is full; event dropped (raise `queue_capacity` or emit less)")]
    QueueFull,
    /// The client was shut down; nothing more is accepted.
    #[error("the client is shut down")]
    Closed,
    /// `spawn_emit` was called outside a Tokio runtime.
    #[error("spawn_emit needs a Tokio runtime; call it from async code or use `emit`")]
    NoRuntime,
    /// No transport of a composite accepted the event.
    #[error("{}", CompositeMessage(.0))]
    Composite(Vec<(String, Error)>),
}

impl Error {
    /// A transport failure that may succeed if tried again (for custom transports).
    pub fn retryable(message: impl Into<String>) -> Self {
        Self::Transport {
            message: message.into(),
            retryable: true,
            retry_after: None,
        }
    }

    /// A transport failure that will not succeed if tried again (for custom transports).
    pub fn permanent(message: impl Into<String>) -> Self {
        Self::Transport {
            message: message.into(),
            retryable: false,
            retry_after: None,
        }
    }

    /// Whether the client's retry policy should try again.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Http { retryable, .. } | Self::Transport { retryable, .. } => *retryable,
            // Nothing was delivered: worth another try when every child may recover.
            Self::Composite(errors) => {
                !errors.is_empty() && errors.iter().all(|(_, e)| e.is_retryable())
            }
            _ => false,
        }
    }

    /// How long the backend asked us to wait, if it did.
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Http { retry_after, .. } | Self::Transport { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    pub(crate) fn config(origin: &str, key: &str, message: impl Into<String>) -> Self {
        Self::Config {
            origin: origin.into(),
            key: key.into(),
            message: message.into(),
        }
    }
}

/// `Result` with this crate's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

fn body_suffix(body: &str) -> String {
    if body.is_empty() {
        String::new()
    } else {
        format!(": {body}")
    }
}

struct CompositeMessage<'a>(&'a [(String, Error)]);

impl fmt::Display for CompositeMessage<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("no transport accepted the event")?;
        for (name, error) in self.0 {
            write!(f, "; {name}: {error}")?;
        }
        Ok(())
    }
}

/// Maximum bytes of a backend response kept in an error.
pub(crate) const MAX_EXCERPT: usize = 4 * 1024;

/// At most [`MAX_EXCERPT`] bytes of `body` as text, control characters escaped, every occurrence
/// of a `secret` replaced by `***`.
pub(crate) fn excerpt(body: &[u8], secrets: &[&str]) -> String {
    let cut = &body[..body.len().min(MAX_EXCERPT)];
    let mut text = String::from_utf8_lossy(cut).into_owned();
    for secret in secrets.iter().filter(|s| !s.is_empty()) {
        text = text.replace(secret, "***");
    }
    let mut out = String::with_capacity(text.len());
    for c in text.trim().chars() {
        if c.is_control() {
            out.extend(c.escape_default())
        } else {
            out.push(c)
        }
    }
    if body.len() > MAX_EXCERPT {
        out.push('…');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excerpt_caps_escapes_and_redacts() {
        let mut body = b"denied for s3cr3t \x1b[31m\n".to_vec();
        body.extend(std::iter::repeat_n(b'x', 10_000));
        let text = excerpt(&body, &["s3cr3t"]);
        assert!(!text.contains("s3cr3t") && !text.contains('\x1b') && !text.contains('\n'));
        assert!(text.contains("\\u{1b}") && text.ends_with('…'));
        assert!(text.len() < MAX_EXCERPT + 64);
    }

    #[test]
    fn composite_names_every_child() {
        let e = Error::Composite(vec![
            ("http".into(), Error::permanent("refused")),
            ("file".into(), Error::Closed),
        ]);
        assert_eq!(
            e.to_string(),
            "no transport accepted the event; http: refused; file: the client is shut down"
        );
    }
}
