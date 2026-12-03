//! Error types for `rodedb`.

use std::fmt;
use std::io;

/// Result alias using [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// Errors returned by `rodedb` storage, recovery, and engine operations.
#[derive(Debug)]
pub enum Error {
    /// Underlying storage or filesystem I/O failure.
    Io(io::Error),
    /// On-disk checksum, magic, page-ID, or framing corruption detected.
    Corruption(String),
    /// Key exceeded the maximum allowed inline key size.
    KeyTooLarge { len: usize, max: usize },
    /// Value exceeded the maximum supported value size.
    ValueTooLarge { len: usize, max: usize },
    /// Engine is closed or has entered a halted state after a fatal I/O error.
    Closed,
    /// Invalid configuration or argument.
    InvalidConfig(String),
    /// Optimistic concurrency conflict (Serializable Snapshot Isolation retryable).
    Conflict(String),
    /// Schema definition, type mismatch, or missing table/column/index error.
    Schema(String),
    /// Unique index or primary key constraint violation.
    UniqueViolation {
        table: String,
        index: String,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::Corruption(msg) => write!(f, "storage corruption: {msg}"),
            Error::KeyTooLarge { len, max } => {
                write!(f, "key length {len} exceeds maximum {max} bytes")
            }
            Error::ValueTooLarge { len, max } => {
                write!(f, "value length {len} exceeds maximum {max} bytes")
            }
            Error::Closed => write!(f, "engine is closed"),
            Error::InvalidConfig(msg) => write!(f, "invalid config: {msg}"),
            Error::Conflict(msg) => write!(f, "transaction conflict: {msg}"),
            Error::Schema(msg) => write!(f, "schema error: {msg}"),
            Error::UniqueViolation { table, index } => {
                write!(f, "unique constraint violation on {table}.{index}")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}
