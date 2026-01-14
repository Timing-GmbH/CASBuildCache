//! Error types for the CAS Build Cache.
//!
//! This module defines the [`enum@Error`] enum which represents all possible errors
//! that can occur during cache operations. The [`Result`] type alias provides
//! convenient error handling throughout the crate.
//!
//! # Error Handling Strategy
//!
//! Most storage operations return `Result<T>` and propagate errors up to the
//! gRPC service layer, which converts them to appropriate gRPC status codes.
//!
//! # Example
//!
//! ```
//! use cas_build_cache::error::{Error, Result};
//!
//! fn process_id(hex: &str) -> Result<()> {
//!     if hex.len() != 64 {
//!         return Err(Error::InvalidCasId("wrong length".into()));
//!     }
//!     Ok(())
//! }
//! ```

use thiserror::Error;

/// Main error type for CAS Build Cache operations.
///
/// This enum captures all error conditions that can occur during cache
/// operations, from I/O failures to validation errors.
#[derive(Error, Debug)]
pub enum Error {
    /// An I/O operation failed.
    ///
    /// Typically occurs when reading/writing files in the file-based CAS store
    /// or when socket operations fail.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    /// A database operation failed.
    ///
    /// Occurs when SQLite operations fail, such as query execution errors,
    /// constraint violations, or database corruption.
    #[error("Database error: {0}")]
    Database(#[from] rusqlite::Error),

    /// Configuration is invalid or could not be loaded.
    ///
    /// Occurs when parsing TOML configuration files fails or when
    /// configuration values are out of valid ranges.
    #[error("Configuration error: {0}")]
    Config(String),

    /// A storage operation failed.
    ///
    /// General storage errors not covered by more specific variants,
    /// such as storage backend initialization failures.
    #[error("Storage error: {0}")]
    Storage(String),

    /// Content verification failed due to hash mismatch.
    ///
    /// Occurs when data retrieved from storage doesn't match its expected
    /// content hash, indicating possible data corruption.
    #[error("Hash mismatch: expected {expected}, got {actual}")]
    HashMismatch {
        /// The expected hash (from the CAS ID).
        expected: String,
        /// The actual computed hash of the data.
        actual: String,
    },

    /// A requested object was not found in storage.
    ///
    /// Occurs when attempting to retrieve a CAS entry or KV entry that
    /// doesn't exist.
    #[error("Object not found: {0}")]
    NotFound(String),

    /// A CAS ID could not be parsed or is invalid.
    ///
    /// Occurs when parsing CAS IDs from hex strings or byte arrays fails,
    /// typically due to incorrect length or invalid hex characters.
    #[error("Invalid CAS ID: {0}")]
    InvalidCasId(String),

    /// Serialization or deserialization failed.
    ///
    /// Occurs when encoding/decoding protobuf messages or internal
    /// data structures fails.
    #[error("Serialization error: {0}")]
    Serialization(String),

    /// A key already exists with a different value (strict mode only).
    ///
    /// In strict mode, the KV store rejects attempts to store a different
    /// value under an existing key. In lenient mode (default), this error
    /// is not returned; instead, the first value wins.
    #[error("Key conflict: key already exists with different value")]
    KeyConflict,

    /// A client request was malformed or invalid.
    ///
    /// Occurs when gRPC requests contain invalid data, such as empty
    /// required fields or malformed CAS IDs.
    #[error("Invalid request: {0}")]
    InvalidRequest(String),

    /// An unexpected internal error occurred.
    ///
    /// Catch-all for errors that don't fit other categories, such as
    /// unexpected state or programming errors.
    #[error("Internal error: {0}")]
    Internal(String),
}

/// Result type alias for CAS Build Cache operations.
///
/// This is the standard result type used throughout the crate. All fallible
/// operations return `Result<T>` where the error type is [`enum@Error`].
pub type Result<T> = std::result::Result<T, Error>;

impl From<toml::de::Error> for Error {
    fn from(e: toml::de::Error) -> Self {
        Error::Config(e.to_string())
    }
}

impl From<toml::ser::Error> for Error {
    fn from(e: toml::ser::Error) -> Self {
        Error::Config(e.to_string())
    }
}
