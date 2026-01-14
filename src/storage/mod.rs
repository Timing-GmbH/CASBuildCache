//! Storage backends for the CAS Build Cache.
//!
//! This module defines the storage traits and implementations for both
//! the Key-Value store (action cache) and the CAS (content-addressable storage).
//!
//! # Storage Architecture
//!
//! The cache uses two complementary storage systems:
//!
//! - **CAS (Content-Addressable Storage)**: Stores build artifacts keyed by their
//!   content hash. Entries are immutable once created and can be safely shared
//!   across builds.
//!
//! - **KV (Key-Value) Store**: Stores action cache entries that map build action
//!   keys to their cached outputs. The key typically encodes the action inputs,
//!   and the value contains references to CAS entries.
//!
//! # Available Backends
//!
//! - [`memory`]: In-memory storage for testing and ephemeral caching
//! - [`cas_file`]: File-based CAS with SQLite metadata (recommended for production)
//! - [`cas_sqlite`]: SQLite-based CAS storage
//! - [`kv_sqlite`]: SQLite-based KV storage

pub mod cas_file;
pub mod cas_sqlite;
pub mod kv_sqlite;
pub mod memory;

use crate::error::Result;
use crate::hash::CasId;
use async_trait::async_trait;
use std::collections::HashMap;

/// Helper function to get the current Unix timestamp.
/// Used consistently across all storage backends.
#[inline]
pub fn now_timestamp() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Metadata about a stored CAS entry.
///
/// Contains information about a content-addressable storage entry including
/// its identifier, size, type, and access timestamps. Used for cache management
/// operations such as listing entries and eviction decisions.
#[derive(Debug, Clone)]
pub struct CasEntryMetadata {
    /// The CAS ID of the entry
    pub id: CasId,
    /// Size of the blob data in bytes
    pub size: u64,
    /// Whether this is an object (true) or blob (false)
    pub is_object: bool,
    /// Number of references (0 for blobs)
    pub num_references: usize,
    /// Creation timestamp (Unix timestamp)
    pub created_at: i64,
    /// Last access timestamp (Unix timestamp)
    pub last_accessed: i64,
    /// Optional project/user tag for batch operations
    pub tag: Option<String>,
}

/// Metadata about a stored KV entry.
///
/// Contains information about a key-value storage entry including its key,
/// size, and access timestamps. Used for cache management operations such
/// as listing entries and eviction decisions.
#[derive(Debug, Clone)]
pub struct KvEntryMetadata {
    /// The key
    pub key: Vec<u8>,
    /// Size of the value in bytes
    pub size: u64,
    /// Creation timestamp (Unix timestamp)
    pub created_at: i64,
    /// Last access timestamp (Unix timestamp)
    pub last_accessed: i64,
    /// Optional project/user tag for batch operations
    pub tag: Option<String>,
}

/// A stored CAS object with its data and references.
///
/// CAS objects consist of blob data plus references to other CAS entries.
/// This allows representing complex artifacts that depend on other cached
/// content, such as compiled object files that reference header files.
///
/// The hash of a CAS object includes both the data and the references,
/// ensuring that objects with different dependencies have different IDs.
#[derive(Debug, Clone)]
pub struct CasObject {
    /// The blob data
    pub data: Vec<u8>,
    /// References to other CAS objects
    pub references: Vec<CasId>,
}

/// A stored KV value containing named entries.
///
/// The value associated with an action cache key is a map of named entries,
/// where each entry contains binary data. This structure allows a single
/// cached action to produce multiple outputs (e.g., object file, diagnostics,
/// dependency information).
#[derive(Debug, Clone)]
pub struct KvValue {
    /// Map of entry names to their byte values
    pub entries: HashMap<String, Vec<u8>>,
}

/// Result of a put operation, indicating whether the entry was newly created.
///
/// This enum is returned by storage operations to indicate whether the stored
/// entry was new or already existed. For CAS operations, existing entries are
/// expected (same content produces same ID). For KV operations, this can help
/// detect redundant writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutResult {
    /// New entry was created
    Created,
    /// Entry already existed with same content
    AlreadyExists,
}

/// Trait for CAS (Content-Addressable Storage) backends.
///
/// This trait defines the interface for storing and retrieving content-addressed
/// data. Implementations must be thread-safe (`Send + Sync`) and support
/// concurrent access.
///
/// # Content Addressing
///
/// All data stored through this interface is addressed by its content hash
/// (see [`CasId`]). Storing the same content multiple times will return the
/// same ID without creating duplicate storage.
///
/// # Implementors
///
/// - [`cas_file::FileCasStore`]: File-based storage with SQLite metadata
/// - [`cas_sqlite::SqliteCasStore`]: Full SQLite storage
/// - [`memory::MemoryCasStore`]: In-memory storage for testing
#[async_trait]
pub trait CasStore: Send + Sync {
    /// Saves raw blob data to the CAS and returns its content-addressed ID.
    ///
    /// # Arguments
    ///
    /// * `data` - The raw bytes to store
    /// * `tag` - Optional tag for grouping related entries (e.g., project name)
    ///
    /// # Returns
    ///
    /// A tuple of `(CasId, PutResult)` where the `CasId` is the content-addressed
    /// identifier and `PutResult` indicates whether the entry was newly created
    /// or already existed.
    ///
    /// # Errors
    ///
    /// Returns an error if the storage operation fails (e.g., I/O error, database error).
    async fn save_blob(&self, data: &[u8], tag: Option<&str>) -> Result<(CasId, PutResult)>;

    /// Saves blob data from a file to the CAS.
    ///
    /// This is more efficient than [`save_blob`](Self::save_blob) for large files
    /// as it can avoid loading the entire file into memory.
    ///
    /// # Arguments
    ///
    /// * `path` - Path to the file containing the blob data
    /// * `tag` - Optional tag for grouping related entries
    ///
    /// # Returns
    ///
    /// A tuple of `(CasId, PutResult)` indicating the content ID and creation status.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be read or the storage operation fails.
    async fn save_blob_from_file(
        &self,
        path: &std::path::Path,
        tag: Option<&str>,
    ) -> Result<(CasId, PutResult)>;

    /// Loads blob data by its CAS ID.
    ///
    /// # Arguments
    ///
    /// * `id` - The content-addressed identifier of the blob
    ///
    /// # Returns
    ///
    /// `Ok(Some(data))` if the blob exists, `Ok(None)` if not found.
    ///
    /// # Errors
    ///
    /// Returns an error if the storage operation fails.
    async fn load_blob(&self, id: &CasId) -> Result<Option<Vec<u8>>>;

    /// Loads blob data and writes it to a file.
    ///
    /// This is more efficient than [`load_blob`](Self::load_blob) for large files
    /// as the data can be streamed directly to disk.
    ///
    /// # Arguments
    ///
    /// * `id` - The content-addressed identifier of the blob
    /// * `export_dir` - Directory where the file should be created
    ///
    /// # Returns
    ///
    /// `Ok(Some(path))` with the path to the created file, `Ok(None)` if not found.
    ///
    /// # Errors
    ///
    /// Returns an error if the blob cannot be read or the file cannot be written.
    async fn load_blob_to_file(
        &self,
        id: &CasId,
        export_dir: &std::path::Path,
    ) -> Result<Option<std::path::PathBuf>>;

    /// Stores a CAS object (blob data plus references) and returns its ID.
    ///
    /// Objects differ from blobs in that their hash includes both the data
    /// and the list of referenced CAS entries. This ensures that objects
    /// with different dependencies have different IDs.
    ///
    /// # Arguments
    ///
    /// * `object` - The object containing data and references
    /// * `tag` - Optional tag for grouping related entries
    ///
    /// # Returns
    ///
    /// A tuple of `(CasId, PutResult)` indicating the object ID and creation status.
    ///
    /// # Errors
    ///
    /// Returns an error if the storage operation fails.
    async fn put_object(&self, object: &CasObject, tag: Option<&str>) -> Result<(CasId, PutResult)>;

    /// Stores a CAS object with blob data read from a file.
    ///
    /// # Arguments
    ///
    /// * `path` - Path to the file containing the blob data
    /// * `references` - CAS IDs of entries this object depends on
    /// * `tag` - Optional tag for grouping related entries
    ///
    /// # Returns
    ///
    /// A tuple of `(CasId, PutResult)` indicating the object ID and creation status.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be read or the storage operation fails.
    async fn put_object_from_file(
        &self,
        path: &std::path::Path,
        references: &[CasId],
        tag: Option<&str>,
    ) -> Result<(CasId, PutResult)>;

    /// Retrieves a CAS object by its ID.
    ///
    /// # Arguments
    ///
    /// * `id` - The content-addressed identifier of the object
    ///
    /// # Returns
    ///
    /// `Ok(Some(object))` containing the data and references, `Ok(None)` if not found.
    ///
    /// # Errors
    ///
    /// Returns an error if the storage operation fails.
    async fn get_object(&self, id: &CasId) -> Result<Option<CasObject>>;

    /// Retrieves a CAS object and writes its blob data to a file.
    ///
    /// # Arguments
    ///
    /// * `id` - The content-addressed identifier of the object
    /// * `export_dir` - Directory where the file should be created
    ///
    /// # Returns
    ///
    /// `Ok(Some((path, references)))` with the file path and reference list,
    /// `Ok(None)` if not found.
    ///
    /// # Errors
    ///
    /// Returns an error if the object cannot be read or the file cannot be written.
    async fn get_object_to_file(
        &self,
        id: &CasId,
        export_dir: &std::path::Path,
    ) -> Result<Option<(std::path::PathBuf, Vec<CasId>)>>;

    /// Checks if an entry exists in the store.
    ///
    /// # Arguments
    ///
    /// * `id` - The content-addressed identifier to check
    ///
    /// # Returns
    ///
    /// `true` if the entry exists, `false` otherwise.
    async fn exists(&self, id: &CasId) -> Result<bool>;

    /// Deletes an entry from the store.
    ///
    /// # Arguments
    ///
    /// * `id` - The content-addressed identifier of the entry to delete
    ///
    /// # Returns
    ///
    /// `true` if the entry was deleted, `false` if it didn't exist.
    async fn delete(&self, id: &CasId) -> Result<bool>;

    /// Retrieves metadata for an entry without loading its data.
    ///
    /// # Arguments
    ///
    /// * `id` - The content-addressed identifier of the entry
    ///
    /// # Returns
    ///
    /// `Ok(Some(metadata))` if the entry exists, `Ok(None)` if not found.
    async fn get_metadata(&self, id: &CasId) -> Result<Option<CasEntryMetadata>>;

    /// Lists entries in the store with pagination.
    ///
    /// # Arguments
    ///
    /// * `tag` - Optional tag to filter entries by
    /// * `limit` - Maximum number of entries to return
    /// * `offset` - Number of entries to skip
    ///
    /// # Returns
    ///
    /// A vector of entry metadata, which may be empty.
    async fn list(&self, tag: Option<&str>, limit: usize, offset: usize)
        -> Result<Vec<CasEntryMetadata>>;

    /// Gets the least recently used entries.
    ///
    /// Entries are ordered by last access time, oldest first. This is used
    /// by the eviction manager to identify candidates for removal.
    ///
    /// # Arguments
    ///
    /// * `limit` - Maximum number of entries to return
    ///
    /// # Returns
    ///
    /// A vector of entry metadata ordered by last access time (oldest first).
    async fn get_lru_entries(&self, limit: usize) -> Result<Vec<CasEntryMetadata>>;

    /// Gets entries older than a given timestamp.
    ///
    /// Used for TTL-based eviction to find entries that have expired.
    ///
    /// # Arguments
    ///
    /// * `timestamp` - Unix timestamp; entries last accessed before this are returned
    ///
    /// # Returns
    ///
    /// A vector of entry metadata for entries older than the timestamp.
    async fn get_entries_older_than(&self, timestamp: i64) -> Result<Vec<CasEntryMetadata>>;

    /// Deletes all entries with the specified tag.
    ///
    /// Useful for clearing all cached data for a specific project or user.
    ///
    /// # Arguments
    ///
    /// * `tag` - The tag identifying entries to delete
    ///
    /// # Returns
    ///
    /// The number of entries deleted.
    async fn delete_by_tag(&self, tag: &str) -> Result<usize>;

    /// Gets the total storage size in bytes.
    ///
    /// Returns the sum of all entry sizes, used for eviction decisions.
    async fn total_size(&self) -> Result<u64>;

    /// Gets the total number of entries in the store.
    async fn count(&self) -> Result<u64>;

    /// Updates the last access time for an entry.
    ///
    /// Called when an entry is accessed to keep LRU tracking accurate.
    ///
    /// # Arguments
    ///
    /// * `id` - The content-addressed identifier of the entry to touch
    async fn touch(&self, id: &CasId) -> Result<()>;
}

/// Trait for KV (Key-Value) storage backends.
///
/// This trait defines the interface for the action cache, which maps build
/// action keys to their cached outputs. Unlike CAS, keys are arbitrary bytes
/// (typically encoding the action inputs) rather than content hashes.
///
/// # Key Conflict Handling
///
/// When a key already exists with a different value:
/// - In **lenient mode** (default): The first value wins, conflicts are logged
/// - In **strict mode**: Returns [`Error::KeyConflict`](crate::error::Error::KeyConflict)
///
/// Lenient mode is recommended because some build actions are legitimately
/// non-deterministic, and rejecting them would cause unnecessary build failures.
///
/// # Implementors
///
/// - [`kv_sqlite::SqliteKvStore`]: SQLite-based storage (recommended)
/// - [`memory::MemoryKvStore`]: In-memory storage for testing
#[async_trait]
pub trait KvStore: Send + Sync {
    /// Retrieves a value by its key.
    ///
    /// # Arguments
    ///
    /// * `key` - The key bytes identifying the action
    ///
    /// # Returns
    ///
    /// `Ok(Some(value))` if the key exists, `Ok(None)` if not found.
    async fn get(&self, key: &[u8]) -> Result<Option<KvValue>>;

    /// Stores a value under the given key.
    ///
    /// # Arguments
    ///
    /// * `key` - The key bytes identifying the action
    /// * `value` - The value containing named output entries
    /// * `tag` - Optional tag for grouping related entries
    ///
    /// # Returns
    ///
    /// `PutResult::Created` if this was a new entry, `PutResult::AlreadyExists`
    /// if the key already existed (with same or different value depending on mode).
    ///
    /// # Errors
    ///
    /// In strict mode, returns [`Error::KeyConflict`](crate::error::Error::KeyConflict)
    /// if the key exists with a different value.
    async fn put(&self, key: &[u8], value: &KvValue, tag: Option<&str>) -> Result<PutResult>;

    /// Deletes a value by its key.
    ///
    /// # Arguments
    ///
    /// * `key` - The key bytes identifying the action
    ///
    /// # Returns
    ///
    /// `true` if the entry was deleted, `false` if it didn't exist.
    async fn delete(&self, key: &[u8]) -> Result<bool>;

    /// Checks if a key exists in the store.
    ///
    /// # Arguments
    ///
    /// * `key` - The key bytes to check
    ///
    /// # Returns
    ///
    /// `true` if the key exists, `false` otherwise.
    async fn exists(&self, key: &[u8]) -> Result<bool>;

    /// Retrieves metadata for a key without loading its value.
    ///
    /// # Arguments
    ///
    /// * `key` - The key bytes to look up
    ///
    /// # Returns
    ///
    /// `Ok(Some(metadata))` if the key exists, `Ok(None)` if not found.
    async fn get_metadata(&self, key: &[u8]) -> Result<Option<KvEntryMetadata>>;

    /// Lists entries in the store with pagination.
    ///
    /// # Arguments
    ///
    /// * `tag` - Optional tag to filter entries by
    /// * `limit` - Maximum number of entries to return
    /// * `offset` - Number of entries to skip
    ///
    /// # Returns
    ///
    /// A vector of entry metadata, which may be empty.
    async fn list(
        &self,
        tag: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<KvEntryMetadata>>;

    /// Gets the least recently used entries.
    ///
    /// Entries are ordered by last access time, oldest first. This is used
    /// by the eviction manager to identify candidates for removal.
    ///
    /// # Arguments
    ///
    /// * `limit` - Maximum number of entries to return
    ///
    /// # Returns
    ///
    /// A vector of entry metadata ordered by last access time (oldest first).
    async fn get_lru_entries(&self, limit: usize) -> Result<Vec<KvEntryMetadata>>;

    /// Gets entries older than a given timestamp.
    ///
    /// Used for TTL-based eviction to find entries that have expired.
    ///
    /// # Arguments
    ///
    /// * `timestamp` - Unix timestamp; entries last accessed before this are returned
    ///
    /// # Returns
    ///
    /// A vector of entry metadata for entries older than the timestamp.
    async fn get_entries_older_than(&self, timestamp: i64) -> Result<Vec<KvEntryMetadata>>;

    /// Deletes all entries with the specified tag.
    ///
    /// Useful for clearing all cached data for a specific project or user.
    ///
    /// # Arguments
    ///
    /// * `tag` - The tag identifying entries to delete
    ///
    /// # Returns
    ///
    /// The number of entries deleted.
    async fn delete_by_tag(&self, tag: &str) -> Result<usize>;

    /// Gets the total storage size in bytes.
    ///
    /// Returns the sum of all entry sizes, used for eviction decisions.
    async fn total_size(&self) -> Result<u64>;

    /// Gets the total number of entries in the store.
    async fn count(&self) -> Result<u64>;

    /// Updates the last access time for an entry.
    ///
    /// Called when an entry is accessed to keep LRU tracking accurate.
    ///
    /// # Arguments
    ///
    /// * `key` - The key bytes of the entry to touch
    async fn touch(&self, key: &[u8]) -> Result<()>;
}

// We need to add async_trait to our dependencies
// Let me fix the Cargo.toml
