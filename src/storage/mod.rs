//! Storage backends for the CAS Build Cache
//!
//! This module defines the storage traits and implementations for both
//! the Key-Value store (action cache) and the CAS (content-addressable storage).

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

/// Metadata about a stored CAS entry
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

/// Metadata about a stored KV entry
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

/// A stored CAS object with its data and references
#[derive(Debug, Clone)]
pub struct CasObject {
    /// The blob data
    pub data: Vec<u8>,
    /// References to other CAS objects
    pub references: Vec<CasId>,
}

/// A stored KV value (map of entries)
#[derive(Debug, Clone)]
pub struct KvValue {
    /// Map of entry names to their byte values
    pub entries: HashMap<String, Vec<u8>>,
}

/// Result of a put operation, indicating whether it was a new entry or existing
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutResult {
    /// New entry was created
    Created,
    /// Entry already existed with same content
    AlreadyExists,
}

/// Trait for CAS (Content-Addressable Storage) backends
#[async_trait]
pub trait CasStore: Send + Sync {
    /// Store a blob and return its CAS ID
    async fn save_blob(&self, data: &[u8], tag: Option<&str>) -> Result<(CasId, PutResult)>;

    /// Store a blob from a file path and return its CAS ID
    async fn save_blob_from_file(
        &self,
        path: &std::path::Path,
        tag: Option<&str>,
    ) -> Result<(CasId, PutResult)>;

    /// Load a blob by its CAS ID
    async fn load_blob(&self, id: &CasId) -> Result<Option<Vec<u8>>>;

    /// Load a blob and write it to a file, returning the path
    async fn load_blob_to_file(
        &self,
        id: &CasId,
        export_dir: &std::path::Path,
    ) -> Result<Option<std::path::PathBuf>>;

    /// Store a CAS object (blob + references) and return its CAS ID
    async fn put_object(&self, object: &CasObject, tag: Option<&str>) -> Result<(CasId, PutResult)>;

    /// Store a CAS object from a file path (for the blob data)
    async fn put_object_from_file(
        &self,
        path: &std::path::Path,
        references: &[CasId],
        tag: Option<&str>,
    ) -> Result<(CasId, PutResult)>;

    /// Get a CAS object by its CAS ID
    async fn get_object(&self, id: &CasId) -> Result<Option<CasObject>>;

    /// Get a CAS object and write blob to file, returning the path and references
    async fn get_object_to_file(
        &self,
        id: &CasId,
        export_dir: &std::path::Path,
    ) -> Result<Option<(std::path::PathBuf, Vec<CasId>)>>;

    /// Check if an entry exists
    async fn exists(&self, id: &CasId) -> Result<bool>;

    /// Delete an entry by its CAS ID
    async fn delete(&self, id: &CasId) -> Result<bool>;

    /// Get metadata for an entry
    async fn get_metadata(&self, id: &CasId) -> Result<Option<CasEntryMetadata>>;

    /// List all entries, optionally filtered by tag
    async fn list(&self, tag: Option<&str>, limit: usize, offset: usize)
        -> Result<Vec<CasEntryMetadata>>;

    /// Get entries ordered by last access time (oldest first)
    async fn get_lru_entries(&self, limit: usize) -> Result<Vec<CasEntryMetadata>>;

    /// Get entries older than a given timestamp
    async fn get_entries_older_than(&self, timestamp: i64) -> Result<Vec<CasEntryMetadata>>;

    /// Delete all entries with a given tag
    async fn delete_by_tag(&self, tag: &str) -> Result<usize>;

    /// Get total storage size in bytes
    async fn total_size(&self) -> Result<u64>;

    /// Get total number of entries
    async fn count(&self) -> Result<u64>;

    /// Update the last access time for an entry
    async fn touch(&self, id: &CasId) -> Result<()>;
}

/// Trait for KV (Key-Value) storage backends
#[async_trait]
pub trait KvStore: Send + Sync {
    /// Get a value by key
    async fn get(&self, key: &[u8]) -> Result<Option<KvValue>>;

    /// Put a value, returning whether a new entry was created
    /// If key exists with different value and strict mode is on, returns KeyConflict error
    async fn put(&self, key: &[u8], value: &KvValue, tag: Option<&str>) -> Result<PutResult>;

    /// Delete a value by key
    async fn delete(&self, key: &[u8]) -> Result<bool>;

    /// Check if a key exists
    async fn exists(&self, key: &[u8]) -> Result<bool>;

    /// Get metadata for a key
    async fn get_metadata(&self, key: &[u8]) -> Result<Option<KvEntryMetadata>>;

    /// List all keys, optionally filtered by tag
    async fn list(
        &self,
        tag: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<KvEntryMetadata>>;

    /// Get entries ordered by last access time (oldest first)
    async fn get_lru_entries(&self, limit: usize) -> Result<Vec<KvEntryMetadata>>;

    /// Get entries older than a given timestamp
    async fn get_entries_older_than(&self, timestamp: i64) -> Result<Vec<KvEntryMetadata>>;

    /// Delete all entries with a given tag
    async fn delete_by_tag(&self, tag: &str) -> Result<usize>;

    /// Get total storage size in bytes
    async fn total_size(&self) -> Result<u64>;

    /// Get total number of entries
    async fn count(&self) -> Result<u64>;

    /// Update the last access time for an entry
    async fn touch(&self, key: &[u8]) -> Result<()>;
}

// We need to add async_trait to our dependencies
// Let me fix the Cargo.toml
