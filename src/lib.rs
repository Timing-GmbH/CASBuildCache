//! # CAS Build Cache
//!
//! A gRPC-based LLVM Content-Addressable Storage (CAS) cache server compatible
//! with Xcode 26's compilation cache system.
//!
//! This crate implements the LLVM remote caching protocol to cache build artifacts
//! and speed up compilation. It provides both a Key-Value store for the action cache
//! and a Content-Addressable Storage for build artifacts.
//!
//! ## Architecture
//!
//! The cache uses two complementary storage systems:
//!
//! - **CAS (Content-Addressable Storage)**: Stores build artifacts keyed by their
//!   content hash. See the [`hash`] module for hashing details and the
//!   [`storage::CasStore`] trait for the storage interface.
//!
//! - **KV (Key-Value) Store**: Maps build action keys to their cached outputs.
//!   See the [`storage::KvStore`] trait for the storage interface.
//!
//! ## Quick Start
//!
//! ### Running the Server
//!
//! ```bash
//! # Start with default settings
//! cas-cache-server
//!
//! # Start with custom socket path
//! cas-cache-server --socket /path/to/cache.sock
//! ```
//!
//! ### Configuring Xcode
//!
//! Add these build settings to your Xcode project:
//!
//! ```text
//! COMPILATION_CACHE_ENABLE_CACHING = YES
//! COMPILATION_CACHE_ENABLE_PLUGIN = YES
//! COMPILATION_CACHE_REMOTE_SERVICE_PATH = $HOME/.local/state/cas-build-cache/cache.sock
//! ```
//!
//! ## Modules
//!
//! - [`config`]: Configuration file parsing and defaults
//! - [`error`]: Error types and result alias
//! - [`eviction`]: Cache eviction manager for automatic cleanup
//! - [`export_cleanup`]: Cleanup of exported files
//! - [`hash`]: BLAKE3 content hashing with domain separation
//! - [`service`]: gRPC service implementations
//! - [`storage`]: Storage backend traits and implementations
//!
//! ## Example: Using the Storage APIs
//!
//! ```ignore
//! use cas_build_cache::storage::{CasStore, KvStore};
//! use cas_build_cache::storage::cas_file::FileCasStore;
//! use cas_build_cache::storage::kv_sqlite::SqliteKvStore;
//!
//! // Create storage backends
//! let cas = FileCasStore::new("/path/to/cache/cas", "/path/to/exports", 2, false, true)?;
//! let kv = SqliteKvStore::new("/path/to/cache/kv.db", false, true)?;
//!
//! // Store a blob
//! let (id, result) = cas.save_blob(b"Hello, World!", None).await?;
//! println!("Stored blob with ID: {}", id);
//!
//! // Retrieve the blob
//! if let Some(data) = cas.load_blob(&id).await? {
//!     println!("Retrieved {} bytes", data.len());
//! }
//! ```
//!
//! ## Features
//!
//! - **Fast hashing**: Uses BLAKE3 for high-performance content hashing
//! - **Flexible storage**: File-based CAS (recommended) or full SQLite storage
//! - **Automatic eviction**: LRU and TTL-based cache cleanup
//! - **Lenient mode**: Handles non-deterministic builds gracefully
//! - **Unix socket transport**: Secure, fast local communication

pub mod config;
pub mod error;
pub mod eviction;
pub mod export_cleanup;
pub mod hash;
pub mod service;
pub mod storage;

// Re-export generated protobuf types
pub mod proto {
    pub mod kv {
        tonic::include_proto!("compilation_cache_service.keyvalue.v1");
    }
    pub mod cas {
        tonic::include_proto!("compilation_cache_service.cas.v1");
    }
}

pub use config::Config;
pub use error::{Error, Result};
