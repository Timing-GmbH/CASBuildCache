//! CAS Build Cache - LLVM Content Addressable Storage Cache Server
//!
//! This crate implements a gRPC-based compilation cache server compatible with
//! Xcode 26's compilation cache system. It provides both a Key-Value store for
//! action cache and a Content-Addressable Storage for build artifacts.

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
