//! gRPC service implementations
//!
//! Implements the KeyValueDB and CASDBService as defined in the proto files.

pub mod cas;
pub mod kv;

pub use cas::CasService;
pub use kv::KvService;
