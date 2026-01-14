//! Hashing utilities for the CAS Build Cache.
//!
//! This module provides content hashing using [BLAKE3](https://github.com/BLAKE3-team/BLAKE3),
//! a fast, secure cryptographic hash function. The hash output is used to create
//! content-addressable identifiers ([`CasId`]) for stored data.
//!
//! # Domain Separation
//!
//! To prevent hash collisions between different types of content, this module
//! uses domain separation prefixes:
//!
//! - **Blobs**: `BLAKE3("cas-build-cache:blob:v1:" || data)`
//! - **Objects**: `BLAKE3("cas-build-cache:object:v1:" || data || num_refs || refs...)`
//!
//! This ensures that a blob and an object with the same raw data will have
//! different hashes, and that objects with different references have different hashes.
//!
//! # Why BLAKE3?
//!
//! BLAKE3 was chosen for several reasons:
//! - **Speed**: Significantly faster than SHA-256, especially for large files
//! - **Parallelism**: Can utilize multiple cores for hashing large data
//! - **Security**: Modern design with 256-bit security level
//! - **Simplicity**: Single, well-analyzed algorithm

use crate::error::{Error, Result};

/// Domain separator for blob hashing.
///
/// Prepended to blob data before hashing to ensure blobs and objects
/// with the same data produce different hashes.
const BLOB_DOMAIN: &[u8] = b"cas-build-cache:blob:v1:";

/// Domain separator for object hashing.
///
/// Prepended to object data before hashing, followed by the number
/// of references and each reference ID.
const OBJECT_DOMAIN: &[u8] = b"cas-build-cache:object:v1:";

/// Length of a CAS ID in bytes (BLAKE3 256-bit output).
pub const CAS_ID_LENGTH: usize = 32;

/// A content-addressable storage identifier.
///
/// A `CasId` is a 32-byte (256-bit) BLAKE3 hash that uniquely identifies
/// content in the CAS. The hash is computed from the content data with
/// domain separation to distinguish between blobs and objects.
///
/// # Display
///
/// `CasId` implements `Display` to show its hex representation, making it
/// easy to log or display identifiers.
///
/// # Example
///
/// ```
/// use cas_build_cache::hash::{hash_blob, CasId};
///
/// let id = hash_blob(b"Hello, World!");
/// println!("Content ID: {}", id);  // Prints 64 hex characters
///
/// // Round-trip through hex
/// let hex = id.to_hex();
/// let parsed = CasId::from_hex(&hex).unwrap();
/// assert_eq!(id, parsed);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CasId([u8; CAS_ID_LENGTH]);

impl CasId {
    /// Creates a `CasId` from raw bytes.
    ///
    /// # Arguments
    ///
    /// * `bytes` - Exactly 32 bytes representing the hash
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidCasId`] if `bytes` is not exactly 32 bytes.
    ///
    /// # Example
    ///
    /// ```
    /// use cas_build_cache::hash::{CasId, CAS_ID_LENGTH};
    ///
    /// let bytes = [0u8; CAS_ID_LENGTH];
    /// let id = CasId::from_bytes(&bytes).unwrap();
    /// ```
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != CAS_ID_LENGTH {
            return Err(Error::InvalidCasId(format!(
                "expected {} bytes, got {}",
                CAS_ID_LENGTH,
                bytes.len()
            )));
        }
        let mut id = [0u8; CAS_ID_LENGTH];
        id.copy_from_slice(bytes);
        Ok(Self(id))
    }

    /// Creates a `CasId` from a hexadecimal string.
    ///
    /// # Arguments
    ///
    /// * `hex` - A 64-character hexadecimal string
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidCasId`] if `hex` is not valid hexadecimal
    /// or not the correct length.
    ///
    /// # Example
    ///
    /// ```
    /// use cas_build_cache::hash::CasId;
    ///
    /// let hex = "a".repeat(64);
    /// let id = CasId::from_hex(&hex).unwrap();
    /// assert_eq!(id.to_hex(), hex);
    /// ```
    pub fn from_hex(hex: &str) -> Result<Self> {
        let bytes = hex::decode(hex).map_err(|e| Error::InvalidCasId(e.to_string()))?;
        Self::from_bytes(&bytes)
    }

    /// Returns the raw bytes of this `CasId`.
    ///
    /// # Returns
    ///
    /// A 32-byte slice containing the hash bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Returns the hexadecimal string representation.
    ///
    /// # Returns
    ///
    /// A 64-character lowercase hexadecimal string.
    pub fn to_hex(&self) -> String {
        hex::encode(&self.0)
    }

    /// Returns the first hex byte prefix (2 characters).
    ///
    /// Used for first-level directory fanout in file-based storage.
    /// For a hash `abcdef...`, this returns `"ab"`.
    pub fn prefix1(&self) -> String {
        hex::encode(&self.0[..1])
    }

    /// Returns the second hex byte prefix (2 characters).
    ///
    /// Used for second-level directory fanout in file-based storage.
    /// For a hash `abcdef...`, this returns `"cd"`.
    pub fn prefix2(&self) -> String {
        hex::encode(&self.0[1..2])
    }

    /// Returns the third hex byte prefix (2 characters).
    ///
    /// Used for third-level directory fanout in file-based storage.
    /// For a hash `abcdef...`, this returns `"ef"`.
    pub fn prefix3(&self) -> String {
        hex::encode(&self.0[2..3])
    }
}

impl std::fmt::Display for CasId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.to_hex())
    }
}

impl AsRef<[u8]> for CasId {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

/// Computes the content hash of a blob.
///
/// A blob is raw data without any references to other CAS entries.
/// The hash is computed as `BLAKE3(domain_prefix || data)` where the
/// domain prefix ensures blobs and objects produce different hashes
/// even with identical data.
///
/// # Arguments
///
/// * `data` - The raw bytes to hash
///
/// # Returns
///
/// A [`CasId`] that uniquely identifies this content. Identical data
/// will always produce identical IDs.
///
/// # Example
///
/// ```
/// use cas_build_cache::hash::hash_blob;
///
/// let id1 = hash_blob(b"Hello, World!");
/// let id2 = hash_blob(b"Hello, World!");
/// assert_eq!(id1, id2);  // Same content = same ID
///
/// let id3 = hash_blob(b"Different content");
/// assert_ne!(id1, id3);  // Different content = different ID
/// ```
pub fn hash_blob(data: &[u8]) -> CasId {
    let mut hasher = blake3::Hasher::new();
    hasher.update(BLOB_DOMAIN);
    hasher.update(data);
    let hash = hasher.finalize();
    CasId(*hash.as_bytes())
}

/// Computes the content hash of a CAS object (data plus references).
///
/// Objects extend blobs by including references to other CAS entries.
/// The hash includes both the data and the references, ensuring that
/// objects with different dependencies have different IDs.
///
/// # Hash Computation
///
/// The hash is computed as:
/// ```text
/// BLAKE3(domain_prefix || data || num_refs || ref1 || ref2 || ...)
/// ```
///
/// Where:
/// - `domain_prefix` is the object domain separator
/// - `data` is the blob content
/// - `num_refs` is the reference count as a little-endian u64
/// - Each `ref` is a 32-byte CasId
///
/// # Arguments
///
/// * `data` - The blob data portion of the object
/// * `references` - CAS IDs of entries this object depends on
///
/// # Returns
///
/// A [`CasId`] that uniquely identifies this object. Objects with the
/// same data but different references will have different IDs.
///
/// # Example
///
/// ```
/// use cas_build_cache::hash::{hash_blob, hash_object};
///
/// let dep1 = hash_blob(b"dependency 1");
/// let dep2 = hash_blob(b"dependency 2");
///
/// let obj1 = hash_object(b"object data", &[dep1.clone()]);
/// let obj2 = hash_object(b"object data", &[dep1.clone(), dep2.clone()]);
/// assert_ne!(obj1, obj2);  // Different references = different ID
/// ```
pub fn hash_object(data: &[u8], references: &[CasId]) -> CasId {
    let mut hasher = blake3::Hasher::new();
    hasher.update(OBJECT_DOMAIN);
    hasher.update(data);

    // Include the number of references
    let num_refs = references.len() as u64;
    hasher.update(&num_refs.to_le_bytes());

    // Include each reference in order
    for ref_id in references {
        hasher.update(ref_id.as_bytes());
    }

    let hash = hasher.finalize();
    CasId(*hash.as_bytes())
}

/// Verifies that data matches an expected blob hash.
///
/// # Arguments
///
/// * `data` - The data to verify
/// * `expected` - The expected CAS ID
///
/// # Returns
///
/// `true` if `hash_blob(data) == expected`, `false` otherwise.
///
/// # Example
///
/// ```
/// use cas_build_cache::hash::{hash_blob, verify_blob};
///
/// let data = b"test data";
/// let id = hash_blob(data);
///
/// assert!(verify_blob(data, &id));
/// assert!(!verify_blob(b"wrong data", &id));
/// ```
pub fn verify_blob(data: &[u8], expected: &CasId) -> bool {
    let actual = hash_blob(data);
    actual == *expected
}

/// Verifies that data and references match an expected object hash.
///
/// # Arguments
///
/// * `data` - The blob data portion to verify
/// * `references` - The references to verify
/// * `expected` - The expected CAS ID
///
/// # Returns
///
/// `true` if `hash_object(data, references) == expected`, `false` otherwise.
///
/// # Example
///
/// ```
/// use cas_build_cache::hash::{hash_blob, hash_object, verify_object};
///
/// let ref_id = hash_blob(b"reference");
/// let data = b"object data";
/// let id = hash_object(data, &[ref_id.clone()]);
///
/// assert!(verify_object(data, &[ref_id.clone()], &id));
/// assert!(!verify_object(data, &[], &id));  // Wrong references
/// ```
pub fn verify_object(data: &[u8], references: &[CasId], expected: &CasId) -> bool {
    let actual = hash_object(data, references);
    actual == *expected
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hash_blob_deterministic() {
        let data = b"Hello, World!";
        let hash1 = hash_blob(data);
        let hash2 = hash_blob(data);
        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_hash_blob_different_data() {
        let hash1 = hash_blob(b"Hello");
        let hash2 = hash_blob(b"World");
        assert_ne!(hash1, hash2);
    }

    #[test]
    fn test_hash_object_with_refs() {
        let data = b"Object data";
        let ref1 = hash_blob(b"ref1");
        let ref2 = hash_blob(b"ref2");

        let hash_with_refs = hash_object(data, &[ref1.clone(), ref2.clone()]);
        let hash_without_refs = hash_object(data, &[]);
        let hash_different_order = hash_object(data, &[ref2, ref1]);

        // Different reference lists produce different hashes
        assert_ne!(hash_with_refs, hash_without_refs);
        assert_ne!(hash_with_refs, hash_different_order);
    }

    #[test]
    fn test_cas_id_hex_roundtrip() {
        let hash = hash_blob(b"test");
        let hex = hash.to_hex();
        let parsed = CasId::from_hex(&hex).unwrap();
        assert_eq!(hash, parsed);
    }

    #[test]
    fn test_cas_id_prefixes() {
        let hash = hash_blob(b"test");
        let hex = hash.to_hex();

        assert_eq!(hash.prefix1(), &hex[0..2]);
        assert_eq!(hash.prefix2(), &hex[2..4]);
        assert_eq!(hash.prefix3(), &hex[4..6]);
    }

    #[test]
    fn test_verify_blob() {
        let data = b"test data";
        let hash = hash_blob(data);
        assert!(verify_blob(data, &hash));
        assert!(!verify_blob(b"other data", &hash));
    }

    #[test]
    fn test_verify_object() {
        let data = b"object data";
        let refs = vec![hash_blob(b"ref")];
        let hash = hash_object(data, &refs);

        assert!(verify_object(data, &refs, &hash));
        assert!(!verify_object(b"other data", &refs, &hash));
        assert!(!verify_object(data, &[], &hash));
    }
}
