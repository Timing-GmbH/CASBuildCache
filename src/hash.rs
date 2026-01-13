//! Hashing utilities for the CAS Build Cache
//!
//! Uses BLAKE3 for fast, secure content hashing with domain separation
//! between blobs and objects.

use crate::error::{Error, Result};

/// Domain separator for blob hashing
const BLOB_DOMAIN: &[u8] = b"cas-build-cache:blob:v1:";

/// Domain separator for object hashing (includes references)
const OBJECT_DOMAIN: &[u8] = b"cas-build-cache:object:v1:";

/// Length of a CAS ID in bytes (BLAKE3 256-bit output)
pub const CAS_ID_LENGTH: usize = 32;

/// A content-addressable storage ID
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CasId([u8; CAS_ID_LENGTH]);

impl CasId {
    /// Create a CasId from raw bytes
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

    /// Create a CasId from a hex string
    pub fn from_hex(hex: &str) -> Result<Self> {
        let bytes = hex::decode(hex).map_err(|e| Error::InvalidCasId(e.to_string()))?;
        Self::from_bytes(&bytes)
    }

    /// Get the raw bytes of this CasId
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Get the hex string representation
    pub fn to_hex(&self) -> String {
        hex::encode(&self.0)
    }

    /// Get the first two hex characters (for directory fanout level 1)
    pub fn prefix1(&self) -> String {
        hex::encode(&self.0[..1])
    }

    /// Get the second two hex characters (for directory fanout level 2)
    pub fn prefix2(&self) -> String {
        hex::encode(&self.0[1..2])
    }

    /// Get the third two hex characters (for directory fanout level 3)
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

/// Hash a blob (raw bytes without references)
pub fn hash_blob(data: &[u8]) -> CasId {
    let mut hasher = blake3::Hasher::new();
    hasher.update(BLOB_DOMAIN);
    hasher.update(data);
    let hash = hasher.finalize();
    CasId(*hash.as_bytes())
}

/// Hash a CAS object (blob data + references)
///
/// The hash is computed as:
/// BLAKE3(OBJECT_DOMAIN || blob_data || num_refs || ref1 || ref2 || ...)
///
/// This ensures that objects with different references produce different hashes.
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

/// Verify that data matches a given CasId (for blobs)
pub fn verify_blob(data: &[u8], expected: &CasId) -> bool {
    let actual = hash_blob(data);
    actual == *expected
}

/// Verify that data and references match a given CasId (for objects)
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
