//! In-memory storage backends
//!
//! Useful for testing and for scenarios where persistence isn't needed.

use crate::error::{Error, Result};
use crate::hash::{hash_blob, hash_object, CasId};
use crate::storage::{
    CasEntryMetadata, CasObject, CasStore, KvEntryMetadata, KvStore, KvValue, PutResult,
};
use async_trait::async_trait;
use dashmap::DashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use uuid::Uuid;

/// In-memory entry for CAS
struct MemoryCasEntry {
    data: Vec<u8>,
    references: Vec<CasId>,
    is_object: bool,
    created_at: i64,
    last_accessed: AtomicI64,
    tag: Option<String>,
}

/// In-memory entry for KV
struct MemoryKvEntry {
    value: KvValue,
    created_at: i64,
    last_accessed: AtomicI64,
    tag: Option<String>,
}

/// In-memory CAS store
pub struct MemoryCasStore {
    entries: DashMap<CasId, MemoryCasEntry>,
    _export_dir: PathBuf,
}

impl MemoryCasStore {
    /// Create a new in-memory CAS store
    pub fn new(export_dir: PathBuf) -> Self {
        Self {
            entries: DashMap::new(),
            _export_dir: export_dir,
        }
    }
}

#[async_trait]
impl CasStore for MemoryCasStore {
    async fn save_blob(&self, data: &[u8], tag: Option<&str>) -> Result<(CasId, PutResult)> {
        let id = hash_blob(data);
        let now = chrono::Utc::now().timestamp();

        if let Some(entry) = self.entries.get(&id) {
            entry.last_accessed.store(now, Ordering::Relaxed);
            return Ok((id, PutResult::AlreadyExists));
        }

        self.entries.insert(
            id.clone(),
            MemoryCasEntry {
                data: data.to_vec(),
                references: vec![],
                is_object: false,
                created_at: now,
                last_accessed: AtomicI64::new(now),
                tag: tag.map(String::from),
            },
        );

        Ok((id, PutResult::Created))
    }

    async fn save_blob_from_file(
        &self,
        path: &Path,
        tag: Option<&str>,
    ) -> Result<(CasId, PutResult)> {
        let data = tokio::fs::read(path).await?;
        self.save_blob(&data, tag).await
    }

    async fn load_blob(&self, id: &CasId) -> Result<Option<Vec<u8>>> {
        if let Some(entry) = self.entries.get(id) {
            if entry.is_object {
                return Ok(None);
            }
            let now = chrono::Utc::now().timestamp();
            entry.last_accessed.store(now, Ordering::Relaxed);
            return Ok(Some(entry.data.clone()));
        }
        Ok(None)
    }

    async fn load_blob_to_file(
        &self,
        id: &CasId,
        export_dir: &Path,
    ) -> Result<Option<PathBuf>> {
        let data = match self.load_blob(id).await? {
            Some(d) => d,
            None => return Ok(None),
        };

        let export_path = export_dir.join(format!("{}.{}", id.to_hex(), Uuid::new_v4()));
        tokio::fs::create_dir_all(export_dir).await?;
        tokio::fs::write(&export_path, &data).await?;

        Ok(Some(export_path))
    }

    async fn put_object(&self, object: &CasObject, tag: Option<&str>) -> Result<(CasId, PutResult)> {
        let id = hash_object(&object.data, &object.references);
        let now = chrono::Utc::now().timestamp();

        if let Some(entry) = self.entries.get(&id) {
            entry.last_accessed.store(now, Ordering::Relaxed);
            return Ok((id, PutResult::AlreadyExists));
        }

        self.entries.insert(
            id.clone(),
            MemoryCasEntry {
                data: object.data.clone(),
                references: object.references.clone(),
                is_object: true,
                created_at: now,
                last_accessed: AtomicI64::new(now),
                tag: tag.map(String::from),
            },
        );

        Ok((id, PutResult::Created))
    }

    async fn put_object_from_file(
        &self,
        path: &Path,
        references: &[CasId],
        tag: Option<&str>,
    ) -> Result<(CasId, PutResult)> {
        let data = tokio::fs::read(path).await?;
        let object = CasObject {
            data,
            references: references.to_vec(),
        };
        self.put_object(&object, tag).await
    }

    async fn get_object(&self, id: &CasId) -> Result<Option<CasObject>> {
        if let Some(entry) = self.entries.get(id) {
            if !entry.is_object {
                return Ok(None);
            }
            let now = chrono::Utc::now().timestamp();
            entry.last_accessed.store(now, Ordering::Relaxed);
            return Ok(Some(CasObject {
                data: entry.data.clone(),
                references: entry.references.clone(),
            }));
        }
        Ok(None)
    }

    async fn get_object_to_file(
        &self,
        id: &CasId,
        export_dir: &Path,
    ) -> Result<Option<(PathBuf, Vec<CasId>)>> {
        let object = match self.get_object(id).await? {
            Some(o) => o,
            None => return Ok(None),
        };

        let export_path = export_dir.join(format!("{}.{}", id.to_hex(), Uuid::new_v4()));
        tokio::fs::create_dir_all(export_dir).await?;
        tokio::fs::write(&export_path, &object.data).await?;

        Ok(Some((export_path, object.references)))
    }

    async fn exists(&self, id: &CasId) -> Result<bool> {
        Ok(self.entries.contains_key(id))
    }

    async fn delete(&self, id: &CasId) -> Result<bool> {
        Ok(self.entries.remove(id).is_some())
    }

    async fn get_metadata(&self, id: &CasId) -> Result<Option<CasEntryMetadata>> {
        if let Some(entry) = self.entries.get(id) {
            return Ok(Some(CasEntryMetadata {
                id: id.clone(),
                size: entry.data.len() as u64,
                is_object: entry.is_object,
                num_references: entry.references.len(),
                created_at: entry.created_at,
                last_accessed: entry.last_accessed.load(Ordering::Relaxed),
                tag: entry.tag.clone(),
            }));
        }
        Ok(None)
    }

    async fn list(
        &self,
        tag: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<CasEntryMetadata>> {
        let mut entries: Vec<_> = self
            .entries
            .iter()
            .filter(|e| tag.is_none() || e.tag.as_deref() == tag)
            .map(|e| CasEntryMetadata {
                id: e.key().clone(),
                size: e.data.len() as u64,
                is_object: e.is_object,
                num_references: e.references.len(),
                created_at: e.created_at,
                last_accessed: e.last_accessed.load(Ordering::Relaxed),
                tag: e.tag.clone(),
            })
            .collect();

        entries.sort_by(|a, b| b.last_accessed.cmp(&a.last_accessed));
        Ok(entries.into_iter().skip(offset).take(limit).collect())
    }

    async fn get_lru_entries(&self, limit: usize) -> Result<Vec<CasEntryMetadata>> {
        let mut entries: Vec<_> = self
            .entries
            .iter()
            .map(|e| CasEntryMetadata {
                id: e.key().clone(),
                size: e.data.len() as u64,
                is_object: e.is_object,
                num_references: e.references.len(),
                created_at: e.created_at,
                last_accessed: e.last_accessed.load(Ordering::Relaxed),
                tag: e.tag.clone(),
            })
            .collect();

        entries.sort_by(|a, b| a.last_accessed.cmp(&b.last_accessed));
        Ok(entries.into_iter().take(limit).collect())
    }

    async fn get_entries_older_than(&self, timestamp: i64) -> Result<Vec<CasEntryMetadata>> {
        let mut entries: Vec<_> = self
            .entries
            .iter()
            .filter(|e| e.last_accessed.load(Ordering::Relaxed) < timestamp)
            .map(|e| CasEntryMetadata {
                id: e.key().clone(),
                size: e.data.len() as u64,
                is_object: e.is_object,
                num_references: e.references.len(),
                created_at: e.created_at,
                last_accessed: e.last_accessed.load(Ordering::Relaxed),
                tag: e.tag.clone(),
            })
            .collect();

        entries.sort_by(|a, b| a.last_accessed.cmp(&b.last_accessed));
        Ok(entries)
    }

    async fn delete_by_tag(&self, tag: &str) -> Result<usize> {
        let keys_to_delete: Vec<_> = self
            .entries
            .iter()
            .filter(|e| e.tag.as_deref() == Some(tag))
            .map(|e| e.key().clone())
            .collect();

        let count = keys_to_delete.len();
        for key in keys_to_delete {
            self.entries.remove(&key);
        }

        Ok(count)
    }

    async fn total_size(&self) -> Result<u64> {
        Ok(self.entries.iter().map(|e| e.data.len() as u64).sum())
    }

    async fn count(&self) -> Result<u64> {
        Ok(self.entries.len() as u64)
    }

    async fn touch(&self, id: &CasId) -> Result<()> {
        if let Some(entry) = self.entries.get(id) {
            let now = chrono::Utc::now().timestamp();
            entry.last_accessed.store(now, Ordering::Relaxed);
        }
        Ok(())
    }
}

/// In-memory KV store
pub struct MemoryKvStore {
    entries: DashMap<Vec<u8>, MemoryKvEntry>,
    strict_mode: bool,
}

impl MemoryKvStore {
    /// Create a new in-memory KV store
    pub fn new(strict_mode: bool) -> Self {
        Self {
            entries: DashMap::new(),
            strict_mode,
        }
    }
}

#[async_trait]
impl KvStore for MemoryKvStore {
    async fn get(&self, key: &[u8]) -> Result<Option<KvValue>> {
        if let Some(entry) = self.entries.get(key) {
            let now = chrono::Utc::now().timestamp();
            entry.last_accessed.store(now, Ordering::Relaxed);
            return Ok(Some(entry.value.clone()));
        }
        Ok(None)
    }

    async fn put(&self, key: &[u8], value: &KvValue, tag: Option<&str>) -> Result<PutResult> {
        let now = chrono::Utc::now().timestamp();

        if let Some(entry) = self.entries.get(key) {
            // In strict mode, reject different values for same key
            if self.strict_mode && entry.value.entries != value.entries {
                return Err(Error::KeyConflict);
            }
            entry.last_accessed.store(now, Ordering::Relaxed);
            return Ok(PutResult::AlreadyExists);
        }

        self.entries.insert(
            key.to_vec(),
            MemoryKvEntry {
                value: value.clone(),
                created_at: now,
                last_accessed: AtomicI64::new(now),
                tag: tag.map(String::from),
            },
        );

        Ok(PutResult::Created)
    }

    async fn delete(&self, key: &[u8]) -> Result<bool> {
        Ok(self.entries.remove(key).is_some())
    }

    async fn exists(&self, key: &[u8]) -> Result<bool> {
        Ok(self.entries.contains_key(key))
    }

    async fn get_metadata(&self, key: &[u8]) -> Result<Option<KvEntryMetadata>> {
        if let Some(entry) = self.entries.get(key) {
            let size: usize = entry
                .value
                .entries
                .iter()
                .map(|(k, v)| k.len() + v.len())
                .sum();
            return Ok(Some(KvEntryMetadata {
                key: key.to_vec(),
                size: size as u64,
                created_at: entry.created_at,
                last_accessed: entry.last_accessed.load(Ordering::Relaxed),
                tag: entry.tag.clone(),
            }));
        }
        Ok(None)
    }

    async fn list(
        &self,
        tag: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<KvEntryMetadata>> {
        let mut entries: Vec<_> = self
            .entries
            .iter()
            .filter(|e| tag.is_none() || e.tag.as_deref() == tag)
            .map(|e| {
                let size: usize = e.value.entries.iter().map(|(k, v)| k.len() + v.len()).sum();
                KvEntryMetadata {
                    key: e.key().clone(),
                    size: size as u64,
                    created_at: e.created_at,
                    last_accessed: e.last_accessed.load(Ordering::Relaxed),
                    tag: e.tag.clone(),
                }
            })
            .collect();

        entries.sort_by(|a, b| b.last_accessed.cmp(&a.last_accessed));
        Ok(entries.into_iter().skip(offset).take(limit).collect())
    }

    async fn get_lru_entries(&self, limit: usize) -> Result<Vec<KvEntryMetadata>> {
        let mut entries: Vec<_> = self
            .entries
            .iter()
            .map(|e| {
                let size: usize = e.value.entries.iter().map(|(k, v)| k.len() + v.len()).sum();
                KvEntryMetadata {
                    key: e.key().clone(),
                    size: size as u64,
                    created_at: e.created_at,
                    last_accessed: e.last_accessed.load(Ordering::Relaxed),
                    tag: e.tag.clone(),
                }
            })
            .collect();

        entries.sort_by(|a, b| a.last_accessed.cmp(&b.last_accessed));
        Ok(entries.into_iter().take(limit).collect())
    }

    async fn get_entries_older_than(&self, timestamp: i64) -> Result<Vec<KvEntryMetadata>> {
        let mut entries: Vec<_> = self
            .entries
            .iter()
            .filter(|e| e.last_accessed.load(Ordering::Relaxed) < timestamp)
            .map(|e| {
                let size: usize = e.value.entries.iter().map(|(k, v)| k.len() + v.len()).sum();
                KvEntryMetadata {
                    key: e.key().clone(),
                    size: size as u64,
                    created_at: e.created_at,
                    last_accessed: e.last_accessed.load(Ordering::Relaxed),
                    tag: e.tag.clone(),
                }
            })
            .collect();

        entries.sort_by(|a, b| a.last_accessed.cmp(&b.last_accessed));
        Ok(entries)
    }

    async fn delete_by_tag(&self, tag: &str) -> Result<usize> {
        let keys_to_delete: Vec<_> = self
            .entries
            .iter()
            .filter(|e| e.tag.as_deref() == Some(tag))
            .map(|e| e.key().clone())
            .collect();

        let count = keys_to_delete.len();
        for key in keys_to_delete {
            self.entries.remove(&key);
        }

        Ok(count)
    }

    async fn total_size(&self) -> Result<u64> {
        Ok(self
            .entries
            .iter()
            .map(|e| {
                e.value
                    .entries
                    .iter()
                    .map(|(k, v)| k.len() + v.len())
                    .sum::<usize>() as u64
            })
            .sum())
    }

    async fn count(&self) -> Result<u64> {
        Ok(self.entries.len() as u64)
    }

    async fn touch(&self, key: &[u8]) -> Result<()> {
        if let Some(entry) = self.entries.get(key) {
            let now = chrono::Utc::now().timestamp();
            entry.last_accessed.store(now, Ordering::Relaxed);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_memory_cas_blob() {
        let temp_dir = TempDir::new().unwrap();
        let store = MemoryCasStore::new(temp_dir.path().join("exports"));

        let data = b"Hello, World!";
        let (id, result) = store.save_blob(data, None).await.unwrap();
        assert_eq!(result, PutResult::Created);

        let loaded = store.load_blob(&id).await.unwrap().unwrap();
        assert_eq!(loaded, data);
    }

    #[tokio::test]
    async fn test_memory_cas_object() {
        let temp_dir = TempDir::new().unwrap();
        let store = MemoryCasStore::new(temp_dir.path().join("exports"));

        let (ref_id, _) = store.save_blob(b"ref", None).await.unwrap();
        let object = CasObject {
            data: b"object data".to_vec(),
            references: vec![ref_id],
        };

        let (id, result) = store.put_object(&object, None).await.unwrap();
        assert_eq!(result, PutResult::Created);

        let loaded = store.get_object(&id).await.unwrap().unwrap();
        assert_eq!(loaded.data, object.data);
        assert_eq!(loaded.references.len(), 1);
    }

    #[tokio::test]
    async fn test_memory_kv() {
        let store = MemoryKvStore::new(false);

        let key = b"test_key";
        let mut entries = HashMap::new();
        entries.insert("output".to_string(), b"id".to_vec());
        let value = KvValue { entries };

        let result = store.put(key, &value, None).await.unwrap();
        assert_eq!(result, PutResult::Created);

        let loaded = store.get(key).await.unwrap().unwrap();
        assert_eq!(loaded.entries.get("output").unwrap(), b"id");
    }
}
