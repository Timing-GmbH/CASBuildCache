//! SQLite-based Key-Value storage backend
//!
//! Used for the action cache (mapping action fingerprints to outputs).

use crate::error::{Error, Result};
use crate::storage::{KvEntryMetadata, KvStore, KvValue, PutResult};
use async_trait::async_trait;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::task::spawn_blocking;

/// SQLite-based Key-Value store
pub struct SqliteKvStore {
    /// SQLite connection (protected by Mutex for thread safety)
    db: Arc<Mutex<Connection>>,
    /// Whether to use strict mode (reject conflicting values for same key)
    strict_mode: bool,
}

impl SqliteKvStore {
    /// Create a new SQLite KV store
    pub fn new(db_path: PathBuf, strict_mode: bool) -> Result<Self> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let conn = Connection::open(&db_path)?;

        // Enable WAL mode and optimize for our use case
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA cache_size=-64000;
             PRAGMA temp_store=MEMORY;",
        )?;

        // Create table for key-value entries
        conn.execute(
            "CREATE TABLE IF NOT EXISTS kv_entries (
                key BLOB PRIMARY KEY,
                value BLOB NOT NULL,
                size INTEGER NOT NULL,
                created_at INTEGER NOT NULL,
                last_accessed INTEGER NOT NULL,
                tag TEXT
            )",
            [],
        )?;

        // Create indexes
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_kv_last_accessed ON kv_entries(last_accessed)",
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_kv_tag ON kv_entries(tag)",
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_kv_created_at ON kv_entries(created_at)",
            [],
        )?;

        Ok(Self {
            db: Arc::new(Mutex::new(conn)),
            strict_mode,
        })
    }

    /// Serialize a KvValue to bytes
    fn serialize_value(value: &KvValue) -> Result<Vec<u8>> {
        // Simple format: number of entries (4 bytes) followed by
        // for each entry: key_len (4 bytes), key, value_len (4 bytes), value
        let mut data = Vec::new();

        let num_entries = value.entries.len() as u32;
        data.extend_from_slice(&num_entries.to_le_bytes());

        for (key, val) in &value.entries {
            let key_bytes = key.as_bytes();
            data.extend_from_slice(&(key_bytes.len() as u32).to_le_bytes());
            data.extend_from_slice(key_bytes);
            data.extend_from_slice(&(val.len() as u32).to_le_bytes());
            data.extend_from_slice(val);
        }

        Ok(data)
    }

    /// Deserialize bytes to a KvValue
    fn deserialize_value(data: &[u8]) -> Result<KvValue> {
        if data.len() < 4 {
            return Err(Error::Storage("Value data too short".to_string()));
        }

        let num_entries = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
        let mut entries = HashMap::new();
        let mut offset = 4;

        for _ in 0..num_entries {
            if offset + 4 > data.len() {
                return Err(Error::Storage("Truncated value data".to_string()));
            }

            let key_len =
                u32::from_le_bytes([data[offset], data[offset + 1], data[offset + 2], data[offset + 3]])
                    as usize;
            offset += 4;

            if offset + key_len > data.len() {
                return Err(Error::Storage("Truncated key".to_string()));
            }

            let key = String::from_utf8(data[offset..offset + key_len].to_vec())
                .map_err(|e| Error::Storage(format!("Invalid key encoding: {}", e)))?;
            offset += key_len;

            if offset + 4 > data.len() {
                return Err(Error::Storage("Truncated value length".to_string()));
            }

            let val_len =
                u32::from_le_bytes([data[offset], data[offset + 1], data[offset + 2], data[offset + 3]])
                    as usize;
            offset += 4;

            if offset + val_len > data.len() {
                return Err(Error::Storage("Truncated value".to_string()));
            }

            let val = data[offset..offset + val_len].to_vec();
            offset += val_len;

            entries.insert(key, val);
        }

        Ok(KvValue { entries })
    }
}

#[async_trait]
impl KvStore for SqliteKvStore {
    async fn get(&self, key: &[u8]) -> Result<Option<KvValue>> {
        let db = self.db.clone();
        let key_owned = key.to_vec();

        let result = spawn_blocking(move || -> Result<Option<KvValue>> {
            let db = db.lock().unwrap();

            let result: Option<Vec<u8>> = db
                .query_row(
                    "SELECT value FROM kv_entries WHERE key = ?",
                    params![&key_owned],
                    |row| row.get(0),
                )
                .optional()?;

            if let Some(data) = result {
                // Update last accessed time
                let now = chrono::Utc::now().timestamp();
                let _ = db.execute(
                    "UPDATE kv_entries SET last_accessed = ? WHERE key = ?",
                    params![now, &key_owned],
                );

                return Ok(Some(Self::deserialize_value(&data)?));
            }

            Ok(None)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        Ok(result)
    }

    async fn put(&self, key: &[u8], value: &KvValue, tag: Option<&str>) -> Result<PutResult> {
        let db = self.db.clone();
        let key_owned = key.to_vec();
        let serialized = Self::serialize_value(value)?;
        let tag_owned = tag.map(|t| t.to_string());
        let strict_mode = self.strict_mode;

        spawn_blocking(move || {
            let db = db.lock().unwrap();
            let now = chrono::Utc::now().timestamp();

            // Check if entry already exists
            let existing: Option<Vec<u8>> = db
                .query_row(
                    "SELECT value FROM kv_entries WHERE key = ?",
                    params![&key_owned],
                    |row| row.get(0),
                )
                .optional()?;

            if let Some(existing_data) = existing {
                // In strict mode, reject different values for same key
                if strict_mode && existing_data != serialized {
                    return Err(Error::KeyConflict);
                }

                // Update last accessed time (lenient mode: keep original value)
                db.execute(
                    "UPDATE kv_entries SET last_accessed = ? WHERE key = ?",
                    params![now, &key_owned],
                )?;

                return Ok(PutResult::AlreadyExists);
            }

            // Insert new entry
            db.execute(
                "INSERT INTO kv_entries (key, value, size, created_at, last_accessed, tag)
                 VALUES (?, ?, ?, ?, ?, ?)",
                params![&key_owned, &serialized, serialized.len() as i64, now, now, tag_owned],
            )?;

            Ok(PutResult::Created)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn delete(&self, key: &[u8]) -> Result<bool> {
        let db = self.db.clone();
        let key_owned = key.to_vec();

        spawn_blocking(move || {
            let db = db.lock().unwrap();
            let deleted = db.execute("DELETE FROM kv_entries WHERE key = ?", params![&key_owned])?;
            Ok(deleted > 0)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn exists(&self, key: &[u8]) -> Result<bool> {
        let db = self.db.clone();
        let key_owned = key.to_vec();

        spawn_blocking(move || {
            let db = db.lock().unwrap();
            let exists: bool = db
                .query_row(
                    "SELECT 1 FROM kv_entries WHERE key = ?",
                    params![&key_owned],
                    |_| Ok(true),
                )
                .optional()?
                .unwrap_or(false);
            Ok(exists)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn get_metadata(&self, key: &[u8]) -> Result<Option<KvEntryMetadata>> {
        let db = self.db.clone();
        let key_owned = key.to_vec();

        spawn_blocking(move || {
            let db = db.lock().unwrap();

            let result = db
                .query_row(
                    "SELECT key, size, created_at, last_accessed, tag FROM kv_entries WHERE key = ?",
                    params![&key_owned],
                    |row| {
                        Ok((
                            row.get::<_, Vec<u8>>(0)?,
                            row.get::<_, i64>(1)? as u64,
                            row.get::<_, i64>(2)?,
                            row.get::<_, i64>(3)?,
                            row.get::<_, Option<String>>(4)?,
                        ))
                    },
                )
                .optional()?;

            match result {
                Some((key, size, created_at, last_accessed, tag)) => Ok(Some(KvEntryMetadata {
                    key,
                    size,
                    created_at,
                    last_accessed,
                    tag,
                })),
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn list(
        &self,
        tag: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<KvEntryMetadata>> {
        let db = self.db.clone();
        let tag_owned = tag.map(|t| t.to_string());

        let raw_entries = spawn_blocking(move || {
            let db = db.lock().unwrap();

            let query = if tag_owned.is_some() {
                "SELECT key, size, created_at, last_accessed, tag FROM kv_entries WHERE tag = ? ORDER BY last_accessed DESC LIMIT ? OFFSET ?"
            } else {
                "SELECT key, size, created_at, last_accessed, tag FROM kv_entries ORDER BY last_accessed DESC LIMIT ? OFFSET ?"
            };

            let mut stmt = db.prepare(query)?;

            let mut rows = if let Some(ref t) = tag_owned {
                stmt.query(params![t, limit as i64, offset as i64])?
            } else {
                stmt.query(params![limit as i64, offset as i64])?
            };

            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                entries.push((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, i64>(1)? as u64,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ));
            }
            Ok::<_, Error>(entries)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        let mut entries = Vec::new();
        for (key, size, created_at, last_accessed, tag) in raw_entries {
            entries.push(KvEntryMetadata {
                key,
                size,
                created_at,
                last_accessed,
                tag,
            });
        }

        Ok(entries)
    }

    async fn get_lru_entries(&self, limit: usize) -> Result<Vec<KvEntryMetadata>> {
        let db = self.db.clone();

        let raw_entries = spawn_blocking(move || {
            let db = db.lock().unwrap();

            let mut stmt = db.prepare(
                "SELECT key, size, created_at, last_accessed, tag FROM kv_entries ORDER BY last_accessed ASC LIMIT ?",
            )?;

            let mut rows = stmt.query(params![limit as i64])?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                entries.push((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, i64>(1)? as u64,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ));
            }
            Ok::<_, Error>(entries)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        let mut entries = Vec::new();
        for (key, size, created_at, last_accessed, tag) in raw_entries {
            entries.push(KvEntryMetadata {
                key,
                size,
                created_at,
                last_accessed,
                tag,
            });
        }

        Ok(entries)
    }

    async fn get_entries_older_than(&self, timestamp: i64) -> Result<Vec<KvEntryMetadata>> {
        let db = self.db.clone();

        let raw_entries = spawn_blocking(move || {
            let db = db.lock().unwrap();

            let mut stmt = db.prepare(
                "SELECT key, size, created_at, last_accessed, tag FROM kv_entries WHERE last_accessed < ? ORDER BY last_accessed ASC",
            )?;

            let mut rows = stmt.query(params![timestamp])?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                entries.push((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, i64>(1)? as u64,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ));
            }
            Ok::<_, Error>(entries)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        let mut entries = Vec::new();
        for (key, size, created_at, last_accessed, tag) in raw_entries {
            entries.push(KvEntryMetadata {
                key,
                size,
                created_at,
                last_accessed,
                tag,
            });
        }

        Ok(entries)
    }

    async fn delete_by_tag(&self, tag: &str) -> Result<usize> {
        let db = self.db.clone();
        let tag_owned = tag.to_string();

        spawn_blocking(move || {
            let db = db.lock().unwrap();
            let deleted = db.execute("DELETE FROM kv_entries WHERE tag = ?", params![&tag_owned])?;
            Ok(deleted)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn total_size(&self) -> Result<u64> {
        let db = self.db.clone();

        spawn_blocking(move || {
            let db = db.lock().unwrap();
            let size: i64 = db.query_row(
                "SELECT COALESCE(SUM(size), 0) FROM kv_entries",
                [],
                |row| row.get(0),
            )?;
            Ok(size as u64)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn count(&self) -> Result<u64> {
        let db = self.db.clone();

        spawn_blocking(move || {
            let db = db.lock().unwrap();
            let count: i64 =
                db.query_row("SELECT COUNT(*) FROM kv_entries", [], |row| row.get(0))?;
            Ok(count as u64)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn touch(&self, key: &[u8]) -> Result<()> {
        let db = self.db.clone();
        let key_owned = key.to_vec();

        spawn_blocking(move || {
            let db = db.lock().unwrap();
            let now = chrono::Utc::now().timestamp();
            db.execute(
                "UPDATE kv_entries SET last_accessed = ? WHERE key = ?",
                params![now, &key_owned],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    async fn create_test_store() -> (SqliteKvStore, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let store = SqliteKvStore::new(temp_dir.path().join("kv.db"), false).unwrap();
        (store, temp_dir)
    }

    #[tokio::test]
    async fn test_put_and_get() {
        let (store, _temp) = create_test_store().await;

        let key = b"test_key";
        let mut entries = HashMap::new();
        entries.insert("output".to_string(), b"some_cas_id".to_vec());
        entries.insert("diagnostics".to_string(), b"diag_id".to_vec());

        let value = KvValue { entries };

        let result = store.put(key, &value, None).await.unwrap();
        assert_eq!(result, PutResult::Created);

        let loaded = store.get(key).await.unwrap().unwrap();
        assert_eq!(loaded.entries.len(), 2);
        assert_eq!(loaded.entries.get("output").unwrap(), b"some_cas_id");
    }

    #[tokio::test]
    async fn test_put_idempotent() {
        let (store, _temp) = create_test_store().await;

        let key = b"test_key";
        let mut entries = HashMap::new();
        entries.insert("output".to_string(), b"id".to_vec());
        let value = KvValue { entries };

        let result1 = store.put(key, &value, None).await.unwrap();
        let result2 = store.put(key, &value, None).await.unwrap();

        assert_eq!(result1, PutResult::Created);
        assert_eq!(result2, PutResult::AlreadyExists);
    }

    #[tokio::test]
    async fn test_strict_mode_conflict() {
        let temp_dir = TempDir::new().unwrap();
        let store = SqliteKvStore::new(temp_dir.path().join("kv.db"), true).unwrap();

        let key = b"test_key";

        let mut entries1 = HashMap::new();
        entries1.insert("output".to_string(), b"id1".to_vec());
        let value1 = KvValue { entries: entries1 };

        let mut entries2 = HashMap::new();
        entries2.insert("output".to_string(), b"id2".to_vec());
        let value2 = KvValue { entries: entries2 };

        store.put(key, &value1, None).await.unwrap();
        let result = store.put(key, &value2, None).await;

        assert!(matches!(result, Err(Error::KeyConflict)));
    }

    #[tokio::test]
    async fn test_delete() {
        let (store, _temp) = create_test_store().await;

        let key = b"test_key";
        let mut entries = HashMap::new();
        entries.insert("output".to_string(), b"id".to_vec());
        let value = KvValue { entries };

        store.put(key, &value, None).await.unwrap();
        assert!(store.exists(key).await.unwrap());

        assert!(store.delete(key).await.unwrap());
        assert!(!store.exists(key).await.unwrap());
    }

    #[tokio::test]
    async fn test_tag_operations() {
        let (store, _temp) = create_test_store().await;

        let mut entries = HashMap::new();
        entries.insert("output".to_string(), b"id".to_vec());
        let value = KvValue { entries };

        store
            .put(b"key1", &value, Some("project-a"))
            .await
            .unwrap();
        store
            .put(b"key2", &value, Some("project-a"))
            .await
            .unwrap();
        store
            .put(b"key3", &value, Some("project-b"))
            .await
            .unwrap();

        // List by tag
        let project_a = store.list(Some("project-a"), 100, 0).await.unwrap();
        assert_eq!(project_a.len(), 2);

        // Delete by tag
        let deleted = store.delete_by_tag("project-a").await.unwrap();
        assert_eq!(deleted, 2);

        assert!(!store.exists(b"key1").await.unwrap());
        assert!(!store.exists(b"key2").await.unwrap());
        assert!(store.exists(b"key3").await.unwrap());
    }
}
