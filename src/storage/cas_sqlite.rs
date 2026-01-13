//! SQLite-based CAS storage backend
//!
//! Stores all CAS data directly in a SQLite database.
//! Good for smaller caches or when you want everything in one place.

use crate::error::{Error, Result};
use crate::hash::{hash_blob, hash_object, verify_blob, verify_object, CasId};
use crate::storage::{CasEntryMetadata, CasObject, CasStore, PutResult};
use async_trait::async_trait;
use rusqlite::{params, Connection, OptionalExtension};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::task::spawn_blocking;
use uuid::Uuid;

/// SQLite-based CAS storage
pub struct SqliteCasStore {
    /// SQLite connection (protected by Mutex for thread safety)
    db: Arc<Mutex<Connection>>,
    /// Export directory for write_to_disk operations (reserved for future use)
    _export_dir: PathBuf,
    /// Whether to verify hashes on read
    verify_on_read: bool,
}

impl SqliteCasStore {
    /// Create a new SQLite CAS store
    pub fn new(db_path: PathBuf, export_dir: PathBuf, verify_on_read: bool) -> Result<Self> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::create_dir_all(&export_dir)?;

        let conn = Connection::open(&db_path)?;

        // Enable WAL mode and optimize for our use case
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA cache_size=-64000;
             PRAGMA temp_store=MEMORY;",
        )?;

        // Create tables
        conn.execute(
            "CREATE TABLE IF NOT EXISTS cas_blobs (
                id BLOB PRIMARY KEY,
                data BLOB NOT NULL,
                size INTEGER NOT NULL,
                created_at INTEGER NOT NULL,
                last_accessed INTEGER NOT NULL,
                tag TEXT
            )",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS cas_objects (
                id BLOB PRIMARY KEY,
                data BLOB NOT NULL,
                size INTEGER NOT NULL,
                created_at INTEGER NOT NULL,
                last_accessed INTEGER NOT NULL,
                tag TEXT
            )",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS cas_references (
                object_id BLOB NOT NULL,
                ref_id BLOB NOT NULL,
                ref_order INTEGER NOT NULL,
                PRIMARY KEY (object_id, ref_order),
                FOREIGN KEY (object_id) REFERENCES cas_objects(id) ON DELETE CASCADE
            )",
            [],
        )?;

        // Create indexes
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_blobs_last_accessed ON cas_blobs(last_accessed)",
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_objects_last_accessed ON cas_objects(last_accessed)",
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_blobs_tag ON cas_blobs(tag)",
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_objects_tag ON cas_objects(tag)",
            [],
        )?;

        Ok(Self {
            db: Arc::new(Mutex::new(conn)),
            _export_dir: export_dir,
            verify_on_read,
        })
    }
}

#[async_trait]
impl CasStore for SqliteCasStore {
    async fn save_blob(&self, data: &[u8], tag: Option<&str>) -> Result<(CasId, PutResult)> {
        let id = hash_blob(data);
        let db = self.db.clone();
        let id_bytes = id.as_bytes().to_vec();
        let data_owned = data.to_vec();
        let tag_owned = tag.map(|t| t.to_string());

        let result = spawn_blocking(move || -> Result<PutResult> {
            let db = db.lock().unwrap();
            let now = chrono::Utc::now().timestamp();

            // Check if already exists
            let existing: Option<i64> = db
                .query_row(
                    "SELECT created_at FROM cas_blobs WHERE id = ?",
                    params![&id_bytes],
                    |row| row.get(0),
                )
                .optional()?;

            if existing.is_some() {
                db.execute(
                    "UPDATE cas_blobs SET last_accessed = ? WHERE id = ?",
                    params![now, &id_bytes],
                )?;
                return Ok(PutResult::AlreadyExists);
            }

            db.execute(
                "INSERT INTO cas_blobs (id, data, size, created_at, last_accessed, tag)
                 VALUES (?, ?, ?, ?, ?, ?)",
                params![&id_bytes, &data_owned, data_owned.len() as i64, now, now, tag_owned],
            )?;

            Ok(PutResult::Created)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        Ok((id, result))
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
        let db = self.db.clone();
        let id_bytes = id.as_bytes().to_vec();
        let id_clone = id.clone();
        let verify_on_read = self.verify_on_read;

        spawn_blocking(move || {
            let db = db.lock().unwrap();

            let result: Option<Vec<u8>> = db
                .query_row(
                    "SELECT data FROM cas_blobs WHERE id = ?",
                    params![&id_bytes],
                    |row| row.get(0),
                )
                .optional()?;

            if let Some(data) = result {
                if verify_on_read && !verify_blob(&data, &id_clone) {
                    db.execute(
                        "DELETE FROM cas_blobs WHERE id = ?",
                        params![&id_bytes],
                    )?;
                    return Ok(None);
                }

                let now = chrono::Utc::now().timestamp();
                let _ = db.execute(
                    "UPDATE cas_blobs SET last_accessed = ? WHERE id = ?",
                    params![now, &id_bytes],
                );

                return Ok(Some(data));
            }

            Ok(None)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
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
        let db = self.db.clone();
        let id_bytes = id.as_bytes().to_vec();
        let data_owned = object.data.clone();
        let refs_owned: Vec<Vec<u8>> = object.references.iter().map(|r| r.as_bytes().to_vec()).collect();
        let tag_owned = tag.map(|t| t.to_string());

        let result = spawn_blocking(move || -> Result<PutResult> {
            let db = db.lock().unwrap();
            let now = chrono::Utc::now().timestamp();

            // Check if already exists
            let existing: Option<i64> = db
                .query_row(
                    "SELECT created_at FROM cas_objects WHERE id = ?",
                    params![&id_bytes],
                    |row| row.get(0),
                )
                .optional()?;

            if existing.is_some() {
                db.execute(
                    "UPDATE cas_objects SET last_accessed = ? WHERE id = ?",
                    params![now, &id_bytes],
                )?;
                return Ok(PutResult::AlreadyExists);
            }

            // Insert object
            db.execute(
                "INSERT INTO cas_objects (id, data, size, created_at, last_accessed, tag)
                 VALUES (?, ?, ?, ?, ?, ?)",
                params![
                    &id_bytes,
                    &data_owned,
                    data_owned.len() as i64,
                    now,
                    now,
                    tag_owned
                ],
            )?;

            // Insert references
            for (i, ref_bytes) in refs_owned.iter().enumerate() {
                db.execute(
                    "INSERT INTO cas_references (object_id, ref_id, ref_order) VALUES (?, ?, ?)",
                    params![&id_bytes, ref_bytes, i as i64],
                )?;
            }

            Ok(PutResult::Created)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        Ok((id, result))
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
        let db = self.db.clone();
        let id_bytes = id.as_bytes().to_vec();
        let id_clone = id.clone();
        let verify_on_read = self.verify_on_read;

        spawn_blocking(move || {
            let db = db.lock().unwrap();

            let data: Option<Vec<u8>> = db
                .query_row(
                    "SELECT data FROM cas_objects WHERE id = ?",
                    params![&id_bytes],
                    |row| row.get(0),
                )
                .optional()?;

            if let Some(data) = data {
                // Get references
                let mut stmt =
                    db.prepare("SELECT ref_id FROM cas_references WHERE object_id = ? ORDER BY ref_order")?;
                let mut rows = stmt.query(params![&id_bytes])?;
                let mut refs = Vec::new();
                while let Some(row) = rows.next()? {
                    let ref_bytes: Vec<u8> = row.get(0)?;
                    if let Ok(ref_id) = CasId::from_bytes(&ref_bytes) {
                        refs.push(ref_id);
                    }
                }

                if verify_on_read && !verify_object(&data, &refs, &id_clone) {
                    db.execute(
                        "DELETE FROM cas_objects WHERE id = ?",
                        params![&id_bytes],
                    )?;
                    db.execute(
                        "DELETE FROM cas_references WHERE object_id = ?",
                        params![&id_bytes],
                    )?;
                    return Ok(None);
                }

                let now = chrono::Utc::now().timestamp();
                let _ = db.execute(
                    "UPDATE cas_objects SET last_accessed = ? WHERE id = ?",
                    params![now, &id_bytes],
                );

                return Ok(Some(CasObject {
                    data,
                    references: refs,
                }));
            }

            Ok(None)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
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
        let db = self.db.clone();
        let id_bytes = id.as_bytes().to_vec();

        spawn_blocking(move || {
            let db = db.lock().unwrap();

            // Check both tables
            let in_blobs: bool = db
                .query_row(
                    "SELECT 1 FROM cas_blobs WHERE id = ?",
                    params![&id_bytes],
                    |_| Ok(true),
                )
                .optional()?
                .unwrap_or(false);

            if in_blobs {
                return Ok(true);
            }

            let in_objects: bool = db
                .query_row(
                    "SELECT 1 FROM cas_objects WHERE id = ?",
                    params![&id_bytes],
                    |_| Ok(true),
                )
                .optional()?
                .unwrap_or(false);

            Ok(in_objects)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn delete(&self, id: &CasId) -> Result<bool> {
        let db = self.db.clone();
        let id_bytes = id.as_bytes().to_vec();

        spawn_blocking(move || {
            let db = db.lock().unwrap();

            let deleted_blobs =
                db.execute("DELETE FROM cas_blobs WHERE id = ?", params![&id_bytes])?;
            let _deleted_refs = db.execute(
                "DELETE FROM cas_references WHERE object_id = ?",
                params![&id_bytes],
            )?;
            let deleted_objects =
                db.execute("DELETE FROM cas_objects WHERE id = ?", params![&id_bytes])?;

            Ok(deleted_blobs > 0 || deleted_objects > 0)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn get_metadata(&self, id: &CasId) -> Result<Option<CasEntryMetadata>> {
        let db = self.db.clone();
        let id_bytes = id.as_bytes().to_vec();
        let id_clone = id.clone();

        spawn_blocking(move || {
            let db = db.lock().unwrap();

            // Try blobs first
            let blob_result = db
                .query_row(
                    "SELECT size, created_at, last_accessed, tag FROM cas_blobs WHERE id = ?",
                    params![&id_bytes],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)? as u64,
                            row.get::<_, i64>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, Option<String>>(3)?,
                        ))
                    },
                )
                .optional()?;

            if let Some((size, created_at, last_accessed, tag)) = blob_result {
                return Ok(Some(CasEntryMetadata {
                    id: id_clone,
                    size,
                    is_object: false,
                    num_references: 0,
                    created_at,
                    last_accessed,
                    tag,
                }));
            }

            // Try objects
            let obj_result = db
                .query_row(
                    "SELECT size, created_at, last_accessed, tag FROM cas_objects WHERE id = ?",
                    params![&id_bytes],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)? as u64,
                            row.get::<_, i64>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, Option<String>>(3)?,
                        ))
                    },
                )
                .optional()?;

            if let Some((size, created_at, last_accessed, tag)) = obj_result {
                let num_refs: i64 = db.query_row(
                    "SELECT COUNT(*) FROM cas_references WHERE object_id = ?",
                    params![&id_bytes],
                    |row| row.get(0),
                )?;

                return Ok(Some(CasEntryMetadata {
                    id: id_clone,
                    size,
                    is_object: true,
                    num_references: num_refs as usize,
                    created_at,
                    last_accessed,
                    tag,
                }));
            }

            Ok(None)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn list(
        &self,
        tag: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<CasEntryMetadata>> {
        let db = self.db.clone();
        let tag_owned = tag.map(|t| t.to_string());

        // Collect all data in one spawn_blocking call including num_refs for objects
        let all_entries = spawn_blocking(move || {
            let db = db.lock().unwrap();

            // Query blobs
            let blob_query = if tag_owned.is_some() {
                "SELECT id, size, created_at, last_accessed, tag FROM cas_blobs WHERE tag = ? ORDER BY last_accessed DESC LIMIT ? OFFSET ?"
            } else {
                "SELECT id, size, created_at, last_accessed, tag FROM cas_blobs ORDER BY last_accessed DESC LIMIT ? OFFSET ?"
            };

            let mut stmt = db.prepare(blob_query)?;
            let mut rows = if let Some(ref t) = tag_owned {
                stmt.query(params![t, limit as i64, offset as i64])?
            } else {
                stmt.query(params![limit as i64, offset as i64])?
            };

            let mut blob_entries = Vec::new();
            while let Some(row) = rows.next()? {
                let id_bytes: Vec<u8> = row.get(0)?;
                blob_entries.push((
                    id_bytes,
                    row.get::<_, i64>(1)? as u64,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ));
            }
            drop(rows);
            drop(stmt);

            // Query objects (if we haven't hit the limit)
            let mut object_entries = Vec::new();
            if blob_entries.len() < limit {
                let remaining = limit - blob_entries.len();
                let obj_query = if tag_owned.is_some() {
                    "SELECT id, size, created_at, last_accessed, tag FROM cas_objects WHERE tag = ? ORDER BY last_accessed DESC LIMIT ? OFFSET ?"
                } else {
                    "SELECT id, size, created_at, last_accessed, tag FROM cas_objects ORDER BY last_accessed DESC LIMIT ? OFFSET ?"
                };

                let mut stmt = db.prepare(obj_query)?;
                let mut rows = if let Some(ref t) = tag_owned {
                    stmt.query(params![t, remaining as i64, 0i64])?
                } else {
                    stmt.query(params![remaining as i64, 0i64])?
                };

                while let Some(row) = rows.next()? {
                    let id_bytes: Vec<u8> = row.get(0)?;
                    // Get num_refs for this object
                    let num_refs: i64 = db.query_row(
                        "SELECT COUNT(*) FROM cas_references WHERE object_id = ?",
                        params![&id_bytes],
                        |row| row.get(0),
                    )?;
                    object_entries.push((
                        id_bytes,
                        row.get::<_, i64>(1)? as u64,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        num_refs as usize,
                    ));
                }
            }

            Ok::<_, Error>((blob_entries, object_entries))
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        let (blob_entries, object_entries) = all_entries;
        let mut entries = Vec::new();

        for (id_bytes, size, created_at, last_accessed, tag) in blob_entries {
            entries.push(CasEntryMetadata {
                id: CasId::from_bytes(&id_bytes)?,
                size,
                is_object: false,
                num_references: 0,
                created_at,
                last_accessed,
                tag,
            });
        }

        for (id_bytes, size, created_at, last_accessed, tag, num_refs) in object_entries {
            entries.push(CasEntryMetadata {
                id: CasId::from_bytes(&id_bytes)?,
                size,
                is_object: true,
                num_references: num_refs,
                created_at,
                last_accessed,
                tag,
            });
        }

        Ok(entries)
    }

    async fn get_lru_entries(&self, limit: usize) -> Result<Vec<CasEntryMetadata>> {
        let db = self.db.clone();

        let raw_entries = spawn_blocking(move || {
            let db = db.lock().unwrap();

            // Use UNION to get both blobs and objects sorted by last_accessed
            let query = "SELECT id, size, 0 as is_object, created_at, last_accessed, tag FROM cas_blobs
                         UNION ALL
                         SELECT id, size, 1 as is_object, created_at, last_accessed, tag FROM cas_objects
                         ORDER BY last_accessed ASC LIMIT ?";

            let mut stmt = db.prepare(query)?;
            let mut rows = stmt.query(params![limit as i64])?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                let id_bytes: Vec<u8> = row.get(0)?;
                let is_object = row.get::<_, i32>(2)? != 0;

                // Get num_refs for objects
                let num_refs = if is_object {
                    db.query_row(
                        "SELECT COUNT(*) FROM cas_references WHERE object_id = ?",
                        params![&id_bytes],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap_or(0) as usize
                } else {
                    0
                };

                entries.push((
                    id_bytes,
                    row.get::<_, i64>(1)? as u64,
                    is_object,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    num_refs,
                ));
            }
            Ok::<_, Error>(entries)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        let mut entries = Vec::new();
        for (id_bytes, size, is_object, created_at, last_accessed, tag, num_refs) in raw_entries {
            entries.push(CasEntryMetadata {
                id: CasId::from_bytes(&id_bytes)?,
                size,
                is_object,
                num_references: num_refs,
                created_at,
                last_accessed,
                tag,
            });
        }

        Ok(entries)
    }

    async fn get_entries_older_than(&self, timestamp: i64) -> Result<Vec<CasEntryMetadata>> {
        let db = self.db.clone();

        let raw_entries = spawn_blocking(move || {
            let db = db.lock().unwrap();

            let query = "SELECT id, size, 0 as is_object, created_at, last_accessed, tag FROM cas_blobs WHERE last_accessed < ?
                         UNION ALL
                         SELECT id, size, 1 as is_object, created_at, last_accessed, tag FROM cas_objects WHERE last_accessed < ?
                         ORDER BY last_accessed ASC";

            let mut stmt = db.prepare(query)?;
            let mut rows = stmt.query(params![timestamp, timestamp])?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                let id_bytes: Vec<u8> = row.get(0)?;
                let is_object = row.get::<_, i32>(2)? != 0;

                // Get num_refs for objects
                let num_refs = if is_object {
                    db.query_row(
                        "SELECT COUNT(*) FROM cas_references WHERE object_id = ?",
                        params![&id_bytes],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap_or(0) as usize
                } else {
                    0
                };

                entries.push((
                    id_bytes,
                    row.get::<_, i64>(1)? as u64,
                    is_object,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    num_refs,
                ));
            }
            Ok::<_, Error>(entries)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        let mut entries = Vec::new();
        for (id_bytes, size, is_object, created_at, last_accessed, tag, num_refs) in raw_entries {
            entries.push(CasEntryMetadata {
                id: CasId::from_bytes(&id_bytes)?,
                size,
                is_object,
                num_references: num_refs,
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

            // Delete references first (for objects being deleted)
            db.execute(
                "DELETE FROM cas_references WHERE object_id IN (SELECT id FROM cas_objects WHERE tag = ?)",
                params![&tag_owned],
            )?;

            let deleted_blobs =
                db.execute("DELETE FROM cas_blobs WHERE tag = ?", params![&tag_owned])?;
            let deleted_objects =
                db.execute("DELETE FROM cas_objects WHERE tag = ?", params![&tag_owned])?;

            Ok(deleted_blobs + deleted_objects)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn total_size(&self) -> Result<u64> {
        let db = self.db.clone();

        spawn_blocking(move || {
            let db = db.lock().unwrap();

            let blob_size: i64 =
                db.query_row("SELECT COALESCE(SUM(size), 0) FROM cas_blobs", [], |row| {
                    row.get(0)
                })?;

            let obj_size: i64 =
                db.query_row("SELECT COALESCE(SUM(size), 0) FROM cas_objects", [], |row| {
                    row.get(0)
                })?;

            Ok((blob_size + obj_size) as u64)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn count(&self) -> Result<u64> {
        let db = self.db.clone();

        spawn_blocking(move || {
            let db = db.lock().unwrap();

            let blob_count: i64 =
                db.query_row("SELECT COUNT(*) FROM cas_blobs", [], |row| row.get(0))?;
            let obj_count: i64 =
                db.query_row("SELECT COUNT(*) FROM cas_objects", [], |row| row.get(0))?;

            Ok((blob_count + obj_count) as u64)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))?
    }

    async fn touch(&self, id: &CasId) -> Result<()> {
        let db = self.db.clone();
        let id_bytes = id.as_bytes().to_vec();

        spawn_blocking(move || {
            let db = db.lock().unwrap();
            let now = chrono::Utc::now().timestamp();

            db.execute(
                "UPDATE cas_blobs SET last_accessed = ? WHERE id = ?",
                params![now, &id_bytes],
            )?;
            db.execute(
                "UPDATE cas_objects SET last_accessed = ? WHERE id = ?",
                params![now, &id_bytes],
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

    async fn create_test_store() -> (SqliteCasStore, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let store = SqliteCasStore::new(
            temp_dir.path().join("cas.db"),
            temp_dir.path().join("exports"),
            true,
        )
        .unwrap();
        (store, temp_dir)
    }

    #[tokio::test]
    async fn test_save_and_load_blob() {
        let (store, _temp) = create_test_store().await;

        let data = b"Hello, World!";
        let (id, result) = store.save_blob(data, None).await.unwrap();
        assert_eq!(result, PutResult::Created);

        let loaded = store.load_blob(&id).await.unwrap().unwrap();
        assert_eq!(loaded, data);
    }

    #[tokio::test]
    async fn test_save_and_load_object_with_refs() {
        let (store, _temp) = create_test_store().await;

        // Create blobs for references
        let (ref1, _) = store.save_blob(b"ref1", None).await.unwrap();
        let (ref2, _) = store.save_blob(b"ref2", None).await.unwrap();

        let object = CasObject {
            data: b"object data".to_vec(),
            references: vec![ref1, ref2],
        };

        let (id, _) = store.put_object(&object, None).await.unwrap();
        let loaded = store.get_object(&id).await.unwrap().unwrap();

        assert_eq!(loaded.data, object.data);
        assert_eq!(loaded.references.len(), 2);
    }
}
