//! File-based CAS storage backend
//!
//! Stores CAS entries as files in a multi-level directory structure:
//! cas/<prefix1>/<prefix2>/<full_hash>.blob  (for blobs)
//! cas/<prefix1>/<prefix2>/<full_hash>.obj   (for objects)
//!
//! Object files include a header with references followed by the blob data.

use crate::error::{Error, Result};
use crate::hash::{hash_blob, hash_object, verify_blob, verify_object, CasId, CAS_ID_LENGTH};
use crate::storage::{CasEntryMetadata, CasObject, CasStore, PutResult};
use async_trait::async_trait;
use rusqlite::{params, Connection, OptionalExtension};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::task::spawn_blocking;
use uuid::Uuid;

/// File-based CAS storage with SQLite metadata tracking
pub struct FileCasStore {
    /// Base directory for CAS files
    base_dir: PathBuf,
    /// Export directory for write_to_disk operations (reserved for future use)
    _export_dir: PathBuf,
    /// Number of directory levels (1-3)
    levels: u8,
    /// Whether to verify hashes on read
    verify_on_read: bool,
    /// SQLite connection for metadata (protected by Mutex for thread safety)
    metadata_db: Arc<Mutex<Connection>>,
}

impl FileCasStore {
    /// Create a new file-based CAS store
    pub fn new(
        base_dir: PathBuf,
        export_dir: PathBuf,
        levels: u8,
        verify_on_read: bool,
    ) -> Result<Self> {
        std::fs::create_dir_all(&base_dir)?;
        std::fs::create_dir_all(&export_dir)?;

        let db_path = base_dir.join("metadata.db");
        let conn = Connection::open(&db_path)?;

        // Enable WAL mode for better concurrent access
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;

        // Create metadata table
        conn.execute(
            "CREATE TABLE IF NOT EXISTS cas_entries (
                id BLOB PRIMARY KEY,
                size INTEGER NOT NULL,
                is_object INTEGER NOT NULL,
                num_references INTEGER NOT NULL,
                created_at INTEGER NOT NULL,
                last_accessed INTEGER NOT NULL,
                tag TEXT,
                file_path TEXT NOT NULL
            )",
            [],
        )?;

        // Create indexes
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_cas_last_accessed ON cas_entries(last_accessed)",
            [],
        )?;
        conn.execute("CREATE INDEX IF NOT EXISTS idx_cas_tag ON cas_entries(tag)", [])?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_cas_created_at ON cas_entries(created_at)",
            [],
        )?;

        Ok(Self {
            base_dir,
            _export_dir: export_dir,
            levels: levels.clamp(1, 3),
            verify_on_read,
            metadata_db: Arc::new(Mutex::new(conn)),
        })
    }

    /// Get the file path for a CAS ID
    fn get_path(&self, id: &CasId, is_object: bool) -> PathBuf {
        let ext = if is_object { "obj" } else { "blob" };
        let hex = id.to_hex();

        let mut path = self.base_dir.clone();

        // Add directory levels based on configuration
        if self.levels >= 1 {
            path.push(&hex[0..2]);
        }
        if self.levels >= 2 {
            path.push(&hex[2..4]);
        }
        if self.levels >= 3 {
            path.push(&hex[4..6]);
        }

        path.push(format!("{}.{}", hex, ext));
        path
    }

    /// Write data atomically to a file
    async fn atomic_write(&self, path: &Path, data: &[u8]) -> Result<()> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        // Write to temporary file first
        let temp_path = path.with_extension(format!("tmp.{}", Uuid::new_v4()));
        tokio::fs::write(&temp_path, data).await?;

        // Rename atomically
        match tokio::fs::rename(&temp_path, path).await {
            Ok(_) => Ok(()),
            Err(e) => {
                // Clean up temp file on failure
                let _ = tokio::fs::remove_file(&temp_path).await;
                Err(e.into())
            }
        }
    }

    /// Serialize a CAS object to bytes (header + references + data)
    fn serialize_object(object: &CasObject) -> Vec<u8> {
        // Format:
        // - 4 bytes: number of references (little endian)
        // - N * 32 bytes: reference IDs
        // - rest: blob data
        let num_refs = object.references.len() as u32;
        let header_size = 4 + (object.references.len() * CAS_ID_LENGTH);
        let mut data = Vec::with_capacity(header_size + object.data.len());

        data.extend_from_slice(&num_refs.to_le_bytes());
        for ref_id in &object.references {
            data.extend_from_slice(ref_id.as_bytes());
        }
        data.extend_from_slice(&object.data);

        data
    }

    /// Deserialize a CAS object from bytes
    fn deserialize_object(data: &[u8]) -> Result<CasObject> {
        if data.len() < 4 {
            return Err(Error::Storage("Object data too short".to_string()));
        }

        let num_refs = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
        let header_size = 4 + (num_refs * CAS_ID_LENGTH);

        if data.len() < header_size {
            return Err(Error::Storage("Object data truncated".to_string()));
        }

        let mut references = Vec::with_capacity(num_refs);
        for i in 0..num_refs {
            let start = 4 + (i * CAS_ID_LENGTH);
            let ref_id = CasId::from_bytes(&data[start..start + CAS_ID_LENGTH])?;
            references.push(ref_id);
        }

        let blob_data = data[header_size..].to_vec();

        Ok(CasObject {
            data: blob_data,
            references,
        })
    }

    /// Update metadata in the database (internal helper, called within spawn_blocking)
    fn update_metadata_sync(
        db: &Connection,
        id: &CasId,
        size: u64,
        is_object: bool,
        num_refs: usize,
        file_path: &Path,
        tag: Option<&str>,
    ) -> Result<PutResult> {
        let now = chrono::Utc::now().timestamp();

        // Check if entry already exists
        let existing: Option<i64> = db
            .query_row(
                "SELECT created_at FROM cas_entries WHERE id = ?",
                params![id.as_bytes()],
                |row| row.get(0),
            )
            .optional()?;

        if existing.is_some() {
            // Update last accessed time
            db.execute(
                "UPDATE cas_entries SET last_accessed = ? WHERE id = ?",
                params![now, id.as_bytes()],
            )?;
            return Ok(PutResult::AlreadyExists);
        }

        db.execute(
            "INSERT INTO cas_entries (id, size, is_object, num_references, created_at, last_accessed, tag, file_path)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                id.as_bytes(),
                size as i64,
                is_object as i32,
                num_refs as i64,
                now,
                now,
                tag,
                file_path.to_string_lossy().to_string()
            ],
        )?;

        Ok(PutResult::Created)
    }
}

#[async_trait]
impl CasStore for FileCasStore {
    async fn save_blob(&self, data: &[u8], tag: Option<&str>) -> Result<(CasId, PutResult)> {
        let id = hash_blob(data);
        let path = self.get_path(&id, false);
        let data_len = data.len() as u64;
        let tag_owned = tag.map(|t| t.to_string());

        // Check if already exists
        if path.exists() {
            let db = self.metadata_db.clone();
            let id_clone = id.clone();
            let path_clone = path.clone();
            let result = spawn_blocking(move || {
                let db = db.lock().unwrap();
                Self::update_metadata_sync(&db, &id_clone, data_len, false, 0, &path_clone, tag_owned.as_deref())
            })
            .await
            .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;
            return Ok((id, result));
        }

        self.atomic_write(&path, data).await?;

        let db = self.metadata_db.clone();
        let id_clone = id.clone();
        let path_clone = path.clone();
        let result = spawn_blocking(move || {
            let db = db.lock().unwrap();
            Self::update_metadata_sync(&db, &id_clone, data_len, false, 0, &path_clone, tag_owned.as_deref())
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
        let path = self.get_path(id, false);

        if !path.exists() {
            return Ok(None);
        }

        let data = tokio::fs::read(&path).await?;

        if self.verify_on_read && !verify_blob(&data, id) {
            // Corruption detected, delete and return not found
            let _ = tokio::fs::remove_file(&path).await;
            let db = self.metadata_db.clone();
            let id_bytes = id.as_bytes().to_vec();
            let _ = spawn_blocking(move || {
                let db = db.lock().unwrap();
                db.execute("DELETE FROM cas_entries WHERE id = ?", params![id_bytes])
            })
            .await;
            return Ok(None);
        }

        // Update last accessed time
        let db = self.metadata_db.clone();
        let id_bytes = id.as_bytes().to_vec();
        let _ = spawn_blocking(move || {
            let db = db.lock().unwrap();
            let now = chrono::Utc::now().timestamp();
            db.execute(
                "UPDATE cas_entries SET last_accessed = ? WHERE id = ?",
                params![now, id_bytes],
            )
        })
        .await;

        Ok(Some(data))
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
        let refs: Vec<CasId> = object.references.clone();
        let id = hash_object(&object.data, &refs);
        let path = self.get_path(&id, true);
        let data_len = object.data.len() as u64;
        let num_refs = object.references.len();
        let tag_owned = tag.map(|t| t.to_string());

        // Check if already exists
        if path.exists() {
            let db = self.metadata_db.clone();
            let id_clone = id.clone();
            let path_clone = path.clone();
            let result = spawn_blocking(move || {
                let db = db.lock().unwrap();
                Self::update_metadata_sync(&db, &id_clone, data_len, true, num_refs, &path_clone, tag_owned.as_deref())
            })
            .await
            .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;
            return Ok((id, result));
        }

        let serialized = Self::serialize_object(object);
        self.atomic_write(&path, &serialized).await?;

        let db = self.metadata_db.clone();
        let id_clone = id.clone();
        let path_clone = path.clone();
        let result = spawn_blocking(move || {
            let db = db.lock().unwrap();
            Self::update_metadata_sync(&db, &id_clone, data_len, true, num_refs, &path_clone, tag_owned.as_deref())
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
        let path = self.get_path(id, true);

        if !path.exists() {
            return Ok(None);
        }

        let data = tokio::fs::read(&path).await?;
        let object = Self::deserialize_object(&data)?;

        if self.verify_on_read && !verify_object(&object.data, &object.references, id) {
            // Corruption detected, delete and return not found
            let _ = tokio::fs::remove_file(&path).await;
            let db = self.metadata_db.clone();
            let id_bytes = id.as_bytes().to_vec();
            let _ = spawn_blocking(move || {
                let db = db.lock().unwrap();
                db.execute("DELETE FROM cas_entries WHERE id = ?", params![id_bytes])
            })
            .await;
            return Ok(None);
        }

        // Update last accessed time
        let db = self.metadata_db.clone();
        let id_bytes = id.as_bytes().to_vec();
        let _ = spawn_blocking(move || {
            let db = db.lock().unwrap();
            let now = chrono::Utc::now().timestamp();
            db.execute(
                "UPDATE cas_entries SET last_accessed = ? WHERE id = ?",
                params![now, id_bytes],
            )
        })
        .await;

        Ok(Some(object))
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
        // First check the database
        let db = self.metadata_db.clone();
        let id_bytes = id.as_bytes().to_vec();
        let exists: bool = spawn_blocking(move || {
            let db = db.lock().unwrap();
            db.query_row(
                "SELECT 1 FROM cas_entries WHERE id = ?",
                params![id_bytes],
                |_| Ok(true),
            )
            .optional()
            .map(|opt| opt.unwrap_or(false))
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        if !exists {
            return Ok(false);
        }

        // Verify file exists (check both blob and object paths)
        let blob_path = self.get_path(id, false);
        let obj_path = self.get_path(id, true);

        Ok(blob_path.exists() || obj_path.exists())
    }

    async fn delete(&self, id: &CasId) -> Result<bool> {
        let blob_path = self.get_path(id, false);
        let obj_path = self.get_path(id, true);

        let mut deleted = false;

        if blob_path.exists() {
            tokio::fs::remove_file(&blob_path).await?;
            deleted = true;
        }
        if obj_path.exists() {
            tokio::fs::remove_file(&obj_path).await?;
            deleted = true;
        }

        let db = self.metadata_db.clone();
        let id_bytes = id.as_bytes().to_vec();
        spawn_blocking(move || {
            let db = db.lock().unwrap();
            db.execute("DELETE FROM cas_entries WHERE id = ?", params![id_bytes])
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        Ok(deleted)
    }

    async fn get_metadata(&self, id: &CasId) -> Result<Option<CasEntryMetadata>> {
        let db = self.metadata_db.clone();
        let id_bytes = id.as_bytes().to_vec();

        let result = spawn_blocking(move || {
            let db = db.lock().unwrap();
            db.query_row(
                "SELECT id, size, is_object, num_references, created_at, last_accessed, tag
                 FROM cas_entries WHERE id = ?",
                params![id_bytes],
                |row| {
                    let id_bytes: Vec<u8> = row.get(0)?;
                    Ok((
                        id_bytes,
                        row.get::<_, i64>(1)? as u64,
                        row.get::<_, i32>(2)? != 0,
                        row.get::<_, i64>(3)? as usize,
                        row.get::<_, i64>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, Option<String>>(6)?,
                    ))
                },
            )
            .optional()
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        match result {
            Some((id_bytes, size, is_object, num_references, created_at, last_accessed, tag)) => {
                Ok(Some(CasEntryMetadata {
                    id: CasId::from_bytes(&id_bytes)?,
                    size,
                    is_object,
                    num_references,
                    created_at,
                    last_accessed,
                    tag,
                }))
            }
            None => Ok(None),
        }
    }

    async fn list(
        &self,
        tag: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<CasEntryMetadata>> {
        let db = self.metadata_db.clone();
        let tag_owned = tag.map(|t| t.to_string());

        let entries = spawn_blocking(move || {
            let db = db.lock().unwrap();
            let mut entries = Vec::new();

            if let Some(t) = tag_owned.as_deref() {
                let mut stmt = db.prepare(
                    "SELECT id, size, is_object, num_references, created_at, last_accessed, tag
                     FROM cas_entries WHERE tag = ? ORDER BY last_accessed DESC LIMIT ? OFFSET ?"
                )?;
                let mut rows = stmt.query(params![t, limit as i64, offset as i64])?;
                while let Some(row) = rows.next()? {
                    let id_bytes: Vec<u8> = row.get(0)?;
                    entries.push((
                        id_bytes,
                        row.get::<_, i64>(1)? as u64,
                        row.get::<_, i32>(2)? != 0,
                        row.get::<_, i64>(3)? as usize,
                        row.get::<_, i64>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, Option<String>>(6)?,
                    ));
                }
            } else {
                let mut stmt = db.prepare(
                    "SELECT id, size, is_object, num_references, created_at, last_accessed, tag
                     FROM cas_entries ORDER BY last_accessed DESC LIMIT ? OFFSET ?"
                )?;
                let mut rows = stmt.query(params![limit as i64, offset as i64])?;
                while let Some(row) = rows.next()? {
                    let id_bytes: Vec<u8> = row.get(0)?;
                    entries.push((
                        id_bytes,
                        row.get::<_, i64>(1)? as u64,
                        row.get::<_, i32>(2)? != 0,
                        row.get::<_, i64>(3)? as usize,
                        row.get::<_, i64>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, Option<String>>(6)?,
                    ));
                }
            }
            Ok::<_, Error>(entries)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        let mut result = Vec::new();
        for (id_bytes, size, is_object, num_references, created_at, last_accessed, tag) in entries {
            result.push(CasEntryMetadata {
                id: CasId::from_bytes(&id_bytes)?,
                size,
                is_object,
                num_references,
                created_at,
                last_accessed,
                tag,
            });
        }

        Ok(result)
    }

    async fn get_lru_entries(&self, limit: usize) -> Result<Vec<CasEntryMetadata>> {
        let db = self.metadata_db.clone();

        let entries = spawn_blocking(move || {
            let db = db.lock().unwrap();
            let mut stmt = db.prepare(
                "SELECT id, size, is_object, num_references, created_at, last_accessed, tag
                 FROM cas_entries ORDER BY last_accessed ASC LIMIT ?",
            )?;
            let mut rows = stmt.query(params![limit as i64])?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                let id_bytes: Vec<u8> = row.get(0)?;
                entries.push((
                    id_bytes,
                    row.get::<_, i64>(1)? as u64,
                    row.get::<_, i32>(2)? != 0,
                    row.get::<_, i64>(3)? as usize,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, Option<String>>(6)?,
                ));
            }
            Ok::<_, Error>(entries)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        let mut result = Vec::new();
        for (id_bytes, size, is_object, num_references, created_at, last_accessed, tag) in entries {
            result.push(CasEntryMetadata {
                id: CasId::from_bytes(&id_bytes)?,
                size,
                is_object,
                num_references,
                created_at,
                last_accessed,
                tag,
            });
        }

        Ok(result)
    }

    async fn get_entries_older_than(&self, timestamp: i64) -> Result<Vec<CasEntryMetadata>> {
        let db = self.metadata_db.clone();

        let entries = spawn_blocking(move || {
            let db = db.lock().unwrap();
            let mut stmt = db.prepare(
                "SELECT id, size, is_object, num_references, created_at, last_accessed, tag
                 FROM cas_entries WHERE last_accessed < ? ORDER BY last_accessed ASC",
            )?;

            let mut rows = stmt.query(params![timestamp])?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                let id_bytes: Vec<u8> = row.get(0)?;
                entries.push((
                    id_bytes,
                    row.get::<_, i64>(1)? as u64,
                    row.get::<_, i32>(2)? != 0,
                    row.get::<_, i64>(3)? as usize,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, Option<String>>(6)?,
                ));
            }
            Ok::<_, Error>(entries)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        let mut result = Vec::new();
        for (id_bytes, size, is_object, num_references, created_at, last_accessed, tag) in entries {
            result.push(CasEntryMetadata {
                id: CasId::from_bytes(&id_bytes)?,
                size,
                is_object,
                num_references,
                created_at,
                last_accessed,
                tag,
            });
        }

        Ok(result)
    }

    async fn delete_by_tag(&self, tag: &str) -> Result<usize> {
        // First get all files to delete
        let db = self.metadata_db.clone();
        let tag_owned = tag.to_string();

        let paths = spawn_blocking(move || {
            let db = db.lock().unwrap();
            let mut stmt = db.prepare("SELECT file_path FROM cas_entries WHERE tag = ?")?;
            let mut rows = stmt.query(params![tag_owned])?;
            let mut paths = Vec::new();
            while let Some(row) = rows.next()? {
                if let Ok(path) = row.get::<_, String>(0) {
                    paths.push(path);
                }
            }
            Ok::<_, Error>(paths)
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        // Delete files
        for path in &paths {
            let _ = tokio::fs::remove_file(path).await;
        }

        // Delete from database
        let db = self.metadata_db.clone();
        let tag_owned = tag.to_string();
        let count = spawn_blocking(move || {
            let db = db.lock().unwrap();
            db.execute("DELETE FROM cas_entries WHERE tag = ?", params![tag_owned])
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;

        Ok(count)
    }

    async fn total_size(&self) -> Result<u64> {
        let db = self.metadata_db.clone();
        let size: i64 = spawn_blocking(move || {
            let db = db.lock().unwrap();
            db.query_row("SELECT COALESCE(SUM(size), 0) FROM cas_entries", [], |row| {
                row.get(0)
            })
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;
        Ok(size as u64)
    }

    async fn count(&self) -> Result<u64> {
        let db = self.metadata_db.clone();
        let count: i64 = spawn_blocking(move || {
            let db = db.lock().unwrap();
            db.query_row("SELECT COUNT(*) FROM cas_entries", [], |row| row.get(0))
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;
        Ok(count as u64)
    }

    async fn touch(&self, id: &CasId) -> Result<()> {
        let db = self.metadata_db.clone();
        let id_bytes = id.as_bytes().to_vec();
        spawn_blocking(move || {
            let db = db.lock().unwrap();
            let now = chrono::Utc::now().timestamp();
            db.execute(
                "UPDATE cas_entries SET last_accessed = ? WHERE id = ?",
                params![now, id_bytes],
            )
        })
        .await
        .map_err(|e| Error::Internal(format!("Task join error: {}", e)))??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    async fn create_test_store() -> (FileCasStore, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let store = FileCasStore::new(
            temp_dir.path().join("cas"),
            temp_dir.path().join("exports"),
            2,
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
    async fn test_save_blob_idempotent() {
        let (store, _temp) = create_test_store().await;

        let data = b"Hello, World!";
        let (id1, result1) = store.save_blob(data, None).await.unwrap();
        let (id2, result2) = store.save_blob(data, None).await.unwrap();

        assert_eq!(id1, id2);
        assert_eq!(result1, PutResult::Created);
        assert_eq!(result2, PutResult::AlreadyExists);
    }

    #[tokio::test]
    async fn test_save_and_load_object() {
        let (store, _temp) = create_test_store().await;

        // Create a blob first to use as reference
        let ref_data = b"Reference data";
        let (ref_id, _) = store.save_blob(ref_data, None).await.unwrap();

        // Create object with reference
        let object = CasObject {
            data: b"Object data".to_vec(),
            references: vec![ref_id.clone()],
        };

        let (id, result) = store.put_object(&object, None).await.unwrap();
        assert_eq!(result, PutResult::Created);

        let loaded = store.get_object(&id).await.unwrap().unwrap();
        assert_eq!(loaded.data, object.data);
        assert_eq!(loaded.references, object.references);
    }

    #[tokio::test]
    async fn test_delete() {
        let (store, _temp) = create_test_store().await;

        let data = b"To be deleted";
        let (id, _) = store.save_blob(data, None).await.unwrap();

        assert!(store.exists(&id).await.unwrap());
        assert!(store.delete(&id).await.unwrap());
        assert!(!store.exists(&id).await.unwrap());
    }

    #[tokio::test]
    async fn test_tag_operations() {
        let (store, _temp) = create_test_store().await;

        let (id1, _) = store.save_blob(b"data1", Some("project-a")).await.unwrap();
        let (id2, _) = store.save_blob(b"data2", Some("project-a")).await.unwrap();
        let (id3, _) = store.save_blob(b"data3", Some("project-b")).await.unwrap();

        // List by tag
        let project_a = store.list(Some("project-a"), 100, 0).await.unwrap();
        assert_eq!(project_a.len(), 2);

        // Delete by tag
        let deleted = store.delete_by_tag("project-a").await.unwrap();
        assert_eq!(deleted, 2);

        assert!(!store.exists(&id1).await.unwrap());
        assert!(!store.exists(&id2).await.unwrap());
        assert!(store.exists(&id3).await.unwrap());
    }
}
