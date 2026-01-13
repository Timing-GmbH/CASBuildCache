//! Export directory cleanup
//!
//! Handles cleanup of abandoned exported files from write_to_disk operations.
//! When the CAS service exports files to disk (for the write_to_disk optimization),
//! clients are expected to move or delete those files. This module cleans up
//! any files that weren't picked up within a configurable TTL.

use crate::error::Result;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};
use tokio::fs;
use tracing::{debug, info, warn};

/// Configuration for export cleanup
#[derive(Debug, Clone)]
pub struct ExportCleanupConfig {
    /// TTL for exported files (default: 1 hour)
    pub ttl: Duration,
    /// How often to run cleanup (default: 5 minutes)
    pub check_interval: Duration,
    /// Whether cleanup is enabled
    pub enabled: bool,
}

impl Default for ExportCleanupConfig {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(3600), // 1 hour
            check_interval: Duration::from_secs(300), // 5 minutes
            enabled: true,
        }
    }
}

/// Statistics from a cleanup cycle
#[derive(Debug, Clone, Default)]
pub struct CleanupStats {
    /// Number of files deleted
    pub files_deleted: usize,
    /// Total bytes freed
    pub bytes_freed: u64,
    /// Number of errors encountered
    pub errors: usize,
}

/// Export directory cleaner
pub struct ExportCleaner {
    export_dir: PathBuf,
    config: ExportCleanupConfig,
}

impl ExportCleaner {
    /// Create a new export cleaner
    pub fn new(export_dir: PathBuf, config: ExportCleanupConfig) -> Self {
        Self { export_dir, config }
    }

    /// Run a single cleanup cycle
    pub async fn cleanup(&self) -> Result<CleanupStats> {
        if !self.config.enabled {
            return Ok(CleanupStats::default());
        }

        let mut stats = CleanupStats::default();
        let cutoff = SystemTime::now() - self.config.ttl;

        // Ensure directory exists
        if !self.export_dir.exists() {
            return Ok(stats);
        }

        // Iterate through export directory
        let mut entries = match fs::read_dir(&self.export_dir).await {
            Ok(e) => e,
            Err(e) => {
                warn!("Failed to read export directory: {}", e);
                return Ok(stats);
            }
        };

        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();

            // Skip directories
            if path.is_dir() {
                continue;
            }

            // Check file age
            match entry.metadata().await {
                Ok(metadata) => {
                    let modified = metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                    if modified < cutoff {
                        match fs::remove_file(&path).await {
                            Ok(_) => {
                                stats.files_deleted += 1;
                                stats.bytes_freed += metadata.len();
                                debug!("Cleaned up expired export: {:?}", path);
                            }
                            Err(e) => {
                                warn!("Failed to delete expired export {:?}: {}", path, e);
                                stats.errors += 1;
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!("Failed to get metadata for {:?}: {}", path, e);
                    stats.errors += 1;
                }
            }
        }

        if stats.files_deleted > 0 {
            info!(
                "Export cleanup: deleted {} files, freed {} bytes",
                stats.files_deleted, stats.bytes_freed
            );
        }

        Ok(stats)
    }

    /// Run cleanup at startup (clean up files older than TTL)
    pub async fn cleanup_on_startup(&self) -> Result<CleanupStats> {
        info!("Running startup export cleanup in {:?}", self.export_dir);
        self.cleanup().await
    }

    /// Start background cleanup task
    pub fn start_background(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(self.config.check_interval);

            loop {
                interval.tick().await;

                match self.cleanup().await {
                    Ok(stats) if stats.files_deleted > 0 => {
                        debug!(
                            "Export cleanup cycle: {} files, {} bytes freed",
                            stats.files_deleted, stats.bytes_freed
                        );
                    }
                    Err(e) => {
                        warn!("Export cleanup failed: {}", e);
                    }
                    _ => {}
                }
            }
        })
    }
}

/// Clean up a specific export directory
pub async fn cleanup_export_dir(dir: &Path, ttl: Duration) -> Result<CleanupStats> {
    let cleaner = ExportCleaner::new(
        dir.to_path_buf(),
        ExportCleanupConfig {
            ttl,
            enabled: true,
            ..Default::default()
        },
    );
    cleaner.cleanup().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use tokio::time::sleep;

    #[tokio::test]
    async fn test_cleanup_old_files() {
        let temp_dir = TempDir::new().unwrap();
        let export_dir = temp_dir.path().join("exports");
        fs::create_dir_all(&export_dir).await.unwrap();

        // Create a file
        let file_path = export_dir.join("old_export.bin");
        fs::write(&file_path, b"test data").await.unwrap();

        // Set a very short TTL so the file is considered old
        let cleaner = ExportCleaner::new(
            export_dir.clone(),
            ExportCleanupConfig {
                ttl: Duration::from_millis(1),
                enabled: true,
                ..Default::default()
            },
        );

        // Wait for the file to become "old"
        sleep(Duration::from_millis(10)).await;

        let stats = cleaner.cleanup().await.unwrap();
        assert_eq!(stats.files_deleted, 1);
        assert!(!file_path.exists());
    }

    #[tokio::test]
    async fn test_cleanup_keeps_new_files() {
        let temp_dir = TempDir::new().unwrap();
        let export_dir = temp_dir.path().join("exports");
        fs::create_dir_all(&export_dir).await.unwrap();

        // Create a file
        let file_path = export_dir.join("new_export.bin");
        fs::write(&file_path, b"test data").await.unwrap();

        // Use a long TTL so the file is still valid
        let cleaner = ExportCleaner::new(
            export_dir.clone(),
            ExportCleanupConfig {
                ttl: Duration::from_secs(3600),
                enabled: true,
                ..Default::default()
            },
        );

        let stats = cleaner.cleanup().await.unwrap();
        assert_eq!(stats.files_deleted, 0);
        assert!(file_path.exists());
    }

    #[tokio::test]
    async fn test_cleanup_disabled() {
        let temp_dir = TempDir::new().unwrap();
        let export_dir = temp_dir.path().join("exports");
        fs::create_dir_all(&export_dir).await.unwrap();

        // Create a file
        let file_path = export_dir.join("export.bin");
        fs::write(&file_path, b"test data").await.unwrap();

        // Cleanup disabled
        let cleaner = ExportCleaner::new(
            export_dir.clone(),
            ExportCleanupConfig {
                ttl: Duration::from_millis(1),
                enabled: false,
                ..Default::default()
            },
        );

        sleep(Duration::from_millis(10)).await;

        let stats = cleaner.cleanup().await.unwrap();
        assert_eq!(stats.files_deleted, 0);
        assert!(file_path.exists()); // File should still exist
    }
}
