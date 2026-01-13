//! Eviction manager for the CAS Build Cache
//!
//! Handles automatic cleanup of old cache entries based on configurable policies.

use crate::config::{EvictionConfig, EvictionPolicy};
use crate::error::Result;
use crate::storage::{CasStore, KvStore};
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{interval, Duration};
use tracing::{debug, info, warn};

/// Statistics from an eviction cycle
#[derive(Debug, Clone, Default)]
pub struct EvictionStats {
    /// Number of KV entries evicted
    pub kv_entries_evicted: usize,
    /// Number of CAS entries evicted
    pub cas_entries_evicted: usize,
    /// Bytes freed from KV store
    pub kv_bytes_freed: u64,
    /// Bytes freed from CAS store
    pub cas_bytes_freed: u64,
    /// Duration of the eviction cycle in milliseconds
    pub duration_ms: u64,
}

/// Eviction manager that runs periodic cleanup
pub struct EvictionManager {
    cas_store: Arc<dyn CasStore>,
    kv_store: Arc<dyn KvStore>,
    config: EvictionConfig,
    /// Whether the eviction manager is running
    running: Arc<RwLock<bool>>,
}

impl EvictionManager {
    /// Create a new eviction manager
    pub fn new(cas_store: Arc<dyn CasStore>, kv_store: Arc<dyn KvStore>, config: EvictionConfig) -> Self {
        Self {
            cas_store,
            kv_store,
            config,
            running: Arc::new(RwLock::new(false)),
        }
    }

    /// Start the background eviction task
    pub fn start(self: Arc<Self>) -> tokio::task::JoinHandle<()> {
        let manager = self.clone();

        tokio::spawn(async move {
            {
                let mut running = manager.running.write().await;
                *running = true;
            }

            let mut ticker = interval(Duration::from_secs(manager.config.check_interval_seconds));

            loop {
                ticker.tick().await;

                {
                    let running = manager.running.read().await;
                    if !*running {
                        break;
                    }
                }

                match manager.run_eviction_cycle().await {
                    Ok(stats) => {
                        if stats.kv_entries_evicted > 0 || stats.cas_entries_evicted > 0 {
                            info!(
                                "Eviction cycle completed: evicted {} KV entries ({} bytes), {} CAS entries ({} bytes) in {}ms",
                                stats.kv_entries_evicted,
                                stats.kv_bytes_freed,
                                stats.cas_entries_evicted,
                                stats.cas_bytes_freed,
                                stats.duration_ms
                            );
                        } else {
                            debug!("Eviction cycle completed: no entries evicted");
                        }
                    }
                    Err(e) => {
                        warn!("Eviction cycle failed: {}", e);
                    }
                }
            }

            info!("Eviction manager stopped");
        })
    }

    /// Stop the eviction manager
    pub async fn stop(&self) {
        let mut running = self.running.write().await;
        *running = false;
    }

    /// Run a single eviction cycle
    pub async fn run_eviction_cycle(&self) -> Result<EvictionStats> {
        let start = std::time::Instant::now();
        let mut stats = EvictionStats::default();

        // Get current sizes
        let cas_size = self.cas_store.total_size().await?;
        let kv_size = self.kv_store.total_size().await?;
        let total_size = cas_size + kv_size;

        let max_size = self.config.max_size.as_u64();
        let high_water = (max_size as f64 * self.config.high_water_mark) as u64;
        let low_water = (max_size as f64 * self.config.low_water_mark) as u64;

        // Check if we need to evict
        if total_size < high_water {
            // Also run TTL-based eviction regardless of size
            if matches!(
                self.config.policy,
                EvictionPolicy::Ttl | EvictionPolicy::LruTtl
            ) {
                let ttl_stats = self.evict_by_ttl().await?;
                stats.kv_entries_evicted += ttl_stats.kv_entries_evicted;
                stats.cas_entries_evicted += ttl_stats.cas_entries_evicted;
                stats.kv_bytes_freed += ttl_stats.kv_bytes_freed;
                stats.cas_bytes_freed += ttl_stats.cas_bytes_freed;
            }

            stats.duration_ms = start.elapsed().as_millis() as u64;
            return Ok(stats);
        }

        info!(
            "Cache size {} exceeds high water mark {}, starting eviction",
            total_size, high_water
        );

        // Run eviction based on policy
        match self.config.policy {
            EvictionPolicy::Lru => {
                let lru_stats = self.evict_by_lru(total_size, low_water).await?;
                stats.kv_entries_evicted += lru_stats.kv_entries_evicted;
                stats.cas_entries_evicted += lru_stats.cas_entries_evicted;
                stats.kv_bytes_freed += lru_stats.kv_bytes_freed;
                stats.cas_bytes_freed += lru_stats.cas_bytes_freed;
            }
            EvictionPolicy::Ttl => {
                let ttl_stats = self.evict_by_ttl().await?;
                stats.kv_entries_evicted += ttl_stats.kv_entries_evicted;
                stats.cas_entries_evicted += ttl_stats.cas_entries_evicted;
                stats.kv_bytes_freed += ttl_stats.kv_bytes_freed;
                stats.cas_bytes_freed += ttl_stats.cas_bytes_freed;
            }
            EvictionPolicy::LruTtl => {
                // First evict by TTL
                let ttl_stats = self.evict_by_ttl().await?;
                stats.kv_entries_evicted += ttl_stats.kv_entries_evicted;
                stats.cas_entries_evicted += ttl_stats.cas_entries_evicted;
                stats.kv_bytes_freed += ttl_stats.kv_bytes_freed;
                stats.cas_bytes_freed += ttl_stats.cas_bytes_freed;

                // Recalculate size
                let new_total = self.cas_store.total_size().await? + self.kv_store.total_size().await?;
                if new_total > low_water {
                    // Then evict by LRU if still above low water mark
                    let lru_stats = self.evict_by_lru(new_total, low_water).await?;
                    stats.kv_entries_evicted += lru_stats.kv_entries_evicted;
                    stats.cas_entries_evicted += lru_stats.cas_entries_evicted;
                    stats.kv_bytes_freed += lru_stats.kv_bytes_freed;
                    stats.cas_bytes_freed += lru_stats.cas_bytes_freed;
                }
            }
        }

        stats.duration_ms = start.elapsed().as_millis() as u64;
        Ok(stats)
    }

    /// Evict entries based on LRU until below low water mark
    async fn evict_by_lru(&self, current_size: u64, target_size: u64) -> Result<EvictionStats> {
        let mut stats = EvictionStats::default();
        let mut remaining_size = current_size;
        let mut evicted_count = 0;

        // Evict KV entries first (action cache entries point to CAS, so evicting them
        // allows CAS entries to potentially become unreferenced)
        while remaining_size > target_size && evicted_count < self.config.max_evict_per_cycle {
            let kv_entries = self.kv_store.get_lru_entries(100).await?;
            if kv_entries.is_empty() {
                break;
            }

            for entry in kv_entries {
                if remaining_size <= target_size || evicted_count >= self.config.max_evict_per_cycle
                {
                    break;
                }

                self.kv_store.delete(&entry.key).await?;
                stats.kv_entries_evicted += 1;
                stats.kv_bytes_freed += entry.size;
                remaining_size = remaining_size.saturating_sub(entry.size);
                evicted_count += 1;
            }
        }

        // Then evict CAS entries
        while remaining_size > target_size && evicted_count < self.config.max_evict_per_cycle {
            let cas_entries = self.cas_store.get_lru_entries(100).await?;
            if cas_entries.is_empty() {
                break;
            }

            for entry in cas_entries {
                if remaining_size <= target_size || evicted_count >= self.config.max_evict_per_cycle
                {
                    break;
                }

                self.cas_store.delete(&entry.id).await?;
                stats.cas_entries_evicted += 1;
                stats.cas_bytes_freed += entry.size;
                remaining_size = remaining_size.saturating_sub(entry.size);
                evicted_count += 1;
            }
        }

        Ok(stats)
    }

    /// Evict entries based on TTL
    async fn evict_by_ttl(&self) -> Result<EvictionStats> {
        let mut stats = EvictionStats::default();
        let now = chrono::Utc::now().timestamp();

        // Evict old KV entries
        if self.config.kv_ttl_seconds > 0 {
            let cutoff = now - self.config.kv_ttl_seconds as i64;
            let old_entries = self.kv_store.get_entries_older_than(cutoff).await?;

            for entry in old_entries.into_iter().take(self.config.max_evict_per_cycle) {
                self.kv_store.delete(&entry.key).await?;
                stats.kv_entries_evicted += 1;
                stats.kv_bytes_freed += entry.size;
            }
        }

        // Evict old CAS entries
        if self.config.cas_ttl_seconds > 0 {
            let cutoff = now - self.config.cas_ttl_seconds as i64;
            let old_entries = self.cas_store.get_entries_older_than(cutoff).await?;

            let remaining = self.config.max_evict_per_cycle - stats.kv_entries_evicted;
            for entry in old_entries.into_iter().take(remaining) {
                self.cas_store.delete(&entry.id).await?;
                stats.cas_entries_evicted += 1;
                stats.cas_bytes_freed += entry.size;
            }
        }

        Ok(stats)
    }

    /// Manually trigger eviction by tag (e.g., for a specific project)
    pub async fn evict_by_tag(&self, tag: &str) -> Result<EvictionStats> {
        let mut stats = EvictionStats::default();

        // Get sizes before deletion
        let kv_entries = self.kv_store.list(Some(tag), usize::MAX, 0).await?;
        for entry in &kv_entries {
            stats.kv_bytes_freed += entry.size;
        }
        stats.kv_entries_evicted = self.kv_store.delete_by_tag(tag).await?;

        let cas_entries = self.cas_store.list(Some(tag), usize::MAX, 0).await?;
        for entry in &cas_entries {
            stats.cas_bytes_freed += entry.size;
        }
        stats.cas_entries_evicted = self.cas_store.delete_by_tag(tag).await?;

        Ok(stats)
    }

    /// Force eviction to reduce cache to a specific size
    pub async fn evict_to_size(&self, target_size: u64) -> Result<EvictionStats> {
        let current_size = self.cas_store.total_size().await? + self.kv_store.total_size().await?;
        if current_size <= target_size {
            return Ok(EvictionStats::default());
        }
        self.evict_by_lru(current_size, target_size).await
    }

    /// Get current cache statistics
    pub async fn get_stats(&self) -> Result<CacheStats> {
        let cas_size = self.cas_store.total_size().await?;
        let cas_count = self.cas_store.count().await?;
        let kv_size = self.kv_store.total_size().await?;
        let kv_count = self.kv_store.count().await?;

        Ok(CacheStats {
            cas_size,
            cas_count,
            kv_size,
            kv_count,
            total_size: cas_size + kv_size,
            total_count: cas_count + kv_count,
            max_size: self.config.max_size.as_u64(),
            usage_percent: (cas_size + kv_size) as f64 / self.config.max_size.as_u64() as f64
                * 100.0,
        })
    }
}

/// Current cache statistics
#[derive(Debug, Clone)]
pub struct CacheStats {
    /// Size of CAS store in bytes
    pub cas_size: u64,
    /// Number of CAS entries
    pub cas_count: u64,
    /// Size of KV store in bytes
    pub kv_size: u64,
    /// Number of KV entries
    pub kv_count: u64,
    /// Total size in bytes
    pub total_size: u64,
    /// Total number of entries
    pub total_count: u64,
    /// Maximum configured size in bytes
    pub max_size: u64,
    /// Usage percentage
    pub usage_percent: f64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory::{MemoryCasStore, MemoryKvStore};
    use crate::storage::{CasObject, CasStore, KvStore, KvValue};
    use bytesize::ByteSize;
    use std::collections::HashMap;
    use tempfile::TempDir;

    fn create_test_config() -> EvictionConfig {
        EvictionConfig {
            policy: EvictionPolicy::Lru,
            max_size: ByteSize::kb(10),
            high_water_mark: 0.8,
            low_water_mark: 0.5,
            kv_ttl_seconds: 0,
            cas_ttl_seconds: 0,
            check_interval_seconds: 1,
            max_evict_per_cycle: 100,
        }
    }

    #[tokio::test]
    async fn test_eviction_manager_lru() {
        let temp_dir = TempDir::new().unwrap();
        let cas_store: Arc<dyn CasStore> = Arc::new(MemoryCasStore::new(temp_dir.path().join("exports")));
        let kv_store: Arc<dyn KvStore> = Arc::new(MemoryKvStore::new(false));
        let config = create_test_config();

        let manager = EvictionManager::new(cas_store.clone(), kv_store.clone(), config);

        // Add some data
        for i in 0..20 {
            let data = format!("data_{}", i).repeat(100); // ~600 bytes each
            cas_store.save_blob(data.as_bytes(), None).await.unwrap();
        }

        let initial_size = cas_store.total_size().await.unwrap();
        assert!(initial_size > 10 * 1024); // Should exceed 10KB limit

        // Run eviction
        let stats = manager.run_eviction_cycle().await.unwrap();
        assert!(stats.cas_entries_evicted > 0);

        let final_size = cas_store.total_size().await.unwrap();
        assert!(final_size < initial_size);
    }

    #[tokio::test]
    async fn test_eviction_by_tag() {
        let temp_dir = TempDir::new().unwrap();
        let cas_store: Arc<dyn CasStore> = Arc::new(MemoryCasStore::new(temp_dir.path().join("exports")));
        let kv_store: Arc<dyn KvStore> = Arc::new(MemoryKvStore::new(false));
        let config = create_test_config();

        let manager = EvictionManager::new(cas_store.clone(), kv_store.clone(), config);

        // Add data with tags
        cas_store
            .save_blob(b"data1", Some("project-a"))
            .await
            .unwrap();
        cas_store
            .save_blob(b"data2", Some("project-a"))
            .await
            .unwrap();
        cas_store
            .save_blob(b"data3", Some("project-b"))
            .await
            .unwrap();

        let mut entries = HashMap::new();
        entries.insert("output".to_string(), b"id".to_vec());
        let value = KvValue { entries };

        kv_store
            .put(b"key1", &value, Some("project-a"))
            .await
            .unwrap();
        kv_store
            .put(b"key2", &value, Some("project-b"))
            .await
            .unwrap();

        // Evict by tag
        let stats = manager.evict_by_tag("project-a").await.unwrap();
        assert_eq!(stats.cas_entries_evicted, 2);
        assert_eq!(stats.kv_entries_evicted, 1);

        // Verify remaining
        assert_eq!(cas_store.count().await.unwrap(), 1);
        assert_eq!(kv_store.count().await.unwrap(), 1);
    }
}
