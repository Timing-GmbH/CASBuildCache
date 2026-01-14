//! Configuration for the CAS Build Cache
//!
//! Configuration can be loaded from a TOML file or use sensible defaults
//! for easy local setup.

use crate::error::Result;
use bytesize::ByteSize;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Main configuration structure
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// Server configuration
    pub server: ServerConfig,

    /// Storage configuration
    pub storage: StorageConfig,

    /// Eviction configuration
    pub eviction: EvictionConfig,

    /// Logging configuration
    pub logging: LoggingConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            storage: StorageConfig::default(),
            eviction: EvictionConfig::default(),
            logging: LoggingConfig::default(),
        }
    }
}

/// Server configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// Unix domain socket path
    pub socket_path: PathBuf,

    /// Maximum concurrent connections
    pub max_connections: usize,

    /// Whether to enable write_to_disk optimization
    pub enable_write_to_disk: bool,

    /// Directory for temporary export files when write_to_disk is used
    pub export_dir: PathBuf,
}

impl Default for ServerConfig {
    fn default() -> Self {
        let home_dir = dirs::home_dir().unwrap_or_else(|| PathBuf::from("/tmp"));
        let state_dir = home_dir.join(".local/state/cas-build-cache");

        Self {
            socket_path: state_dir.join("cache.sock"),
            max_connections: 1000,
            enable_write_to_disk: true,
            export_dir: state_dir.join("exports"),
        }
    }
}

/// Storage configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    /// Base directory for cache storage
    pub base_dir: PathBuf,

    /// Backend type for CAS storage
    pub cas_backend: CasBackendType,

    /// Backend type for KV storage
    pub kv_backend: KvBackendType,

    /// Number of directory levels for file-based CAS (1-3)
    pub cas_directory_levels: u8,

    /// Whether to verify hashes on read
    pub verify_on_read: bool,

    /// SQLite WAL mode (recommended for concurrent access)
    pub sqlite_wal_mode: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        let home_dir = dirs::home_dir().unwrap_or_else(|| PathBuf::from("/tmp"));
        let cache_dir = home_dir.join(".cache/cas-build-cache");

        Self {
            base_dir: cache_dir,
            cas_backend: CasBackendType::File,
            kv_backend: KvBackendType::Sqlite,
            cas_directory_levels: 2,
            verify_on_read: false,
            sqlite_wal_mode: true,
        }
    }
}

/// CAS backend type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CasBackendType {
    /// File-based storage with directory hierarchy
    File,
    /// SQLite-based storage
    Sqlite,
    /// In-memory storage (for testing)
    Memory,
}

/// KV backend type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KvBackendType {
    /// SQLite-based storage
    Sqlite,
    /// In-memory storage (for testing)
    Memory,
}

/// Eviction configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct EvictionConfig {
    /// Eviction policy
    pub policy: EvictionPolicy,

    /// Maximum total cache size (CAS + KV)
    #[serde(with = "bytesize_serde")]
    pub max_size: ByteSize,

    /// High water mark percentage to start eviction (0.0 - 1.0)
    pub high_water_mark: f64,

    /// Low water mark percentage to stop eviction (0.0 - 1.0)
    pub low_water_mark: f64,

    /// TTL for KV entries in seconds (0 = no TTL)
    pub kv_ttl_seconds: u64,

    /// TTL for CAS entries in seconds (0 = no TTL)
    pub cas_ttl_seconds: u64,

    /// Eviction check interval in seconds
    pub check_interval_seconds: u64,

    /// Maximum number of entries to evict per cycle
    pub max_evict_per_cycle: usize,
}

impl Default for EvictionConfig {
    fn default() -> Self {
        Self {
            policy: EvictionPolicy::Lru,
            max_size: ByteSize::gb(50),
            high_water_mark: 0.95,
            low_water_mark: 0.85,
            kv_ttl_seconds: 30 * 24 * 60 * 60, // 30 days
            cas_ttl_seconds: 0,                // No TTL by default
            check_interval_seconds: 300,       // 5 minutes
            max_evict_per_cycle: 10000,
        }
    }
}

/// Eviction policy
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EvictionPolicy {
    /// Least Recently Used
    Lru,
    /// Time-To-Live based
    Ttl,
    /// Combination of LRU and TTL
    LruTtl,
}

/// Logging configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    /// Log level (trace, debug, info, warn, error)
    pub level: String,

    /// Log format (json, pretty)
    pub format: String,

    /// Log file path (optional, logs to stderr if not set)
    pub file: Option<PathBuf>,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            format: "pretty".to_string(),
            file: None,
        }
    }
}

mod bytesize_serde {
    use bytesize::ByteSize;
    use serde::{self, Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(size: &ByteSize, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&size.to_string())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<ByteSize, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

impl Config {
    /// Load configuration from a file, or create default if file doesn't exist
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let config = if let Some(p) = path {
            if p.exists() {
                let content = std::fs::read_to_string(p)?;
                toml::from_str(&content)?
            } else {
                return Err(crate::error::Error::Config(format!(
                    "Configuration file not found: {}",
                    p.display()
                )));
            }
        } else {
            Self::load_from_default_paths()?
        };

        config.validate()?;
        Ok(config)
    }

    /// Try to load configuration from default paths, or return default config
    fn load_from_default_paths() -> Result<Self> {
        let home_dir = dirs::home_dir();
        let default_paths = [
            home_dir.map(|d| d.join(".config/cas-build-cache/config.toml")),
            Some(PathBuf::from("/etc/cas-build-cache/config.toml")),
            Some(PathBuf::from("./config.toml")),
        ];

        for path in default_paths.iter().flatten() {
            if path.exists() {
                let content = std::fs::read_to_string(path)?;
                let config: Config = toml::from_str(&content)?;
                return Ok(config);
            }
        }

        // Return default config
        Ok(Config::default())
    }

    /// Validate configuration values
    pub fn validate(&self) -> Result<()> {
        use crate::error::Error;

        // Validate eviction water marks are in valid range
        if self.eviction.high_water_mark < 0.0 || self.eviction.high_water_mark > 1.0 {
            return Err(Error::Config(format!(
                "eviction.high_water_mark must be between 0.0 and 1.0, got {}",
                self.eviction.high_water_mark
            )));
        }

        if self.eviction.low_water_mark < 0.0 || self.eviction.low_water_mark > 1.0 {
            return Err(Error::Config(format!(
                "eviction.low_water_mark must be between 0.0 and 1.0, got {}",
                self.eviction.low_water_mark
            )));
        }

        // Validate high water mark is greater than low water mark
        if self.eviction.high_water_mark <= self.eviction.low_water_mark {
            return Err(Error::Config(format!(
                "eviction.high_water_mark ({}) must be greater than eviction.low_water_mark ({})",
                self.eviction.high_water_mark, self.eviction.low_water_mark
            )));
        }

        // Validate CAS directory levels (1-3)
        if self.storage.cas_directory_levels < 1 || self.storage.cas_directory_levels > 3 {
            return Err(Error::Config(format!(
                "storage.cas_directory_levels must be between 1 and 3, got {}",
                self.storage.cas_directory_levels
            )));
        }

        // Validate max_connections > 0
        if self.server.max_connections == 0 {
            return Err(Error::Config(
                "server.max_connections must be greater than 0".to_string(),
            ));
        }

        // Validate check_interval_seconds > 0
        if self.eviction.check_interval_seconds == 0 {
            return Err(Error::Config(
                "eviction.check_interval_seconds must be greater than 0".to_string(),
            ));
        }

        // Validate max_size > 0
        if self.eviction.max_size.as_u64() == 0 {
            return Err(Error::Config(
                "eviction.max_size must be greater than 0".to_string(),
            ));
        }

        Ok(())
    }

    /// Save configuration to a file
    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let content = toml::to_string_pretty(self)?;
        std::fs::write(path, content)?;
        Ok(())
    }

    /// Generate a default configuration file at the specified path
    pub fn generate_default(path: &Path) -> Result<()> {
        let config = Config::default();
        config.save(path)
    }

    /// Ensure all required directories exist
    pub fn ensure_directories(&self) -> Result<()> {
        std::fs::create_dir_all(&self.storage.base_dir)?;
        std::fs::create_dir_all(&self.server.export_dir)?;

        if let Some(parent) = self.server.socket_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        // Create CAS subdirectory
        std::fs::create_dir_all(self.storage.base_dir.join("cas"))?;

        // Create KV subdirectory
        std::fs::create_dir_all(self.storage.base_dir.join("kv"))?;

        Ok(())
    }

    /// Get the CAS storage directory
    pub fn cas_dir(&self) -> PathBuf {
        self.storage.base_dir.join("cas")
    }

    /// Get the KV storage directory
    pub fn kv_dir(&self) -> PathBuf {
        self.storage.base_dir.join("kv")
    }

    /// Get the SQLite database path for KV storage
    pub fn kv_db_path(&self) -> PathBuf {
        self.kv_dir().join("keyvalue.db")
    }

    /// Get the SQLite database path for CAS metadata (if using SQLite backend)
    pub fn cas_db_path(&self) -> PathBuf {
        self.cas_dir().join("cas.db")
    }
}
