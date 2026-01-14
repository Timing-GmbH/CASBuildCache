//! CAS Build Cache CLI
//!
//! Command-line tool for managing the CAS build cache.

use cas_build_cache::config::{CasBackendType, Config, KvBackendType};
use cas_build_cache::eviction::EvictionManager;
use cas_build_cache::hash::CasId;
use cas_build_cache::storage::cas_file::FileCasStore;
use cas_build_cache::storage::cas_sqlite::SqliteCasStore;
use cas_build_cache::storage::kv_sqlite::SqliteKvStore;
use cas_build_cache::storage::memory::{MemoryCasStore, MemoryKvStore};
use cas_build_cache::storage::{CasStore, KvStore};
use bytesize::ByteSize;
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser, Debug)]
#[command(author, version, about = "CAS Build Cache CLI")]
struct Args {
    /// Path to configuration file
    #[arg(short, long, global = true)]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Show cache status and statistics
    Status,

    /// List cache entries
    List {
        /// Filter by type (cas, kv, or all)
        #[arg(short, long, default_value = "all")]
        type_filter: String,

        /// Filter by tag
        #[arg(short = 'T', long)]
        tag: Option<String>,

        /// Maximum number of entries to show
        #[arg(short, long, default_value = "50")]
        limit: usize,
    },

    /// Get a specific entry
    Get {
        /// CAS ID (hex string) or KV key
        id: String,

        /// Entry type (cas or kv)
        #[arg(short, long, default_value = "cas")]
        entry_type: String,

        /// Output file (optional, prints to stdout if not specified)
        #[arg(short, long)]
        output: Option<PathBuf>,
    },

    /// Delete entries
    Delete {
        /// IDs to delete (CAS IDs as hex strings or KV keys)
        ids: Vec<String>,

        /// Entry type (cas or kv)
        #[arg(short, long, default_value = "cas")]
        entry_type: String,
    },

    /// Delete all entries with a specific tag
    DeleteByTag {
        /// Tag to delete
        tag: String,
    },

    /// Run eviction manually
    Evict {
        /// Target size to evict to (e.g., "10GB", "500MB")
        #[arg(short, long)]
        target_size: Option<String>,

        /// Evict by tag instead of LRU
        #[arg(short = 'T', long)]
        tag: Option<String>,
    },

    /// Clear the entire cache
    Clear {
        /// Confirm clearing the cache
        #[arg(long)]
        confirm: bool,
    },

    /// Verify cache integrity
    Verify {
        /// Only check metadata, don't verify hashes
        #[arg(long)]
        metadata_only: bool,
    },

    /// Generate a default configuration file
    GenerateConfig {
        /// Output path for the configuration file
        #[arg(short, long)]
        output: PathBuf,
    },

    /// Show configuration
    ShowConfig,

    /// Start the cache server (foreground)
    Serve {
        /// Unix socket path (overrides config)
        #[arg(short, long)]
        socket: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    // Handle generate-config separately (doesn't need config file)
    if let Commands::GenerateConfig { output } = &args.command {
        Config::generate_default(output)?;
        println!("Generated default configuration at: {}", output.display());
        return Ok(());
    }

    // Load configuration
    let config = Config::load(args.config.as_deref())?;

    // Create storage backends
    let cas_store: Arc<dyn CasStore> = match config.storage.cas_backend {
        CasBackendType::File => Arc::new(FileCasStore::new(
            config.cas_dir(),
            config.server.export_dir.clone(),
            config.storage.cas_directory_levels,
            config.storage.verify_on_read,
            config.storage.sqlite_wal_mode,
        )?),
        CasBackendType::Sqlite => Arc::new(SqliteCasStore::new(
            config.cas_db_path(),
            config.server.export_dir.clone(),
            config.storage.verify_on_read,
            config.storage.sqlite_wal_mode,
        )?),
        CasBackendType::Memory => Arc::new(MemoryCasStore::new(config.server.export_dir.clone())),
    };

    let kv_store: Arc<dyn KvStore> = match config.storage.kv_backend {
        KvBackendType::Sqlite => Arc::new(SqliteKvStore::new(
            config.kv_db_path(),
            false,
            config.storage.sqlite_wal_mode,
        )?),
        KvBackendType::Memory => Arc::new(MemoryKvStore::new(false)),
    };

    match args.command {
        Commands::Status => {
            let eviction_manager =
                EvictionManager::new(cas_store.clone(), kv_store.clone(), config.eviction.clone());
            let stats = eviction_manager.get_stats().await?;

            println!("CAS Build Cache Status");
            println!("======================");
            println!();
            println!("Storage:");
            println!("  CAS entries:   {:>10}", stats.cas_count);
            println!(
                "  CAS size:      {:>10}",
                ByteSize::b(stats.cas_size)
            );
            println!("  KV entries:    {:>10}", stats.kv_count);
            println!("  KV size:       {:>10}", ByteSize::b(stats.kv_size));
            println!();
            println!("Total:");
            println!("  Entries:       {:>10}", stats.total_count);
            println!(
                "  Size:          {:>10}",
                ByteSize::b(stats.total_size)
            );
            println!(
                "  Max size:      {:>10}",
                ByteSize::b(stats.max_size)
            );
            println!("  Usage:         {:>10.1}%", stats.usage_percent);
            println!();
            println!("Configuration:");
            println!(
                "  Socket:        {}",
                config.server.socket_path.display()
            );
            println!("  Storage:       {}", config.storage.base_dir.display());
            println!(
                "  CAS backend:   {:?}",
                config.storage.cas_backend
            );
            println!(
                "  KV backend:    {:?}",
                config.storage.kv_backend
            );
            println!(
                "  Eviction:      {:?}",
                config.eviction.policy
            );
        }

        Commands::List {
            type_filter,
            tag,
            limit,
        } => {
            if type_filter == "all" || type_filter == "cas" {
                println!("CAS Entries:");
                println!("{:-<80}", "");
                let entries = cas_store.list(tag.as_deref(), limit, 0).await?;
                for entry in entries {
                    let type_str = if entry.is_object { "obj" } else { "blob" };
                    let tag_str = entry.tag.as_deref().unwrap_or("-");
                    println!(
                        "{} {} {:>10} refs:{} tag:{}",
                        entry.id,
                        type_str,
                        ByteSize::b(entry.size),
                        entry.num_references,
                        tag_str
                    );
                }
                println!();
            }

            if type_filter == "all" || type_filter == "kv" {
                println!("KV Entries:");
                println!("{:-<80}", "");
                let entries = kv_store.list(tag.as_deref(), limit, 0).await?;
                for entry in entries {
                    let key_hex = hex::encode(&entry.key[..entry.key.len().min(32)]);
                    let tag_str = entry.tag.as_deref().unwrap_or("-");
                    println!(
                        "{}... {:>10} tag:{}",
                        key_hex,
                        ByteSize::b(entry.size),
                        tag_str
                    );
                }
            }
        }

        Commands::Get {
            id,
            entry_type,
            output,
        } => {
            if entry_type == "cas" {
                let cas_id = CasId::from_hex(&id)?;

                // Try as blob first, then as object
                if let Some(data) = cas_store.load_blob(&cas_id).await? {
                    if let Some(path) = output {
                        tokio::fs::write(&path, &data).await?;
                        println!("Written {} bytes to {}", data.len(), path.display());
                    } else {
                        // Print as hex if binary, otherwise as text
                        if data.iter().all(|&b| b.is_ascii_graphic() || b.is_ascii_whitespace()) {
                            println!("{}", String::from_utf8_lossy(&data));
                        } else {
                            println!("{}", hex::encode(&data));
                        }
                    }
                } else if let Some(obj) = cas_store.get_object(&cas_id).await? {
                    println!("Object with {} references:", obj.references.len());
                    for ref_id in &obj.references {
                        println!("  -> {}", ref_id);
                    }
                    println!("Data ({} bytes):", obj.data.len());
                    if obj
                        .data
                        .iter()
                        .all(|&b| b.is_ascii_graphic() || b.is_ascii_whitespace())
                    {
                        println!("{}", String::from_utf8_lossy(&obj.data));
                    } else {
                        println!("{}", hex::encode(&obj.data[..obj.data.len().min(256)]));
                        if obj.data.len() > 256 {
                            println!("... ({} more bytes)", obj.data.len() - 256);
                        }
                    }
                } else {
                    eprintln!("Entry not found: {}", id);
                    std::process::exit(1);
                }
            } else {
                let key = hex::decode(&id).unwrap_or_else(|_| id.as_bytes().to_vec());
                if let Some(value) = kv_store.get(&key).await? {
                    println!("Entries:");
                    for (name, data) in &value.entries {
                        let data_str = if data.len() == 32 {
                            // Likely a CAS ID
                            hex::encode(data)
                        } else if data
                            .iter()
                            .all(|&b| b.is_ascii_graphic() || b.is_ascii_whitespace())
                        {
                            String::from_utf8_lossy(data).to_string()
                        } else {
                            format!("<{} bytes>", data.len())
                        };
                        println!("  {}: {}", name, data_str);
                    }
                } else {
                    eprintln!("Entry not found: {}", id);
                    std::process::exit(1);
                }
            }
        }

        Commands::Delete { ids, entry_type } => {
            let mut deleted = 0;
            for id in ids {
                if entry_type == "cas" {
                    let cas_id = CasId::from_hex(&id)?;
                    if cas_store.delete(&cas_id).await? {
                        println!("Deleted: {}", id);
                        deleted += 1;
                    } else {
                        eprintln!("Not found: {}", id);
                    }
                } else {
                    let key = hex::decode(&id).unwrap_or_else(|_| id.as_bytes().to_vec());
                    if kv_store.delete(&key).await? {
                        println!("Deleted: {}", id);
                        deleted += 1;
                    } else {
                        eprintln!("Not found: {}", id);
                    }
                }
            }
            println!("Deleted {} entries", deleted);
        }

        Commands::DeleteByTag { tag } => {
            let eviction_manager =
                EvictionManager::new(cas_store.clone(), kv_store.clone(), config.eviction.clone());
            let stats = eviction_manager.evict_by_tag(&tag).await?;
            println!(
                "Deleted {} CAS entries ({}) and {} KV entries ({}) with tag '{}'",
                stats.cas_entries_evicted,
                ByteSize::b(stats.cas_bytes_freed),
                stats.kv_entries_evicted,
                ByteSize::b(stats.kv_bytes_freed),
                tag
            );
        }

        Commands::Evict { target_size, tag } => {
            let eviction_manager =
                EvictionManager::new(cas_store.clone(), kv_store.clone(), config.eviction.clone());

            let stats = if let Some(tag) = tag {
                eviction_manager.evict_by_tag(&tag).await?
            } else if let Some(size_str) = target_size {
                let size: ByteSize = size_str.parse()?;
                eviction_manager.evict_to_size(size.as_u64()).await?
            } else {
                eviction_manager.run_eviction_cycle().await?
            };

            println!(
                "Evicted {} CAS entries ({}) and {} KV entries ({})",
                stats.cas_entries_evicted,
                ByteSize::b(stats.cas_bytes_freed),
                stats.kv_entries_evicted,
                ByteSize::b(stats.kv_bytes_freed)
            );
        }

        Commands::Clear { confirm } => {
            if !confirm {
                eprintln!("Use --confirm to clear the entire cache");
                std::process::exit(1);
            }

            // Get all entries and delete them
            let cas_entries = cas_store.list(None, usize::MAX, 0).await?;
            let mut cas_deleted = 0;
            for entry in cas_entries {
                if cas_store.delete(&entry.id).await? {
                    cas_deleted += 1;
                }
            }

            let kv_entries = kv_store.list(None, usize::MAX, 0).await?;
            let mut kv_deleted = 0;
            for entry in kv_entries {
                if kv_store.delete(&entry.key).await? {
                    kv_deleted += 1;
                }
            }

            println!(
                "Cleared cache: {} CAS entries and {} KV entries deleted",
                cas_deleted, kv_deleted
            );
        }

        Commands::Verify { metadata_only } => {
            println!("Verifying cache integrity...");

            let mut errors = 0;
            let cas_entries = cas_store.list(None, usize::MAX, 0).await?;

            for entry in cas_entries {
                if metadata_only {
                    // Just check if the entry exists
                    if !cas_store.exists(&entry.id).await? {
                        eprintln!("Missing entry: {}", entry.id);
                        errors += 1;
                    }
                } else {
                    // Actually load and verify (the store will verify hash on read)
                    if entry.is_object {
                        if cas_store.get_object(&entry.id).await?.is_none() {
                            eprintln!("Corrupt or missing object: {}", entry.id);
                            errors += 1;
                        }
                    } else {
                        if cas_store.load_blob(&entry.id).await?.is_none() {
                            eprintln!("Corrupt or missing blob: {}", entry.id);
                            errors += 1;
                        }
                    }
                }
            }

            if errors == 0 {
                println!("Cache integrity verified, no errors found");
            } else {
                eprintln!("Found {} errors", errors);
                std::process::exit(1);
            }
        }

        Commands::ShowConfig => {
            let config_str = toml::to_string_pretty(&config)?;
            println!("{}", config_str);
        }

        Commands::GenerateConfig { .. } => {
            // Already handled above
            unreachable!()
        }

        Commands::Serve { socket } => {
            // This is handled by the server binary, but we include it here for convenience
            println!("Use cas-cache-server for running the server");
            println!("Or run: cargo run --bin cas-cache-server");
            if let Some(s) = socket {
                println!("  --socket {}", s.display());
            }
        }
    }

    Ok(())
}
