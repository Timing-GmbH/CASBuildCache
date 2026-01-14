//! CAS Build Cache Server
//!
//! A gRPC server that implements the KeyValueDB and CASDBService
//! for Xcode 26 compilation cache support.

use cas_build_cache::config::{CasBackendType, Config, KvBackendType};
use cas_build_cache::eviction::EvictionManager;
use cas_build_cache::proto::cas::casdb_service_server::CasdbServiceServer;
use cas_build_cache::proto::kv::key_value_db_server::KeyValueDbServer;
use cas_build_cache::service::{CasService, KvService};
use cas_build_cache::storage::cas_file::FileCasStore;
use cas_build_cache::storage::cas_sqlite::SqliteCasStore;
use cas_build_cache::storage::kv_sqlite::SqliteKvStore;
use cas_build_cache::storage::memory::{MemoryCasStore, MemoryKvStore};
use cas_build_cache::storage::{CasStore, KvStore};
use clap::Parser;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::UnixListener;
use tokio::signal;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use tracing::{error, info};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser, Debug)]
#[command(author, version, about = "CAS Build Cache Server")]
struct Args {
    /// Path to configuration file
    #[arg(short, long)]
    config: Option<PathBuf>,

    /// Unix socket path (overrides config)
    #[arg(short, long)]
    socket: Option<PathBuf>,

    /// Generate a default configuration file at the specified path
    #[arg(long)]
    generate_config: Option<PathBuf>,

    /// Run in foreground (don't daemonize)
    #[arg(short, long)]
    foreground: bool,

    /// Enable verbose logging (debug level)
    #[arg(short, long)]
    verbose: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    // Handle generate-config flag early (before logging init)
    if let Some(path) = &args.generate_config {
        Config::generate_default(path)?;
        println!("Generated default configuration at: {}", path.display());
        return Ok(());
    }

    // Load configuration (needed for log level)
    let mut config = Config::load(args.config.as_deref())?;

    // Determine log level: CLI flag > env var > config > default
    let log_level = if args.verbose {
        "debug"
    } else if std::env::var("RUST_LOG").is_ok() {
        // Let EnvFilter handle it
        ""
    } else {
        &config.logging.level
    };

    // Initialize logging
    let env_filter = if log_level.is_empty() {
        tracing_subscriber::EnvFilter::from_default_env()
    } else {
        tracing_subscriber::EnvFilter::new(format!(
            "cas_build_cache={},tower_http={}",
            log_level, log_level
        ))
    };

    tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer())
        .init();

    // Override socket path if specified
    if let Some(socket) = args.socket {
        config.server.socket_path = socket;
    }

    info!("CAS Build Cache Server starting");
    if args.verbose {
        info!("Verbose logging enabled");
    }
    info!("Socket path: {}", config.server.socket_path.display());
    info!("Storage directory: {}", config.storage.base_dir.display());
    info!(
        "CAS backend: {:?}, KV backend: {:?}",
        config.storage.cas_backend, config.storage.kv_backend
    );
    info!(
        "Max cache size: {}, Eviction policy: {:?}",
        config.eviction.max_size, config.eviction.policy
    );

    // Ensure directories exist
    config.ensure_directories()?;

    // Create storage backends based on configuration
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

    // Create eviction manager
    let eviction_manager = Arc::new(EvictionManager::new(
        cas_store.clone(),
        kv_store.clone(),
        config.eviction.clone(),
    ));

    // Start eviction background task
    let eviction_handle = eviction_manager.clone().start();

    // Create gRPC services
    let kv_service = KvService::new(kv_store.clone());
    let cas_service = CasService::new(
        cas_store.clone(),
        config.server.export_dir.clone(),
        config.server.enable_write_to_disk,
    );

    // Remove existing socket file if present
    let socket_path = &config.server.socket_path;
    if socket_path.exists() {
        std::fs::remove_file(socket_path)?;
    }

    // Create Unix listener
    let listener = UnixListener::bind(socket_path)?;
    let uds_stream = UnixListenerStream::new(listener);

    info!("Server listening on {}", socket_path.display());

    // Set socket permissions (owner read/write)
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = std::fs::Permissions::from_mode(0o600);
        std::fs::set_permissions(socket_path, permissions)?;
    }

    // Build and run the server
    let server = Server::builder()
        .add_service(KeyValueDbServer::new(kv_service))
        .add_service(CasdbServiceServer::new(cas_service))
        .serve_with_incoming_shutdown(uds_stream, async {
            signal::ctrl_c().await.ok();
            info!("Received shutdown signal");
        });

    // Run server
    if let Err(e) = server.await {
        error!("Server error: {}", e);
    }

    // Stop eviction manager
    eviction_manager.stop().await;
    eviction_handle.abort();

    // Clean up socket file
    if socket_path.exists() {
        let _ = std::fs::remove_file(socket_path);
    }

    info!("Server shutdown complete");
    Ok(())
}
