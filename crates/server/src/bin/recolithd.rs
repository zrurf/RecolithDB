use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use recolith_backend::StorageBackend;
use recolith_catalog::{Catalog, CatalogError, load_catalog, save_catalog};
use recolith_common::BackendId;
use recolith_server::{
    BootstrapError, Config, ConfigError, DocumentStore, MetricsSnapshot, ReplicationMode,
    ServerConfig, ServerMetrics, StorageSettings, WorkflowExecution, load_bootstrap,
    migration_in_progress, run_auto_backups, run_lease_heartbeat, run_lease_monitor,
    run_push_leader, run_replication_follower, run_ttl_reaper, serve_with_shutdown,
};
use thiserror::Error;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "recolithd", version, about = "RecolithDB server")]
struct Args {
    /// Path to the server TOML configuration.
    #[arg(long, default_value = "recolith.toml")]
    config: PathBuf,
    /// Validates configuration and referenced files without starting the server.
    #[arg(long)]
    check_config: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    init_tracing();
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("recolithd: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<(), RuntimeError> {
    let config = Config::load(&args.config)?;
    let mut server_config = config.server_config()?;
    server_config.leader_proxy = config.replication.leader.clone();
    if args.check_config {
        if let Some(bootstrap) = &config.catalog.bootstrap {
            let _ = load_bootstrap(bootstrap)?;
        }
        println!("configuration is valid");
        return Ok(());
    }

    match &config.storage {
        StorageSettings::Memory => {
            #[cfg(feature = "backend-memory")]
            {
                let backend = Arc::new(recolith_backend_memory::MemoryBackend::new());
                run_backend(&config, server_config, backend).await
            }
            #[cfg(not(feature = "backend-memory"))]
            {
                Err(RuntimeError::Message(
                    "the memory backend is not compiled in".to_owned(),
                ))
            }
        }
        StorageSettings::Fjall { path } => {
            #[cfg(feature = "backend-fjall")]
            {
                let backend = Arc::new(recolith_backend_fjall::FjallBackend::open(path)?);
                run_backend(&config, server_config, backend).await
            }
            #[cfg(not(feature = "backend-fjall"))]
            {
                let _ = path;
                Err(RuntimeError::Message(
                    "the fjall backend is not compiled in".to_owned(),
                ))
            }
        }
    }
}

async fn run_backend<B: StorageBackend>(
    config: &Config,
    server_config: ServerConfig,
    backend: Arc<B>,
) -> Result<(), RuntimeError> {
    if migration_in_progress(backend.as_ref())? {
        return Err(RuntimeError::Message(
            "offline migration is in progress; run recolith-migrate to completion".to_owned(),
        ));
    }
    let catalog = load_catalog(backend.as_ref())?;
    let catalog = if catalog_is_empty(&catalog)? {
        match config.catalog.bootstrap.as_ref() {
            Some(bootstrap_path) => {
                let bootstrap = load_bootstrap(bootstrap_path)?;
                save_catalog(backend.as_ref(), &bootstrap)?;
                tracing::info!(path = %bootstrap_path.display(), "catalog bootstrap applied");
                bootstrap
            }
            None => {
                tracing::info!("catalog is empty; starting without metadata");
                catalog
            }
        }
    } else {
        if config.catalog.bootstrap.is_some() {
            tracing::info!("catalog already contains metadata; bootstrap ignored");
        }
        catalog
    };

    let mut store = DocumentStore::new(Arc::new(catalog), backend);
    if let Some(directory) = &config.backup.directory {
        std::fs::create_dir_all(directory)?;
        tracing::info!(path = %directory.display(), "online backup directory ready");
        store = store.with_backup_directory(directory.clone());
    }
    if config.workflow.step_timeout_ms > 0 {
        store = store.with_workflow_step_timeout(std::time::Duration::from_millis(
            config.workflow.step_timeout_ms,
        ));
    }
    if config.workflow.execution == WorkflowExecution::Async {
        store = store.with_workflow_default_async(true);
    }
    store = store.with_local_backend_id(BackendId::new(config.placement.local_backend_id));
    store = store.with_max_log_entries(config.replication.max_log_entries);
    store = store.with_lease_quorum(config.replication.require_lease_quorum);
    store = store.with_write_quorum(config.replication.require_write_quorum);
    store = store.with_write_quorum_timeout(Duration::from_millis(
        config.replication.write_quorum_timeout_ms,
    ));
    store = store.with_read_staleness(Duration::from_millis(
        config.replication.max_read_staleness_ms,
    ));
    let store = Arc::new(store);
    // Resume interrupted workflows until drained; each pass handles up to
    // 1,000 records, and the loop is capped so a poison record cannot hang
    // startup forever.
    let mut resumed_total = 0_u64;
    for _ in 0..1_000 {
        let resumed = store
            .resume_workflows(1_000)
            .map_err(|error| RuntimeError::Message(error.to_string()))?;
        resumed_total += u64::from(resumed);
        if resumed == 0 {
            break;
        }
    }
    if resumed_total > 0 {
        tracing::info!(workflows = resumed_total, "interrupted workflows resumed");
    }
    let listener = TcpListener::bind(server_config.listen).await?;
    let address = listener.local_addr()?;
    let metrics = server_config.metrics();
    tracing::info!(%address, "server listening");
    let metrics_logger = tokio::spawn(periodic_metrics(Arc::clone(&metrics)));
    let ttl_reaper = tokio::spawn(run_ttl_reaper(
        Arc::clone(&store),
        config.ttl.sweep_interval_secs,
        config.ttl.batch_size,
        Arc::clone(&metrics),
    ));
    let lease_heartbeat = tokio::spawn(run_lease_heartbeat(
        Arc::clone(&store),
        config.replication.lease_interval_secs,
        config.replication.lease_ttl_secs,
        Arc::clone(&metrics),
    ));
    let lease_monitor = tokio::spawn(run_lease_monitor(
        Arc::clone(&store),
        config.replication.lease_interval_secs,
        config.replication.auto_promote,
        server_config.auth_token.clone(),
        Arc::clone(&metrics),
    ));
    let mut replication_seeds = Vec::new();
    if let Some(leader) = &config.replication.leader {
        replication_seeds.push(leader.clone());
    }
    for seed in &config.replication.seeds {
        if !replication_seeds.contains(seed) {
            replication_seeds.push(seed.clone());
        }
    }
    let mut replication_follower = None;
    if !replication_seeds.is_empty() {
        replication_follower = Some(tokio::spawn(run_replication_follower(
            Arc::clone(&store),
            replication_seeds.clone(),
            server_config.auth_token.clone(),
            config.replication.poll_interval_ms,
            config.replication.mode,
            Arc::clone(&metrics),
        )));
        tracing::info!(
            seeds = ?replication_seeds,
            poll_interval_ms = config.replication.poll_interval_ms,
            "replication follower running"
        );
    }
    let push_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let push_leader = if config.replication.mode == ReplicationMode::Push {
        Some(tokio::spawn(run_push_leader(
            Arc::clone(&store),
            server_config.auth_token.clone(),
            config.replication.poll_interval_ms,
            Arc::clone(&metrics),
            Arc::clone(&push_stop),
        )))
    } else {
        None
    };
    let mut auto_backup_scheduler = None;
    if let Some(directory) = &config.backup.directory {
        let auto_backups = tokio::spawn(run_auto_backups(
            Arc::clone(&store),
            directory.clone(),
            config.backup.auto_interval_secs,
            config.backup.auto_keep,
            Arc::clone(&metrics),
        ));
        tracing::info!(
            interval_secs = config.backup.auto_interval_secs,
            keep = config.backup.auto_keep,
            "automatic backup scheduler running"
        );
        auto_backup_scheduler = Some(auto_backups);
    }

    let result = serve_with_shutdown(listener, server_config, store, async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "failed to listen for shutdown signal");
        }
    })
    .await;
    metrics_logger.abort();
    ttl_reaper.abort();
    if let Some(scheduler) = auto_backup_scheduler {
        scheduler.abort();
    }
    if let Some(follower) = replication_follower {
        follower.abort();
    }
    if let Some(push_leader) = push_leader {
        push_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        push_leader.abort();
    }
    lease_heartbeat.abort();
    lease_monitor.abort();

    log_metrics(&metrics.snapshot());
    result?;

    tracing::info!("server stopped");

    Ok(())
}

fn catalog_is_empty(catalog: &Catalog) -> Result<bool, CatalogError> {
    let snapshot = catalog.snapshot()?;

    Ok(snapshot.keyspaces.is_empty()
        && snapshot.buckets.is_empty()
        && snapshot.collections.is_empty()
        && snapshot.indexes.is_empty()
        && snapshot.schemas.schemas.is_empty())
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

#[derive(Debug, Error)]
enum RuntimeError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Bootstrap(#[from] BootstrapError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Backend(#[from] recolith_backend::BackendError),
    #[error("{0}")]
    #[allow(dead_code)]
    Message(String),
}

async fn periodic_metrics(metrics: Arc<ServerMetrics>) {
    let mut interval = tokio::time::interval(Duration::from_secs(30));
    interval.tick().await;
    loop {
        interval.tick().await;
        log_metrics(&metrics.snapshot());
    }
}

fn log_metrics(snapshot: &MetricsSnapshot) {
    tracing::info!(
        accepted_sessions = snapshot.accepted_sessions,
        rejected_connections = snapshot.rejected_connections,
        active_sessions = snapshot.active_sessions,
        session_errors = snapshot.session_errors,
        requests = snapshot.requests,
        errors = snapshot.errors,
        pings = snapshot.pings,
        reads = snapshot.document_reads,
        writes = snapshot.document_writes,
        queries = snapshot.queries,
        metadata = snapshot.metadata_requests,
        deletes = snapshot.document_deletes,
        explains = snapshot.explanations,
        aggregates = snapshot.aggregates,
        backups = snapshot.backups,
        ping_p50_us = snapshot.ping_latency.p50_micros,
        ping_p99_us = snapshot.ping_latency.p99_micros,
        read_p50_us = snapshot.document_read_latency.p50_micros,
        read_p99_us = snapshot.document_read_latency.p99_micros,
        write_p50_us = snapshot.document_write_latency.p50_micros,
        write_p99_us = snapshot.document_write_latency.p99_micros,
        delete_p50_us = snapshot.document_delete_latency.p50_micros,
        delete_p99_us = snapshot.document_delete_latency.p99_micros,
        query_p50_us = snapshot.query_latency.p50_micros,
        query_p99_us = snapshot.query_latency.p99_micros,
        explain_p50_us = snapshot.explain_latency.p50_micros,
        explain_p99_us = snapshot.explain_latency.p99_micros,
        aggregate_p50_us = snapshot.aggregate_latency.p50_micros,
        aggregate_p99_us = snapshot.aggregate_latency.p99_micros,
        backup_p50_us = snapshot.backup_latency.p50_micros,
        backup_p99_us = snapshot.backup_latency.p99_micros,
        metadata_p50_us = snapshot.metadata_latency.p50_micros,
        metadata_p99_us = snapshot.metadata_latency.p99_micros,
        ttl_sweeps = snapshot.ttl_sweeps,
        expired_documents = snapshot.expired_documents,
        ttl_errors = snapshot.ttl_errors,
        workflows_started = snapshot.workflows_started,
        workflows_completed = snapshot.workflows_completed,
        workflows_compensated = snapshot.workflows_compensated,
        workflows_failed = snapshot.workflows_failed,
        bucket_ops = snapshot.bucket_ops,
        bucket_read_p99_us = snapshot.bucket_get_latency.p99_micros,
        bucket_write_p99_us = snapshot.bucket_put_latency.p99_micros,
        bucket_delete_p99_us = snapshot.bucket_delete_latency.p99_micros,
        bucket_scan_p99_us = snapshot.bucket_scan_latency.p99_micros,
        "server metrics"
    );
}
