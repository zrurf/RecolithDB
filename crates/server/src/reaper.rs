//! Background document expiry reaper.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use recolith_backend::StorageBackend;

use crate::document::DocumentStore;
use crate::metrics::ServerMetrics;

/// Runs periodic TTL sweeps until the task is aborted.
pub async fn run_ttl_reaper<B: StorageBackend>(
    store: Arc<DocumentStore<B>>,
    interval_secs: u64,
    batch_size: usize,
    metrics: Arc<ServerMetrics>,
) {
    if interval_secs == 0 || batch_size == 0 {
        return;
    }
    let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let outcome = tokio::task::spawn_blocking({
            let store = Arc::clone(&store);
            move || store.sweep_expired(now_micros(), batch_size)
        })
        .await;
        match outcome {
            Ok(Ok(sweep)) => {
                metrics.ttl_sweep(sweep.deleted);
                if sweep.deleted > 0 {
                    tracing::info!(
                        scanned = sweep.scanned,
                        deleted = sweep.deleted,
                        "deleted expired documents"
                    );
                }
            }
            Ok(Err(error)) => {
                metrics.ttl_error();
                tracing::warn!(%error, "TTL sweep failed");
            }
            Err(error) => {
                metrics.ttl_error();
                tracing::warn!(%error, "TTL worker failed");
            }
        }
        let store = Arc::clone(&store);
        let outcome = tokio::task::spawn_blocking(move || {
            store.reconcile_reservations(now_micros(), batch_size)
        })
        .await;
        match outcome {
            Ok(Ok(stats)) => {
                if stats.confirmed > 0 || stats.released > 0 {
                    tracing::info!(
                        checked = stats.checked,
                        confirmed = stats.confirmed,
                        released = stats.released,
                        "reconciled unique reservations"
                    );
                }
            }
            Ok(Err(error)) => {
                metrics.ttl_error();
                tracing::warn!(%error, "reservation reconcile failed");
            }
            Err(error) => {
                metrics.ttl_error();
                tracing::warn!(%error, "reservation worker failed");
            }
        }
    }
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
        })
}

/// Runs scheduled automatic backups into the configured directory and prunes
/// old `auto-` files beyond the retention count.
///
/// Automatic backups use `store.backup`, so they run under the same locks and
/// read gate as operator-triggered backups.
pub async fn run_auto_backups<B: StorageBackend>(
    store: Arc<DocumentStore<B>>,
    directory: std::path::PathBuf,
    interval_secs: u64,
    keep: usize,
    metrics: Arc<ServerMetrics>,
) {
    if interval_secs == 0 {
        return;
    }
    let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let unix_micros = now_micros();
        let name = format!("auto-{unix_micros:020}");
        let outcome = tokio::task::spawn_blocking({
            let store = Arc::clone(&store);
            let name = name.clone();
            move || store.backup(&name)
        })
        .await;
        match outcome {
            Ok(Ok((stats, _))) => {
                metrics.auto_backup();
                tracing::info!(
                    name,
                    entries = stats.entries,
                    bytes = stats.bytes,
                    "automatic backup written"
                );
            }
            Ok(Err(error)) => {
                metrics.auto_backup_error();
                tracing::warn!(%error, "automatic backup failed");
            }
            Err(error) => {
                metrics.auto_backup_error();
                tracing::warn!(%error, "automatic backup worker failed");
            }
        }
        prune_auto_backups(&directory, keep);
    }
}

fn prune_auto_backups(directory: &std::path::Path, keep: usize) {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };
    let mut names: Vec<String> = entries
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.file_type().map(|ty| ty.is_file()).unwrap_or(false))
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| name.starts_with("auto-"))
        .collect();
    names.sort();
    if names.len() > keep {
        for name in &names[..names.len() - keep] {
            if std::fs::remove_file(directory.join(name)).is_ok() {
                tracing::info!(name, "pruned old automatic backup");
            }
        }
    }
}
