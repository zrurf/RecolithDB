//! Follower-side replication worker.
//!
//! The worker polls a leader through the client protocol, applies fetched
//! log entries into the local store, and persists the cursor so restarts
//! resume from the applied position.

use std::sync::Arc;
use std::time::Duration;

use recolith_backend::StorageBackend;
use recolith_client::ClientError;
use recolith_protocol::messages::ReplicationFetchRequest;

use crate::document::DocumentStore;
use crate::metrics::ServerMetrics;

/// Polls the leader for replication entries and applies them locally.
///
/// Connection failures and apply failures are logged and counted; the loop
/// reconnects and retries on the next tick.
/// Computes the poll delay after consecutive failures.
///
/// The delay doubles per failure from the base interval up to a 60 second
/// cap.
#[must_use]
pub fn replication_backoff_ms(base_ms: u64, failures: u32) -> u64 {
    if failures == 0 {
        return base_ms;
    }
    let shift = failures.min(10);
    base_ms
        .saturating_mul(1_u64 << shift)
        .min(60_000)
        .max(base_ms)
}

pub async fn run_replication_follower<B: StorageBackend>(
    store: Arc<DocumentStore<B>>,
    leader: String,
    auth_token: Option<Vec<u8>>,
    poll_interval_ms: u64,
    metrics: Arc<ServerMetrics>,
) {
    if poll_interval_ms == 0 {
        return;
    }
    let mut connection = None;
    let mut failures = 0_u32;
    loop {
        tokio::time::sleep(Duration::from_millis(replication_backoff_ms(
            poll_interval_ms,
            failures,
        )))
        .await;
        let client = match connection.as_mut() {
            Some(client) => client,
            None => {
                let mut config = recolith_client::ClientConfig::new(leader.clone());
                config.auth_token = auth_token.clone();
                match recolith_client::Client::connect(config).await {
                    Ok(client) => {
                        tracing::info!(%leader, "replication follower connected");
                        connection = Some(client);
                        connection.as_mut().expect("just connected")
                    }
                    Err(error) => {
                        metrics.replication_error();
                        failures = failures.saturating_add(1);
                        tracing::warn!(%leader, %error, "replication connect failed");
                        continue;
                    }
                }
            }
        };
        let (since_commit_ts, since_sequence_u16) = match store.replication_cursor() {
            Ok(cursor) => cursor,
            Err(error) => {
                metrics.replication_error();
                tracing::warn!(%error, "replication cursor read failed");
                continue;
            }
        };
        let request = ReplicationFetchRequest {
            meta: None,
            since_commit_ts,
            since_sequence: u32::from(since_sequence_u16),
            limit: 500,
        };
        match client.replication_fetch(&request).await {
            Ok(response) => {
                metrics.replication_leader_position(response.latest_commit_ts);
                if !response.entries.is_empty() {
                    match store.replicate_apply(&response.entries) {
                        Ok(stats) => {
                            metrics.replication_applied(stats.puts + stats.deletes);
                            if let Some(entry) = response.entries.last() {
                                metrics.replication_applied_position(entry.commit_ts);
                            }
                            tracing::debug!(
                                puts = stats.puts,
                                deletes = stats.deletes,
                                skips = stats.skips,
                                "replication batch applied"
                            );
                        }
                        Err(error) => {
                            metrics.replication_error();
                            failures = failures.saturating_add(1);
                            tracing::warn!(%error, "replication apply failed");
                            continue;
                        }
                    }
                }
                // Report the applied cursor so the leader can compact its
                // log; the follower identifies itself by its local backend.
                let (commit_ts, sequence) = match store.replication_cursor() {
                    Ok(cursor) => cursor,
                    Err(error) => {
                        metrics.replication_error();
                        tracing::warn!(%error, "replication cursor read failed");
                        continue;
                    }
                };
                let report = recolith_protocol::messages::ReplicationReportRequest {
                    meta: None,
                    follower_backend_id: store.local_backend_id().get(),
                    commit_ts,
                    sequence: u32::from(sequence),
                };
                if let Err(error) = client.replication_report(&report).await {
                    tracing::warn!(%error, "replication cursor report failed");
                }
                failures = 0;
            }
            Err(
                error @ ClientError::Server {
                    status: recolith_protocol::messages::status::MISSED_DATA,
                    ..
                },
            ) => {
                metrics.replication_error();
                tracing::error!(
                    %error,
                    "replication data was compacted before this follower's cursor;                      stop the follower, re-seed it from a backup, then restart"
                );
                if let Some(mut closed) = connection.take() {
                    let _ = closed.close().await;
                }
                return;
            }
            Err(error) => {
                metrics.replication_error();
                failures = failures.saturating_add(1);
                tracing::warn!(%error, "replication fetch failed");
                if let Some(mut closed) = connection.take() {
                    let _ = closed.close().await;
                }
            }
        }
    }
}
