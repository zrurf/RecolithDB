//! Replica leader lease protocol.
//!
//! The leader periodically writes a lease record to the backend for each
//! bucket it leads. Followers monitor the lease and can auto-promote when
//! the leader's lease expires, using the catalog alter path for atomic
//! first-writer-wins rotation.

use std::sync::Arc;
use std::time::Duration;

use recolith_backend::{Snapshot, StorageBackend, Transaction};
use recolith_catalog::CatalogAlter;
use recolith_common::BucketId;

use crate::document::DocumentStore;
use crate::metrics::ServerMetrics;

const LEASE_PREFIX: &[u8] = b"\0recolith/repllease/";

fn lease_key(bucket_id: BucketId) -> Vec<u8> {
    let mut key = Vec::with_capacity(LEASE_PREFIX.len() + 8);
    key.extend_from_slice(LEASE_PREFIX);
    key.extend_from_slice(&bucket_id.get().to_be_bytes());
    key
}

/// Returns `(leader_backend_id, expiry_unix_micros)` for the bucket's lease,
/// or `None` when no lease exists.
fn read_lease(
    backend: &impl StorageBackend,
    bucket_id: BucketId,
) -> Result<Option<(u64, u64)>, recolith_backend::BackendError> {
    let storage = backend.snapshot()?;
    let Some(value) = storage.get(&lease_key(bucket_id))? else {
        return Ok(None);
    };
    if value.len() != 16 {
        return Ok(None);
    }
    let backend_id = u64::from_be_bytes(value[..8].try_into().expect("eight bytes"));
    let expiry = u64::from_be_bytes(value[8..].try_into().expect("eight bytes"));

    Ok(Some((backend_id, expiry)))
}

/// Returns the set of bucket IDs where `backend_id` is the replica leader.
fn leader_buckets(snapshot: &recolith_catalog::CatalogSnapshot, backend_id: u64) -> Vec<BucketId> {
    snapshot
        .replica_sets
        .iter()
        .filter(|(_, set)| set.leader().get() == backend_id)
        .map(|(bucket_id, _)| *bucket_id)
        .collect()
}

/// Returns the set of bucket IDs where `backend_id` is a replica follower.
fn follower_buckets(
    snapshot: &recolith_catalog::CatalogSnapshot,
    backend_id: u64,
) -> Vec<BucketId> {
    snapshot
        .replica_sets
        .iter()
        .filter(|(_, set)| {
            set.members().iter().any(|member| {
                member.backend_id().get() == backend_id
                    && member.role() == recolith_catalog::ReplicaRole::Follower
            })
        })
        .map(|(bucket_id, _)| *bucket_id)
        .collect()
}

/// Leader heartbeat: periodically writes lease records for every bucket this
/// backend leads. The lease expiry is `now + ttl_secs`.
pub async fn run_lease_heartbeat<B: StorageBackend>(
    store: Arc<DocumentStore<B>>,
    interval_secs: u64,
    ttl_secs: u64,
    metrics: Arc<ServerMetrics>,
) {
    if interval_secs == 0 {
        return;
    }
    let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let snapshot = match store.catalog_snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                tracing::warn!(%error, "lease heartbeat: catalog snapshot failed");
                continue;
            }
        };
        let local = store.local_backend_id().get();
        let buckets = leader_buckets(&snapshot, local);
        let now = now_micros();
        let expiry = now + (ttl_secs * 1_000_000);

        for bucket_id in &buckets {
            let key = lease_key(*bucket_id);
            let value: Vec<u8> = local
                .to_be_bytes()
                .iter()
                .chain(expiry.to_be_bytes().iter())
                .copied()
                .collect();
            let mut transaction = match store.backend().begin(Default::default()) {
                Ok(txn) => txn,
                Err(error) => {
                    metrics.replication_error();
                    tracing::warn!(%error, "lease heartbeat: begin failed");
                    break;
                }
            };
            transaction.put(&key, value);
            if let Err(error) = transaction.commit() {
                metrics.replication_error();
                tracing::warn!(%error, "lease heartbeat: commit failed");
                break;
            }
        }
        if !buckets.is_empty() {
            tracing::debug!(buckets = buckets.len(), "lease heartbeat written");
        }
    }
}

/// Follower monitor: periodically checks the lease for every bucket this
/// backend follows. When the lease expires and `auto_promote` is enabled,
/// attempts to promote this backend to leader via the catalog alter path.
pub async fn run_lease_monitor<B: StorageBackend>(
    store: Arc<DocumentStore<B>>,
    interval_secs: u64,
    auto_promote: bool,
    metrics: Arc<ServerMetrics>,
) {
    if interval_secs == 0 {
        return;
    }
    let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let snapshot = match store.catalog_snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                tracing::warn!(%error, "lease monitor: catalog snapshot failed");
                continue;
            }
        };
        let local = store.local_backend_id().get();
        let buckets = follower_buckets(&snapshot, local);
        let now = now_micros();

        for bucket_id in &buckets {
            let lease = match read_lease(store.backend(), *bucket_id) {
                Ok(lease) => lease,
                Err(error) => {
                    tracing::warn!(%error, "lease monitor: read failed");
                    continue;
                }
            };
            let Some((lease_leader, expiry)) = lease else {
                continue;
            };
            if expiry > now {
                continue; // lease still valid
            }
            metrics.replication_error();
            tracing::warn!(
                bucket = bucket_id.get(),
                lease_leader,
                "leader lease expired"
            );
            if !auto_promote {
                tracing::warn!(
                    bucket = bucket_id.get(),
                    "auto_promote is disabled; operator intervention required"
                );
                continue;
            }
            // Try to promote this backend via the catalog alter path.
            // The alter is atomic (first-writer-wins), so only one follower
            // can successfully rotate.
            let alter = CatalogAlter::ReplicaLeader {
                bucket: *bucket_id,
                backend: recolith_common::BackendId::new(local),
            };
            match store.alter_catalog(alter, None, None) {
                Ok(generation) => {
                    tracing::info!(
                        bucket = bucket_id.get(),
                        local_backend = local,
                        generation = generation.get(),
                        "auto-promoted to leader after lease expiry"
                    );
                }
                Err(error) => {
                    tracing::warn!(
                        bucket = bucket_id.get(),
                        %error,
                        "auto-promote failed (another follower may have won)"
                    );
                }
            }
        }
    }
}

fn now_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_micros()).unwrap_or(u64::MAX))
        .unwrap_or(u64::MAX)
}
