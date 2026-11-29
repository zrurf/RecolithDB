//! Replica leader lease protocol.
//!
//! The leader periodically writes a lease record to the backend for each
//! bucket it leads. Followers monitor the lease and can auto-promote when
//! the leader's lease expires, using the catalog alter path for atomic
//! first-writer-wins rotation.

use std::sync::Arc;
use std::time::Duration;

use recolith_backend::{Snapshot, StorageBackend};
use recolith_catalog::CatalogAlter;
use recolith_common::BucketId;

use crate::document::{DocumentStore, lease_record_key};
use crate::metrics::ServerMetrics;

/// Bound on one follower's vote-round exchange (connect, query, close).
const VOTE_ROUND_TIMEOUT_MS: u64 = 500;

fn lease_key(bucket_id: BucketId) -> Vec<u8> {
    lease_record_key(bucket_id)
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
            // The lease record and its replication entry commit together so
            // followers install the lease from the log.
            if let Err(error) = store.capture_replication_lease(*bucket_id, local, expiry) {
                metrics.replication_error();
                tracing::warn!(%error, "lease heartbeat: capture failed");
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
/// attempts to promote this backend to leader via the catalog alter path
/// after a live vote round against the other followers.
pub async fn run_lease_monitor<B: StorageBackend>(
    store: Arc<DocumentStore<B>>,
    interval_secs: u64,
    auto_promote: bool,
    auth_token: Option<Vec<u8>>,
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

        'buckets: for bucket_id in &buckets {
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
            // Leader completeness: a candidate must not trail another
            // follower, or promoting would discard tail writes that only a
            // more up-to-date follower holds. The leader's last cursor view
            // is the observation: a candidate whose own view entry trails
            // another follower defers to it. A candidate the leader never
            // observed compares its live cursor instead — a follower that
            // seeded or caught up to the source head holds at least the
            // view's newest position, while a trailing one does not. Equal
            // cursors resolve through the alter's first-writer-wins.
            match store.replication_leader_view(*bucket_id) {
                Ok(Some(view)) => {
                    let mine = view
                        .iter()
                        .find(|(follower, _, _)| *follower == local)
                        .map(|&(_, ts, seq)| (ts, seq));
                    let (my_ts, my_seq) = match mine {
                        Some(position) => position,
                        None => match store.replication_cursor() {
                            Ok(cursor) => cursor,
                            Err(error) => {
                                tracing::warn!(%error, "lease monitor: cursor read failed");
                                continue;
                            }
                        },
                    };
                    if let Some((ahead_ts, ahead)) = view.iter().find_map(|&(follower, ts, seq)| {
                        (follower != local && (ts, seq) > (my_ts, my_seq)).then_some((ts, follower))
                    }) {
                        tracing::warn!(
                            bucket = bucket_id.get(),
                            local_backend = local,
                            ahead_backend = ahead,
                            ahead_commit_ts = ahead_ts,
                            "promotion deferred: another follower holds newer data"
                        );
                        continue;
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(%error, "lease monitor: leader view read failed");
                    continue;
                }
            }
            // Live vote round: compare our applied cursor with the other
            // followers' live cursors right now. The leader's heartbeat view
            // goes stale the moment it is written, so writes committed after
            // it are invisible to the view check alone; the live round
            // closes that window. Unreachable followers cannot be compared
            // and are skipped — first-writer-wins and the probe/resync flow
            // reconcile them later.
            let my_cursor = match store.replication_cursor() {
                Ok(cursor) => cursor,
                Err(error) => {
                    tracing::warn!(%error, "lease monitor: cursor read failed");
                    continue;
                }
            };
            let Some(replica_set) = snapshot.replica_sets.get(bucket_id) else {
                continue;
            };
            for member in replica_set.members() {
                let backend = member.backend_id();
                if backend.get() == local
                    || member.role() != recolith_catalog::ReplicaRole::Follower
                {
                    continue;
                }
                let Some(descriptor) = snapshot.backends.get(&backend) else {
                    continue;
                };
                let address = descriptor.address();
                if address.is_empty() {
                    continue;
                }
                let round = async {
                    let mut config = recolith_client::ClientConfig::new(address.to_owned());
                    config.auth_token = auth_token.clone();
                    let mut client = recolith_client::Client::connect(config).await?;
                    let request = recolith_protocol::messages::ReplicationCursorRequest {
                        meta: None,
                        bucket_id: bucket_id.get(),
                    };
                    let response = client.replication_cursor(&request).await?;
                    client.close().await?;
                    Ok::<_, recolith_client::ClientError>((
                        response.commit_ts,
                        u16::try_from(response.sequence).unwrap_or(u16::MAX),
                    ))
                };
                match tokio::time::timeout(Duration::from_millis(VOTE_ROUND_TIMEOUT_MS), round)
                    .await
                {
                    Ok(Ok(position)) if position > my_cursor => {
                        tracing::warn!(
                            bucket = bucket_id.get(),
                            local_backend = local,
                            ahead_backend = backend.get(),
                            "promotion deferred: a live follower holds newer data"
                        );
                        continue 'buckets;
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        tracing::debug!(backend = backend.get(), %error, "vote round failed");
                    }
                    Err(_) => {
                        tracing::debug!(backend = backend.get(), "vote round timed out");
                    }
                }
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
