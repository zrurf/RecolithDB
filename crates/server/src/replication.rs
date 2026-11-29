//! Follower-side replication worker.
//!
//! The worker resolves the current leader from its local catalog, polls it
//! through the client protocol, applies fetched log entries into the local
//! store, and persists the cursor so restarts resume from the applied
//! position. Seeding runs against every new polling source — on startup,
//! after failover, or when falling back to a configured seed — because a
//! source's log may not cover entries the cursor references. A seed applies
//! the source's catalog snapshot and full data, so the follower converges on
//! metadata and data together.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use prost::Message as _;
use recolith_backend::StorageBackend;
use recolith_client::ClientError;
use recolith_protocol::messages::ReplicationFetchRequest;

use crate::config::ReplicationMode;
use crate::document::{DocumentStore, LeaderResolution};
use crate::metrics::ServerMetrics;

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

/// How often the Local-resolution probe runs, in poll ticks. At the default
/// 500 ms poll this probes every 5 seconds.
const PROBE_EVERY_TICKS: u32 = 10;

/// Entries fetched per incremental or seed request.
const REPLICATION_BATCH_LIMIT: u32 = 500;
/// Idle ticks between push-follower cursor re-reports to the candidates:
/// the discovery path for a rotated leader and the pull fallback when
/// pushes stall. At the default 500 ms keepalive this re-reports every
/// 5 seconds.
const REPORT_FALLBACK_TICKS: u32 = 10;
/// Consecutive stalled fallback cycles (no generation and no cursor
/// movement) before the push follower re-seeds from a candidate. Three
/// cycles at the default keepalive is roughly three seconds of total
/// stagnation.
const STALL_RESEED_ROUNDS: u32 = 3;

/// Probes the configured seeds for a catalog generation newer than the
/// local one and adopts the newer snapshot.
///
/// Returns whether a newer catalog was adopted. A seed at or behind the
/// local generation is discarded untouched — applying its data page would
/// overwrite newer local records with stale ones.
async fn probe_rotation<B: StorageBackend>(
    store: &DocumentStore<B>,
    seeds: &[String],
    auth_token: &Option<Vec<u8>>,
) -> bool {
    let local_generation = store.catalog_generation().get();
    for seed in seeds {
        let mut config = recolith_client::ClientConfig::new(seed.clone());
        config.auth_token = auth_token.clone();
        let mut client = match recolith_client::Client::connect(config).await {
            Ok(client) => client,
            Err(_) => continue,
        };
        let probe = ReplicationFetchRequest {
            meta: None,
            since_commit_ts: 0,
            since_sequence: 0,
            limit: REPLICATION_BATCH_LIMIT,
            seed: true,
            seed_after: Vec::new(),
        };
        let outcome = client.replication_fetch(&probe).await;
        let _ = client.close().await;
        let Ok(response) = outcome else {
            continue;
        };
        // The first seed page always opens with the source's catalog
        // snapshot.
        let Some(entry) = response.entries.iter().find(|entry| entry.catalog) else {
            continue;
        };
        let Ok(data) =
            recolith_protocol::messages::CatalogSnapshotData::decode(entry.payload.as_slice())
        else {
            continue;
        };
        if data.generation <= local_generation {
            continue;
        }
        match store.replicate_apply(&response.entries) {
            Ok(_) => return true,
            Err(error) => {
                tracing::warn!(%error, "rotation probe apply failed");
                return false;
            }
        }
    }

    false
}

/// Polls the current leader for replication entries and applies them locally.
///
/// The poll source is resolved from the local catalog first (the unique
/// replica leader's advertised address) and falls back to the configured
/// seeds. A leader does not poll anyone. Connection failures and apply
/// failures are logged and counted; the loop reconnects and retries on the
/// next tick with exponential backoff.
pub async fn run_replication_follower<B: StorageBackend>(
    store: Arc<DocumentStore<B>>,
    seeds: Vec<String>,
    auth_token: Option<Vec<u8>>,
    poll_interval_ms: u64,
    mode: ReplicationMode,
    metrics: Arc<ServerMetrics>,
) {
    if poll_interval_ms == 0 || seeds.is_empty() {
        return;
    }
    if mode == ReplicationMode::Push {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        run_push_follower(&store, &seeds, &auth_token, poll_interval_ms, stop, metrics).await;
        return;
    }
    let mut connection: Option<(recolith_client::Client, String)> = None;
    let mut last_source: Option<String> = None;
    let mut persisted_source = store.replication_source().ok().flatten();
    let mut source_identity: Option<u64> = None;
    let mut failures = 0_u32;
    let mut seed_needed = false;
    let mut ticks_until_probe = 0_u32;
    let mut drain = false;
    loop {
        // A full batch means the source has more entries than one fetch
        // carries: skip the inter-poll sleep and drain continuously, or a
        // write quorum waiting on the follower's cursor would be bounded by
        // one batch per poll interval.
        if !drain {
            tokio::time::sleep(Duration::from_millis(replication_backoff_ms(
                poll_interval_ms,
                failures,
            )))
            .await;
        }
        drain = false;
        let resolution = match store.resolve_leader() {
            Ok(resolution) => resolution,
            Err(error) => {
                tracing::warn!(%error, "replication leader resolution failed");
                continue;
            }
        };
        if resolution == LeaderResolution::Local {
            // This backend leads the catalog's replica sets; its own log is
            // authoritative and polling is unnecessary. Reads on the leader
            // are never staleness-bounded. A low-frequency probe catches a
            // rotation this backend missed — for example after returning
            // from a partition — by comparing catalog generations with the
            // configured seeds and adopting a newer snapshot, which turns
            // this backend back into a follower of the new leader.
            if let Some((mut client, _)) = connection.take() {
                let _ = client.close().await;
            }
            store.mark_replication_follower(false);
            store.mark_read_fresh();
            failures = 0;
            ticks_until_probe = ticks_until_probe.saturating_sub(1);
            if ticks_until_probe == 0 {
                ticks_until_probe = PROBE_EVERY_TICKS;
                if probe_rotation(&store, &seeds, &auth_token).await {
                    tracing::info!("adopted a newer catalog through the rotation probe");
                }
            }
            continue;
        }
        let mut candidates = Vec::new();
        if let LeaderResolution::Remote { address, .. } = &resolution {
            candidates.push(address.clone());
        }
        for seed in &seeds {
            if !candidates.contains(seed) {
                candidates.push(seed.clone());
            }
        }
        // Drop the connection when its source is no longer a candidate, for
        // example after the catalog switched to a promoted leader.
        if let Some((_, source)) = connection.as_ref()
            && !candidates.contains(source)
            && let Some((mut client, _)) = connection.take()
        {
            let _ = client.close().await;
        }
        if connection.is_none() {
            let mut established = None;
            for candidate in &candidates {
                let mut config = recolith_client::ClientConfig::new(candidate.clone());
                config.auth_token = auth_token.clone();
                match recolith_client::Client::connect(config).await {
                    Ok(client) => {
                        tracing::info!(source = %candidate, "replication follower connected");
                        established = Some((client, candidate.clone()));
                        break;
                    }
                    Err(error) => {
                        metrics.replication_error();
                        failures = failures.saturating_add(1);
                        tracing::warn!(source = %candidate, %error, "replication connect failed");
                    }
                }
            }
            let Some((client, address)) = established else {
                continue;
            };
            store.mark_replication_follower(true);
            // A source other than the persisted one may hold a shorter log
            // than the cursor assumes — for example a promoted follower's
            // log starts at its promotion. Re-seed so the local state
            // converges on the new source's full data. The same source
            // resumes incrementally from the persisted cursor, so restarts
            // skip the full seed pass.
            let source_id = store.backend_id_for_address(&address).ok().flatten();
            let known_same = match (persisted_source, source_id) {
                (Some(persisted), Some(current)) => persisted == current,
                _ => false,
            };
            let runtime_same = last_source
                .as_ref()
                .is_some_and(|previous| previous == &address);
            seed_needed = !known_same && !runtime_same;
            last_source = Some(address.clone());
            source_identity = source_id;
            connection = Some((client, address));
        }
        if seed_needed {
            let Some((client, _)) = connection.as_mut() else {
                continue;
            };
            if seed_from_source(&store, client, &metrics).await {
                seed_needed = false;
                failures = 0;
                confirm_source(&store, source_identity, &mut persisted_source);
            } else {
                failures = failures.saturating_add(1);
                if let Some((mut closed, _)) = connection.take() {
                    let _ = closed.close().await;
                }
            }
            continue;
        }
        let Some((client, _)) = connection.as_mut() else {
            continue;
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
            limit: REPLICATION_BATCH_LIMIT,
            seed: false,
            seed_after: Vec::new(),
        };
        match client.replication_fetch(&request).await {
            Ok(response) => {
                metrics.replication_leader_position(response.latest_commit_ts);
                confirm_source(&store, source_identity, &mut persisted_source);
                // Track the source head so a promotion after a partial
                // catch-up still allocates commit timestamps above every
                // position the source may have used.
                if let Err(error) = store.observe_replication_head(response.latest_commit_ts) {
                    tracing::warn!(%error, "replication clock observe failed");
                }
                if response.entries.len() as u32 >= REPLICATION_BATCH_LIMIT {
                    // The source holds more entries than one fetch carried;
                    // pull again immediately.
                    drain = true;
                }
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
                // Reads are bounded by the staleness policy only while the
                // follower trails the source head.
                if commit_ts == response.latest_commit_ts
                    && sequence == u16::try_from(response.latest_sequence).unwrap_or(u16::MAX)
                {
                    store.mark_read_fresh();
                } else {
                    store.mark_read_stale();
                }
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
                _error @ ClientError::Server {
                    status: recolith_protocol::messages::status::MISSED_DATA,
                    ..
                },
            ) => {
                // The source's log was compacted past this follower's
                // cursor; rebuild the full state from the same source.
                tracing::info!("source log compacted past cursor; re-seeding");
                if !seed_from_source(&store, client, &metrics).await {
                    metrics.replication_error();
                    if let Some((mut closed, _)) = connection.take() {
                        let _ = closed.close().await;
                    }
                }
                failures = 0;
            }
            Err(error) => {
                metrics.replication_error();
                failures = failures.saturating_add(1);
                tracing::warn!(%error, "replication fetch failed");
                if let Some((mut closed, _)) = connection.take() {
                    let _ = closed.close().await;
                }
            }
        }
    }
}

/// Persists the current source's backend identifier after a successful
/// fetch so restarts resume incrementally instead of re-seeding.
fn confirm_source<B: StorageBackend>(
    store: &DocumentStore<B>,
    source_identity: Option<u64>,
    persisted_source: &mut Option<u64>,
) {
    let Some(current) = source_identity else {
        return;
    };
    if *persisted_source == Some(current) {
        return;
    }
    match store.record_replication_source(current) {
        Ok(()) => *persisted_source = Some(current),
        Err(error) => tracing::warn!(%error, "replication source persist failed"),
    }
}

/// Reconciles per-follower push sender tasks with the catalog's follower
/// set. Runs on the push leader: one sender per follower, restarted when
/// the follower set changes.
pub async fn run_push_leader<B: StorageBackend>(
    store: Arc<DocumentStore<B>>,
    auth_token: Option<Vec<u8>>,
    poll_interval_ms: u64,
    metrics: Arc<ServerMetrics>,
    stop: Arc<std::sync::atomic::AtomicBool>,
) {
    use std::sync::atomic::Ordering;

    let keepalive = Duration::from_millis(poll_interval_ms.max(100));
    let mut senders: BTreeMap<u64, tokio::task::JoinHandle<()>> = BTreeMap::new();
    loop {
        if stop.load(Ordering::Relaxed) {
            for (_, handle) in std::mem::take(&mut senders) {
                handle.abort();
            }
            return;
        }
        tokio::time::sleep(keepalive).await;
        let Ok(snapshot) = store.catalog_snapshot() else {
            continue;
        };
        let local = store.local_backend_id().get();
        let mut wanted: BTreeMap<u64, String> = BTreeMap::new();
        for set in snapshot.replica_sets.values() {
            if set.leader().get() != local {
                continue;
            }
            for member in set.members() {
                if member.role() != recolith_catalog::ReplicaRole::Follower {
                    continue;
                }
                let id = member.backend_id().get();
                if id == local {
                    continue;
                }
                if let Some(descriptor) = snapshot.backends.get(&member.backend_id())
                    && !descriptor.address().is_empty()
                {
                    wanted.insert(id, descriptor.address().to_owned());
                }
            }
        }
        for (id, address) in wanted.clone() {
            eprintln!("DIAG reconcile: local={local} spawn={id}");
            senders.entry(id).or_insert_with(|| {
                tokio::spawn(run_push_sender(
                    Arc::clone(&store),
                    id,
                    address,
                    auth_token.clone(),
                    poll_interval_ms,
                    Arc::clone(&stop),
                    Arc::clone(&metrics),
                ))
            });
        }
        let vanished: Vec<u64> = senders
            .keys()
            .copied()
            .filter(|id| !wanted.contains_key(id))
            .collect();
        for id in vanished {
            if let Some(handle) = senders.remove(&id) {
                handle.abort();
            }
        }
    }
}

/// Pushes committed log entries to one follower.
///
/// The sender waits for capture notifications (or the keepalive interval),
/// fetches entries after the follower's last acknowledged position, and
/// pushes them. The acknowledgment doubles as the cursor report, feeding
/// the leader's cursor map that lease quorum, write quorum, and log
/// compaction read — acknowledgment latency is one round trip.
async fn run_push_sender<B: StorageBackend>(
    store: Arc<DocumentStore<B>>,
    follower_id: u64,
    address: String,
    auth_token: Option<Vec<u8>>,
    poll_interval_ms: u64,
    stop: Arc<std::sync::atomic::AtomicBool>,
    metrics: Arc<ServerMetrics>,
) {
    use std::sync::atomic::Ordering;

    let keepalive = Duration::from_millis(poll_interval_ms.max(100));
    let mut connection = None;
    // The sender starts once the follower has reported a cursor: the
    // follower seeds first and reports, so every push chains from the
    // follower's own position.
    let mut last_sent: Option<(u64, u16)> = None;
    let mut drain = false;
    loop {
        if !drain {
            store.wait_for_push(keepalive).await;
        }
        drain = false;
        if stop.load(Ordering::Relaxed) {
            return;
        }
        // A sender only runs while its node still believes it leads. When
        // the catalog says otherwise — a self-healed partitioned leader
        // adopting the promoted follower's snapshot, or a demotion — the
        // sender exits and the leader reconciler restarts it if leadership
        // returns. This stops lease renewals from a partitioned leader so
        // the followers' monitors can promote.
        let resolution_now = store.resolve_leader();
        if !matches!(resolution_now, Ok(LeaderResolution::Local)) {
            eprintln!("DIAG sender: f={follower_id} not leader, exiting");
            return;
        }
        eprintln!(
            "DIAG sender: f={follower_id} iter sent={:?} stop={}",
            last_sent,
            stop.load(std::sync::atomic::Ordering::Relaxed)
        );
        let Some(&(sent_ts, sent_seq)) = last_sent.as_ref() else {
            let cursors = store.replication_follower_cursors();
            if let Some(&(_, ts, seq)) = cursors
                .iter()
                .find(|(backend, _, _)| *backend == follower_id)
            {
                last_sent = Some((ts, seq));
            } else {
                tokio::time::sleep(keepalive).await;
            }
            continue;
        };
        let Ok((head_ts, head_seq)) = store.replication_head() else {
            continue;
        };
        if (head_ts, head_seq) <= (sent_ts, sent_seq) {
            continue;
        }
        let Ok(entries) =
            store.replication_entries(sent_ts, sent_seq, REPLICATION_BATCH_LIMIT as usize)
        else {
            eprintln!("DIAG sender: f={follower_id} fetch failed");
            continue;
        };
        eprintln!("DIAG sender: f={follower_id} fetched={}", entries.len());
        if entries.is_empty() {
            eprintln!("DIAG sender: f={follower_id} EMPTY fetch sent=({sent_ts},{sent_seq})");
        }
        if entries.is_empty() {
            last_sent = Some((head_ts, head_seq));
            continue;
        }
        if connection.is_none() {
            let mut config = recolith_client::ClientConfig::new(address.clone());
            config.auth_token = auth_token.clone();
            match recolith_client::Client::connect(config).await {
                Ok(client) => connection = Some(client),
                Err(_) => {
                    metrics.replication_error();
                    continue;
                }
            }
        }
        let Some(client) = connection.as_mut() else {
            continue;
        };
        let request = recolith_protocol::messages::ReplicationPushRequest {
            meta: None,
            entries: entries.clone(),
            head_commit_ts: head_ts,
            head_sequence: u32::from(head_seq),
        };
        match client.replication_push(&request).await {
            Ok(response) => {
                let applied = (
                    response.commit_ts,
                    u16::try_from(response.sequence).unwrap_or(u16::MAX),
                );
                eprintln!(
                    "DIAG sender: f={follower_id} ack=({}, {})",
                    applied.0, applied.1
                );
                // The acknowledgment doubles as the cursor report.
                let _ = store.replication_report(follower_id, applied.0, applied.1);
                metrics.replication_applied(entries.len() as u64);
                last_sent = Some(applied);
                if entries.len() as u32 >= REPLICATION_BATCH_LIMIT {
                    drain = true;
                }
            }
            Err(error) => {
                metrics.replication_error();
                tracing::warn!(follower = follower_id, %error, "push delivery failed");
                if let Some(mut closed) = connection.take() {
                    let _ = closed.close().await;
                }
            }
        }
    }
}

/// Reports the local cursor to the first reachable candidate.
///
/// Returns the candidate that rejected the cursor with `MISSED_DATA`: that
/// source has compacted past the local position, so the follower must
/// re-seed from it instead of reporting.
///
/// Push-mode followers re-report periodically: after a rotation the new
/// leader must learn the cursor before its sender can resume, and the
/// follower's own catalog only learns about the rotation from the snapshot
/// that push delivers — so the re-report cannot wait for the generation to
/// change. It is also the pull fallback when pushes stall.
async fn report_cursor_to_candidates<B: StorageBackend>(
    store: &DocumentStore<B>,
    candidates: &[String],
    auth_token: &Option<Vec<u8>>,
) -> Option<String> {
    let Ok((commit_ts, sequence)) = store.replication_cursor() else {
        return None;
    };
    eprintln!(
        "DIAG fallback: reporting cursor=({}, {}) to {:?}",
        commit_ts, sequence, candidates
    );
    for candidate in candidates {
        let mut config = recolith_client::ClientConfig::new(candidate.clone());
        config.auth_token = auth_token.clone();
        let mut client = match recolith_client::Client::connect(config).await {
            Ok(client) => client,
            Err(_) => continue,
        };
        let report = recolith_protocol::messages::ReplicationReportRequest {
            meta: None,
            follower_backend_id: store.local_backend_id().get(),
            commit_ts,
            sequence: u32::from(sequence),
        };
        let outcome = client.replication_report(&report).await;
        let _ = client.close().await;
        match outcome {
            Ok(_) => return None,
            Err(ClientError::Server {
                status: recolith_protocol::messages::status::MISSED_DATA,
                ..
            }) => {
                return Some(candidate.clone());
            }
            Err(_) => continue,
        }
    }

    None
}

/// The push-mode follower: seeds when the source is not the persisted one,
/// reports its cursor so the leader's sender resumes from it, then idles —
/// pushes arrive through this node's server. The loop re-reports whenever
/// the catalog generation changes (a new leader must learn the cursor) and
/// hands control back to the outer loop once this backend leads, which
/// keeps the self-healing probe alive.
async fn run_push_follower<B: StorageBackend>(
    store: &DocumentStore<B>,
    seeds: &[String],
    auth_token: &Option<Vec<u8>>,
    poll_interval_ms: u64,
    stop: Arc<std::sync::atomic::AtomicBool>,
    metrics: Arc<ServerMetrics>,
) {
    use std::sync::atomic::Ordering;

    let keepalive = Duration::from_millis(poll_interval_ms.max(100));
    let mut persisted_source = store.replication_source().ok().flatten();
    let mut failures = 0_u32;
    let mut ticks_until_probe = 0_u32;
    loop {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(replication_backoff_ms(
            poll_interval_ms,
            failures,
        )))
        .await;
        let resolution = match store.resolve_leader() {
            Ok(resolution) => resolution,
            Err(error) => {
                tracing::warn!(%error, "push follower: leader resolution failed");
                continue;
            }
        };
        if resolution == LeaderResolution::Local {
            store.mark_replication_follower(false);
            store.mark_read_fresh();
            failures = 0;
            ticks_until_probe = ticks_until_probe.saturating_sub(1);
            if ticks_until_probe == 0 {
                ticks_until_probe = PROBE_EVERY_TICKS;
                if probe_rotation(store, seeds, auth_token).await {
                    tracing::info!("adopted a newer catalog through the rotation probe");
                }
            }
            continue;
        }
        let mut candidates = Vec::new();
        if let LeaderResolution::Remote { address, .. } = &resolution {
            candidates.push(address.clone());
        }
        for seed in seeds {
            if !candidates.contains(seed) {
                candidates.push(seed.clone());
            }
        }
        let mut connected = None;
        for candidate in &candidates {
            let mut config = recolith_client::ClientConfig::new(candidate.clone());
            config.auth_token = auth_token.clone();
            match recolith_client::Client::connect(config).await {
                Ok(client) => {
                    connected = Some((client, candidate.clone()));
                    break;
                }
                Err(error) => {
                    metrics.replication_error();
                    tracing::warn!(source = %candidate, %error, "push follower connect failed");
                }
            }
        }
        let Some((mut client, address)) = connected else {
            failures = failures.saturating_add(1);
            continue;
        };
        store.mark_replication_follower(true);
        let source_id = store.backend_id_for_address(&address).ok().flatten();
        let seed_needed = match (persisted_source, source_id) {
            (Some(persisted), Some(current)) => persisted != current,
            _ => true,
        };
        eprintln!("DIAG follower: seed_needed={seed_needed}");
        if seed_needed && seed_from_source(store, &mut client, &metrics).await {
            eprintln!("DIAG follower: seed ok");
            failures = 0;
        } else if seed_needed {
            eprintln!("DIAG follower: seed failed");
            failures = failures.saturating_add(1);
            failures = failures.saturating_add(1);
            let _ = client.close().await;
            continue;
        }
        if let Ok((commit_ts, sequence)) = store.replication_cursor() {
            let report = recolith_protocol::messages::ReplicationReportRequest {
                meta: None,
                follower_backend_id: store.local_backend_id().get(),
                commit_ts,
                sequence: u32::from(sequence),
            };
            let _ = client.replication_report(&report).await;
        }
        confirm_source(store, source_id, &mut persisted_source);
        let _ = client.close().await;
        let mut reported_generation = store.catalog_generation().get();
        let mut ticks_since_report = 0_u32;
        let mut stall_rounds = 0_u32;
        let mut last_seen = (store.catalog_generation().get(), 0_u64, 0_u16);
        loop {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            store.wait_for_push(keepalive).await;
            ticks_since_report += 1;
            let generation = store.catalog_generation().get();
            if generation != reported_generation {
                reported_generation = generation;
                ticks_since_report = 0;
                stall_rounds = 0;
                if let LeaderResolution::Remote { address, .. } =
                    store.resolve_leader().unwrap_or(LeaderResolution::Unknown)
                {
                    report_cursor_to_candidates(store, std::slice::from_ref(&address), auth_token)
                        .await;
                }
            }
            if ticks_since_report >= REPORT_FALLBACK_TICKS {
                // The catalog's leader may have rotated without this
                // catalog noticing yet: re-report to every registered
                // member so the new leader's sender learns the cursor. A
                // member that rejected the cursor with MISSED_DATA has
                // compacted past it — re-seed from that member, exactly as
                // the pull path does.
                ticks_since_report = 0;
                let mut fallback = candidates.clone();
                if let Ok(snapshot) = store.catalog_snapshot() {
                    let local = store.local_backend_id().get();
                    for descriptor in snapshot.backends.values() {
                        let address = descriptor.address();
                        if descriptor.backend_id().get() != local
                            && !address.is_empty()
                            && !fallback.contains(&address.to_owned())
                        {
                            fallback.push(address.to_owned());
                        }
                    }
                }
                if let Some(source) =
                    report_cursor_to_candidates(store, &fallback, auth_token).await
                {
                    let mut config = recolith_client::ClientConfig::new(source.clone());
                    config.auth_token = auth_token.clone();
                    if let Ok(mut client) = recolith_client::Client::connect(config).await {
                        if seed_from_source(store, &mut client, &metrics).await {
                            persisted_source = store.backend_id_for_address(&source).ok().flatten();
                            failures = 0;
                            reported_generation = store.catalog_generation().get();
                            if let Ok((commit_ts, sequence)) = store.replication_cursor() {
                                let report =
                                    recolith_protocol::messages::ReplicationReportRequest {
                                        meta: None,
                                        follower_backend_id: store.local_backend_id().get(),
                                        commit_ts,
                                        sequence: u32::from(sequence),
                                    };
                                let _ = client.replication_report(&report).await;
                            }
                        }
                        let _ = client.close().await;
                    }
                }
            }
            // Total stagnation — no generation and no cursor movement
            // across several fallback cycles — means neither the pushes
            // nor the reports are making progress (for example a
            // partitioned stale leader whose pushes race the promoted
            // leader's delivery). Re-seed from the first reachable
            // candidate: the seed adopts that candidate's catalog and full
            // data, so a follower stuck on a stale catalog converges
            // regardless of the cause.
            let cursor_now = store.replication_cursor().unwrap_or((0, 0));
            if (generation, cursor_now.0, cursor_now.1) == last_seen {
                stall_rounds = stall_rounds.saturating_add(1);
            } else {
                stall_rounds = 0;
                last_seen = (generation, cursor_now.0, cursor_now.1);
            }
            if stall_rounds >= STALL_RESEED_ROUNDS {
                stall_rounds = 0;
                if let Some((mut client, source)) = connect_first(&candidates, auth_token).await {
                    if seed_from_source(store, &mut client, &metrics).await {
                        persisted_source = store.backend_id_for_address(&source).ok().flatten();
                        reported_generation = store.catalog_generation().get();
                        if let Ok((commit_ts, sequence)) = store.replication_cursor() {
                            let report = recolith_protocol::messages::ReplicationReportRequest {
                                meta: None,
                                follower_backend_id: store.local_backend_id().get(),
                                commit_ts,
                                sequence: u32::from(sequence),
                            };
                            let _ = client.replication_report(&report).await;
                        }
                    }
                    let _ = client.close().await;
                }
            }
            if matches!(store.resolve_leader(), Ok(LeaderResolution::Local)) {
                break;
            }
        }
    }
}

/// Connects to the first reachable candidate.
async fn connect_first(
    candidates: &[String],
    auth_token: &Option<Vec<u8>>,
) -> Option<(recolith_client::Client, String)> {
    for candidate in candidates {
        let mut config = recolith_client::ClientConfig::new(candidate.clone());
        config.auth_token = auth_token.clone();
        if let Ok(client) = recolith_client::Client::connect(config).await {
            return Some((client, candidate.clone()));
        }
    }

    None
}

/// Applies the source's catalog snapshot and full data as replication
/// entries.
///
/// Returns `true` when the seed completed; only then is the cursor set to
/// the seed start head so entries written during the seed are re-applied
/// incrementally. A failed seed leaves the cursor untouched and the caller
/// retries from scratch — seed applies are idempotent.
async fn seed_from_source<B: StorageBackend>(
    store: &DocumentStore<B>,
    client: &mut recolith_client::Client,
    metrics: &ServerMetrics,
) -> bool {
    let mut seed_after = Vec::new();
    let mut seed_start_head: Option<u64> = None;
    loop {
        let seed_request = ReplicationFetchRequest {
            meta: None,
            since_commit_ts: 0,
            since_sequence: 0,
            limit: REPLICATION_BATCH_LIMIT,
            seed: true,
            seed_after: seed_after.clone(),
        };
        match client.replication_fetch(&seed_request).await {
            Ok(response) => {
                metrics.replication_leader_position(response.latest_commit_ts);
                if seed_start_head.is_none() {
                    seed_start_head = Some(response.latest_commit_ts);
                }
                if response.entries.is_empty() && response.seed_complete {
                    break;
                }
                if response.entries.is_empty() {
                    // A page without entries and without completion would
                    // repeat forever; treat it as source misbehavior.
                    metrics.replication_error();
                    tracing::warn!("seed source returned an empty incomplete page");
                    return false;
                }
                match store.replicate_apply(&response.entries) {
                    Ok(stats) => {
                        metrics.replication_applied(stats.puts + stats.deletes);
                    }
                    Err(apply_error) => {
                        metrics.replication_error();
                        tracing::warn!(%apply_error, "seed apply failed");
                        return false;
                    }
                }
                // Catalog and lease entries carry no record key, so only a
                // data entry may advance the seed pagination.
                if let Some(last) = response.entries.last()
                    && !last.catalog
                    && !last.lease
                {
                    seed_after = recolith_storage::encode_record_key(
                        recolith_common::BucketId::new(last.bucket_id),
                        recolith_common::PartitionId::new(last.partition),
                        &last.document_key,
                        recolith_common::FragmentId::new(last.fragment_id),
                        &last.subkey,
                    );
                }
                if response.seed_complete {
                    break;
                }
            }
            Err(fetch_error) => {
                metrics.replication_error();
                tracing::warn!(%fetch_error, "seed fetch failed");
                return false;
            }
        }
    }
    let Some(head) = seed_start_head else {
        return false;
    };
    if let Err(error) = store.set_replication_cursor(head, 0) {
        metrics.replication_error();
        tracing::warn!(%error, "seed cursor persist failed");
        return false;
    }
    tracing::info!("seed complete; resuming incremental replication");
    true
}
