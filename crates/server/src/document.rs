//! In-process document operations over catalog metadata and a backend.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prost::Message as _;
use recolith_backend::{
    BackendError, KeyRange, ScanOptions, Snapshot, StorageBackend, Transaction, TxnOptions,
};
use recolith_catalog::{
    Catalog, CatalogAlter, CatalogChanges, CatalogDrop, CatalogError, CatalogSnapshot,
    CatalogWrite, save_catalog,
};
use recolith_common::{
    BackendId, BucketId, CatalogGeneration, CollectionId, CommitTs, FieldId, FragmentId, IndexId,
    PartitionId, SchemaId, SchemaVersion,
};
use recolith_model::{
    Bucket, BucketPolicy, Fragment, FragmentCardinality, IndexDefinition, IndexKind,
};
use recolith_protocol::messages::{CatalogSnapshotData, ReplicationEntry};
use recolith_query::{DocumentReadRequest, QueryEngine, QueryError};
use recolith_schema::{Compatibility, Field, RecordSchema, check_compatibility};
use recolith_storage::{
    DocumentFragments, MAX_DOCUMENT_KEY_LEN, RecordData, RecordHeader, StorageError, Value,
    decode_fields, decode_record, decode_record_key, decode_ttl_index_key, decode_ttl_value,
    delete_index_entry, encode_bucket_prefix, encode_document_prefix, encode_fields,
    encode_index_prefix, encode_index_value, encode_partition_prefix, encode_record,
    encode_record_key, encode_ttl_index_key, encode_ttl_key, encode_ttl_value, put_index_entry,
    put_unique_index_entry, ttl_index_prefix,
};
use recolith_transaction::{
    BatchedCommitClock, FragmentWrite, IndexUpdate, LocalWritePath, TransactionError,
};

use crate::backup::{self, BackupError, BackupStats};
use crate::migration::{MigrationError, SchemaMigration, migrate_record};

/// The leader's view of one follower's applied cursor
/// `(backend_id, commit_ts, sequence)`.
pub type FollowerCursorView = Vec<(u64, u64, u16)>;

const REPLICATION_LOG_PREFIX: &[u8] = b"\0recolith/repllog/";
const REPLICATION_CURSOR_KEY: &[u8] = b"\0recolith/replcursor";
const REPLICATION_FOLLOWER_PREFIX: &[u8] = b"\0recolith/replfollow/";
const REPLICATION_COMPACTED_KEY: &[u8] = b"\0recolith/replcompacted";
const REPLICATION_SOURCE_KEY: &[u8] = b"\0recolith/replsource";
const LEASE_PREFIX: &[u8] = b"\0recolith/repllease/";
const LEASE_VIEW_PREFIX: &[u8] = b"\0recolith/replview/";
/// Minimum spacing between leader-side cursor persistence and log
/// compaction passes triggered by follower reports.
const REPORT_GATE_MS: u64 = 1_000;

/// Builds the backend key holding one bucket's leader lease record.
pub(crate) fn lease_record_key(bucket_id: BucketId) -> Vec<u8> {
    let mut key = Vec::with_capacity(LEASE_PREFIX.len() + 8);
    key.extend_from_slice(LEASE_PREFIX);
    key.extend_from_slice(&bucket_id.get().to_be_bytes());
    key
}

/// Builds the backend key holding one bucket's leader-side view of follower
/// cursors. Lease entries carry the view so a promoting candidate can
/// enforce leader completeness.
fn lease_view_key(bucket_id: BucketId) -> Vec<u8> {
    let mut key = Vec::with_capacity(LEASE_VIEW_PREFIX.len() + 8);
    key.extend_from_slice(LEASE_VIEW_PREFIX);
    key.extend_from_slice(&bucket_id.get().to_be_bytes());
    key
}

/// Why one replication entry could not be applied.
enum ApplySkip {
    /// A backend or transaction failure; the batch retries later.
    Transient(DocumentError),
    /// A permanent local mismatch; the entry is skipped for good.
    Skip(String),
}

/// Outcome of one [`DocumentStore::replicate_apply`] batch.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReplicationApplyStats {
    /// Entries applied as puts.
    pub puts: u64,
    /// Entries applied as deletes.
    pub deletes: u64,
    /// Entries skipped permanently (unknown bucket or schema locally).
    pub skips: u64,
    /// Backend failures encountered before the batch aborted.
    pub errors: u64,
    /// Catalog snapshots installed.
    pub catalogs: u64,
    /// Lease heartbeats installed.
    pub leases: u64,
}

fn replication_log_key(commit_ts: u64, sequence: u16) -> Vec<u8> {
    let mut key = Vec::with_capacity(REPLICATION_LOG_PREFIX.len() + 10);
    key.extend_from_slice(REPLICATION_LOG_PREFIX);
    key.extend_from_slice(&commit_ts.to_be_bytes());
    key.extend_from_slice(&sequence.to_be_bytes());
    key
}

/// One fragment record to write as part of a document.
#[derive(Clone, Debug)]
pub struct FragmentWriteRequest {
    fragment: FragmentId,
    subkey: Vec<u8>,
    data: RecordData,
    if_match: Option<CommitTs>,
}

impl FragmentWriteRequest {
    /// Creates a fragment write. `subkey` must be empty for `one` fragments and
    /// non-empty for `many` fragments.
    #[must_use]
    pub fn new(fragment: FragmentId, subkey: impl Into<Vec<u8>>, data: RecordData) -> Self {
        Self {
            fragment,
            subkey: subkey.into(),
            data,
            if_match: None,
        }
    }

    /// Adds a per-record optimistic version check.
    #[must_use]
    pub fn with_if_match(mut self, expected: CommitTs) -> Self {
        self.if_match = Some(expected);
        self
    }

    /// Returns the fragment identifier.
    #[must_use]
    pub fn fragment(&self) -> FragmentId {
        self.fragment
    }

    /// Returns the fragment subkey.
    #[must_use]
    pub fn subkey(&self) -> &[u8] {
        &self.subkey
    }

    /// Returns the record data.
    #[must_use]
    pub fn data(&self) -> &RecordData {
        &self.data
    }

    /// Returns the optimistic version check.
    #[must_use]
    pub fn if_match(&self) -> Option<CommitTs> {
        self.if_match
    }
}

/// Idempotency record written in the same transaction as a document write.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Idempotency {
    key: Vec<u8>,
    request_hash: [u8; 32],
}

impl Idempotency {
    /// Creates an idempotency record keyed by a caller-provided system key.
    #[must_use]
    pub fn new(key: impl Into<Vec<u8>>, request_hash: [u8; 32]) -> Self {
        Self {
            key: key.into(),
            request_hash,
        }
    }

    /// Returns the system key.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Returns the canonical request hash.
    #[must_use]
    pub const fn request_hash(&self) -> [u8; 32] {
        self.request_hash
    }
}

/// Atomic multi-fragment document write.
#[derive(Clone, Debug)]
pub struct DocumentWrite {
    collection: CollectionId,
    document_key: Vec<u8>,
    partition: PartitionId,
    fragments: Vec<FragmentWriteRequest>,
    idempotency: Option<Idempotency>,
    ttl_seconds: Option<u64>,
}

impl DocumentWrite {
    /// Creates a document write.
    #[must_use]
    pub fn new(
        collection: CollectionId,
        document_key: impl Into<Vec<u8>>,
        partition: PartitionId,
    ) -> Self {
        Self {
            collection,
            document_key: document_key.into(),
            partition,
            fragments: Vec::new(),
            idempotency: None,
            ttl_seconds: None,
        }
    }

    /// Adds one fragment write.
    #[must_use]
    pub fn with_fragment(mut self, fragment: FragmentWriteRequest) -> Self {
        self.fragments.push(fragment);
        self
    }

    /// Returns the collection identifier.
    #[must_use]
    pub fn collection_id(&self) -> CollectionId {
        self.collection
    }

    /// Returns the canonical document key.
    #[must_use]
    pub fn document_key(&self) -> &[u8] {
        &self.document_key
    }

    /// Returns the partition index.
    #[must_use]
    pub fn partition(&self) -> PartitionId {
        self.partition
    }

    /// Returns the fragment writes.
    #[must_use]
    pub fn fragments(&self) -> &[FragmentWriteRequest] {
        &self.fragments
    }

    /// Adds an idempotency record written with the same transaction.
    #[must_use]
    pub fn with_idempotency(mut self, idempotency: Idempotency) -> Self {
        self.idempotency = Some(idempotency);
        self
    }

    /// Returns the idempotency record, if any.
    #[must_use]
    pub fn idempotency(&self) -> Option<&Idempotency> {
        self.idempotency.as_ref()
    }

    /// Sets the document TTL in seconds.
    ///
    /// `None` preserves an existing expiry, `Some(0)` clears it, and positive
    /// values replace it.
    #[must_use]
    pub fn with_ttl_seconds(mut self, ttl_seconds: Option<u64>) -> Self {
        self.ttl_seconds = ttl_seconds;
        self
    }

    /// Returns the requested TTL update.
    #[must_use]
    pub const fn ttl_seconds(&self) -> Option<u64> {
        self.ttl_seconds
    }
}

/// Result of one counter increment.
#[derive(Clone, Debug)]
pub struct CounterChange {
    /// Value before the increment.
    pub before: Value,
    /// Value after the increment.
    pub after: Value,
    /// Whether a retry returned the recorded result instead of applying again.
    pub deduplicated: bool,
}

/// Document operation error.
#[derive(Debug)]
pub enum DocumentError {
    /// Catalog access or validation failed.
    Catalog(CatalogError),
    /// Query binding or execution failed.
    Query(QueryError),
    /// Transaction commit failed.
    Transaction(TransactionError),
    /// The collection does not exist.
    UnknownCollection(CollectionId),
    /// The fragment does not belong to the collection.
    UnknownFragment(FragmentId),
    /// Catalog metadata is missing a bucket or schema.
    MissingMetadata(&'static str),
    /// Index value encoding failed.
    Storage(StorageError),
    /// The write request is inconsistent.
    InvalidRequest(String),
    /// The same idempotency key was reused with a different request.
    IdempotencyConflict,
    /// The stored idempotency record is malformed.
    InvalidIdempotencyRecord,
    /// A drop target still contains data and purge was not requested.
    TargetNotEmpty(String),
    /// An index backfill exceeds the configured entry or byte limit.
    BackfillTooLarge {
        /// Records examined.
        entries: usize,
        /// Record bytes examined.
        bytes: usize,
    },
    /// The expected catalog generation no longer matches.
    StaleCatalog,
    /// A schema change requires an explicit migration.
    MigrationRequired,
    /// Record migration failed.
    Migration(MigrationError),
    /// A unique field changed without a committed or pending reservation.
    UniqueReservationRequired {
        /// Qualified field name for diagnostics.
        field: String,
    },
    /// The write targets a bucket placed on a different backend.
    PlacementRejected {
        /// Placed bucket.
        bucket: BucketId,
        /// Backend the bucket is placed on.
        backend: BackendId,
        /// Backend the store writes locally.
        local: BackendId,
    },
    /// A replication follower's cursor is below the compaction point.
    ReplicationMissedData {
        /// The follower's cursor position.
        cursor_commit_ts: u64,
        /// Follower cursor sequence.
        cursor_sequence: u16,
        /// The compaction point (entries below are gone).
        compacted_commit_ts: u64,
        /// Compaction point sequence.
        compacted_sequence: u16,
    },
    /// A replica leader lost the lease quorum required for writes.
    LeaseQuorumLost {
        /// Bucket whose lease lost quorum.
        bucket: BucketId,
        /// Members that must acknowledge the leader's lease.
        quorum: usize,
        /// Members that acknowledged the latest lease entry.
        acked: usize,
    },
    /// A follower's data is older than the configured staleness bound.
    ReadStale {
        /// Milliseconds since the follower last confirmed it matched the
        /// source head; zero means it never confirmed.
        staleness_ms: u64,
        /// The configured maximum.
        bound_ms: u64,
    },
    /// A write timed out waiting for the replica-set majority.
    WriteQuorumTimeout {
        /// Bucket whose majority did not acknowledge.
        bucket: BucketId,
        /// Members that acknowledged before the deadline.
        acked: usize,
        /// Members required.
        quorum: usize,
    },
}

impl fmt::Display for DocumentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Catalog(error) => write!(formatter, "catalog error: {error}"),
            Self::Query(error) => write!(formatter, "query error: {error}"),
            Self::Transaction(error) => write!(formatter, "transaction error: {error}"),
            Self::UnknownCollection(id) => write!(formatter, "unknown collection: {id}"),
            Self::UnknownFragment(id) => write!(formatter, "unknown fragment: {id}"),
            Self::MissingMetadata(kind) => write!(formatter, "catalog is missing {kind}"),
            Self::Storage(error) => write!(formatter, "storage error: {error}"),
            Self::IdempotencyConflict => {
                formatter.write_str("idempotency key was reused with a different request")
            }
            Self::InvalidIdempotencyRecord => {
                formatter.write_str("stored idempotency record is malformed")
            }
            Self::TargetNotEmpty(object) => {
                write!(formatter, "{object} contains data; pass purge to delete it")
            }
            Self::BackfillTooLarge { entries, bytes } => write!(
                formatter,
                "index backfill exceeds limits: {entries} entries, {bytes} bytes"
            ),
            Self::StaleCatalog => formatter.write_str("catalog generation is stale"),
            Self::MigrationRequired => {
                formatter.write_str("schema change requires an explicit migration")
            }
            Self::Migration(error) => write!(formatter, "migration error: {error}"),
            Self::InvalidRequest(message) => {
                write!(formatter, "invalid document request: {message}")
            }
            Self::UniqueReservationRequired { field } => write!(
                formatter,
                "field {field} requires a global unique reservation"
            ),
            Self::PlacementRejected {
                bucket,
                backend,
                local,
            } => write!(
                formatter,
                "bucket {bucket} is placed on backend {backend}; local backend is {local}"
            ),
            Self::ReplicationMissedData {
                cursor_commit_ts,
                cursor_sequence,
                compacted_commit_ts,
                compacted_sequence,
            } => write!(
                formatter,
                "follower cursor ({cursor_commit_ts},{cursor_sequence}) is below the \
                 compaction point ({compacted_commit_ts},{compacted_sequence}); \
                 re-seed this follower from a backup"
            ),
            Self::LeaseQuorumLost {
                bucket,
                quorum,
                acked,
            } => write!(
                formatter,
                "bucket {bucket} lease quorum lost: {acked}/{quorum} members \
                 acknowledged the latest lease"
            ),
            Self::ReadStale {
                staleness_ms,
                bound_ms,
            } => write!(
                formatter,
                "follower read staleness {staleness_ms} ms exceeds the \
                 configured bound {bound_ms} ms"
            ),
            Self::WriteQuorumTimeout {
                bucket,
                acked,
                quorum,
            } => write!(
                formatter,
                "write quorum timeout on bucket {bucket}: {acked}/{quorum} \
                 acknowledged in time"
            ),
        }
    }
}

impl std::error::Error for DocumentError {}

/// Outcome of resolving the replica leader from the local catalog.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LeaderResolution {
    /// This backend is the unique replica leader in the catalog.
    Local,
    /// A unique leader exists with a non-empty advertised address.
    Remote {
        /// Leader backend identifier.
        backend: BackendId,
        /// Advertised `host:port` address of the leader.
        address: String,
    },
    /// No catalog guidance: no replica sets, split leaders, or a missing
    /// descriptor address. Callers fall back to configured endpoints.
    Unknown,
}

impl From<CatalogError> for DocumentError {
    fn from(error: CatalogError) -> Self {
        Self::Catalog(error)
    }
}

impl From<QueryError> for DocumentError {
    fn from(error: QueryError) -> Self {
        Self::Query(error)
    }
}

impl From<TransactionError> for DocumentError {
    fn from(error: TransactionError) -> Self {
        Self::Transaction(error)
    }
}

impl From<StorageError> for DocumentError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<BackendError> for DocumentError {
    fn from(error: BackendError) -> Self {
        Self::Catalog(CatalogError::Backend(error))
    }
}

impl From<MigrationError> for DocumentError {
    fn from(error: MigrationError) -> Self {
        Self::Migration(error)
    }
}

/// One TTL reaper pass.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TtlSweep {
    /// Expired index entries examined.
    pub scanned: u64,
    /// Documents deleted.
    pub deleted: u64,
}

/// Document service bound to a local catalog and backend.
pub struct DocumentStore<B: StorageBackend> {
    catalog: RwLock<Arc<Catalog>>,
    backend: Arc<B>,
    clock: BatchedCommitClock,
    data_gate: RwLock<()>,
    ddl_lock: Mutex<()>,
    backup_directory: Option<PathBuf>,
    backup_lock: Mutex<()>,
    workflow_step_timeout: Option<Duration>,
    workflow_default_async: bool,
    local_backend_id: BackendId,
    replication_cursors: Mutex<BTreeMap<u64, (u64, u16)>>,
    quorum_signal: Condvar,
    compacted_through: Mutex<Option<(u64, u16)>>,
    log_count: AtomicU64,
    max_log_entries: u64,
    report_persist_at_ms: AtomicU64,
    report_compact_at_ms: AtomicU64,
    lease_quorum: bool,
    lease_positions: Mutex<HashMap<BucketId, VecDeque<u64>>>,
    read_staleness: Duration,
    follower_active: AtomicBool,
    read_fresh_at_millis: AtomicU64,
    write_quorum: bool,
    write_quorum_timeout: Duration,
    push_notify: Arc<tokio::sync::Notify>,
}

impl<B: StorageBackend> DocumentStore<B> {
    /// Creates a document store.
    ///
    /// Previously reported follower cursors and the compaction point are
    /// loaded from the backend so compaction resumes without waiting for
    /// followers to re-report.
    #[must_use]
    pub fn new(catalog: Arc<Catalog>, backend: Arc<B>) -> Self {
        let loaded_cursors = load_replication_cursors(backend.as_ref()).unwrap_or_default();
        let compacted_through = load_compaction_point(backend.as_ref())
            .unwrap_or_else(|_| min_replication_cursor(&loaded_cursors));
        Self {
            catalog: RwLock::new(catalog),
            backend,
            clock: BatchedCommitClock::with_default_key(),
            data_gate: RwLock::new(()),
            ddl_lock: Mutex::new(()),
            backup_directory: None,
            backup_lock: Mutex::new(()),
            workflow_step_timeout: None,
            workflow_default_async: false,
            local_backend_id: BackendId::new(0),
            replication_cursors: Mutex::new(loaded_cursors.clone()),
            quorum_signal: Condvar::new(),
            compacted_through: Mutex::new(compacted_through),
            log_count: AtomicU64::new(0),
            max_log_entries: 0,
            report_persist_at_ms: AtomicU64::new(0),
            report_compact_at_ms: AtomicU64::new(0),
            lease_quorum: false,
            lease_positions: Mutex::new(HashMap::new()),
            read_staleness: Duration::ZERO,
            follower_active: AtomicBool::new(false),
            read_fresh_at_millis: AtomicU64::new(0),
            write_quorum: false,
            write_quorum_timeout: Duration::from_millis(2_000),
            push_notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Wakes one waiter waiting for newly captured replication entries.
    ///
    /// The push sender calls `notified()` between batches; every capture
    /// fires this so a committed write reaches push followers within one
    /// round trip instead of one poll interval.
    pub(crate) fn notify_push_waiters(&self) {
        self.push_notify.notify_one();
    }

    /// Waits for newly captured replication entries or the keepalive
    /// interval, whichever comes first.
    pub(crate) async fn wait_for_push(&self, keepalive: Duration) {
        let notify = Arc::clone(&self.push_notify);
        tokio::select! {
            () = notify.notified() => {}
            () = tokio::time::sleep(keepalive) => {}
        }
    }

    /// Sets the maximum replication log entries before a warning.
    #[must_use]
    pub const fn with_max_log_entries(mut self, max: u64) -> Self {
        self.max_log_entries = max;
        self
    }

    /// Sets the backend identifier this store writes locally.
    #[must_use]
    pub const fn with_local_backend_id(mut self, backend_id: BackendId) -> Self {
        self.local_backend_id = backend_id;
        self
    }

    /// Requires a majority of the replica set to have applied the leader's
    /// latest lease entry before user-facing writes are accepted.
    ///
    /// Off by default: a leader stays writable while isolated. Enabled, a
    /// partitioned leader is fenced as soon as its followers stop applying
    /// its lease heartbeats, which shrinks the split-brain window to the
    /// majority-failure case.
    #[must_use]
    pub const fn with_lease_quorum(mut self, required: bool) -> Self {
        self.lease_quorum = required;
        self
    }

    /// Bounds how old a follower's data may be for reads to succeed.
    ///
    /// The follower worker confirms freshness on every fetch that reaches
    /// the source head; once the last confirmation falls behind this bound,
    /// read operations fail with [`DocumentError::ReadStale`]. Zero disables
    /// the bound. The check only fires while this store acts as a follower,
    /// so leaders and standalone nodes are never blocked.
    #[must_use]
    pub const fn with_read_staleness(mut self, bound: Duration) -> Self {
        self.read_staleness = bound;
        self
    }

    /// Waits for a majority of the replica set to apply user writes before
    /// acknowledging them. See [`DocumentStore::await_write_quorum`].
    #[must_use]
    pub const fn with_write_quorum(mut self, required: bool) -> Self {
        self.write_quorum = required;
        self
    }

    /// Bounds how long the write quorum wait may take before the write
    /// fails with [`DocumentError::WriteQuorumTimeout`].
    #[must_use]
    pub const fn with_write_quorum_timeout(mut self, timeout: Duration) -> Self {
        self.write_quorum_timeout = timeout;
        self
    }

    /// Marks whether this store currently polls a replication source.
    pub fn mark_replication_follower(&self, active: bool) {
        self.follower_active.store(active, Ordering::Relaxed);
    }

    /// Records that the local data matched the source head just now.
    pub fn mark_read_fresh(&self) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(u64::MAX);
        self.read_fresh_at_millis.store(now, Ordering::Relaxed);
    }

    /// Records that the local data no longer matches the source head.
    pub fn mark_read_stale(&self) {
        self.read_fresh_at_millis.store(0, Ordering::Relaxed);
    }

    /// Rejects reads whose staleness exceeds the configured bound.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError::ReadStale`] when a bounded follower has not
    /// confirmed freshness within the bound.
    pub fn check_read_freshness(&self) -> Result<(), DocumentError> {
        if self.read_staleness.is_zero() || !self.follower_active.load(Ordering::Relaxed) {
            return Ok(());
        }
        let fresh_at = self.read_fresh_at_millis.load(Ordering::Relaxed);
        let age = if fresh_at == 0 {
            // The worker has never confirmed a catch-up.
            0
        } else {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
                .unwrap_or(u64::MAX);
            now.saturating_sub(fresh_at)
        };
        if fresh_at > 0 && age <= self.read_staleness.as_millis() as u64 {
            return Ok(());
        }

        Err(DocumentError::ReadStale {
            staleness_ms: age,
            bound_ms: self.read_staleness.as_millis() as u64,
        })
    }

    /// Returns the backend identifier this store writes locally.
    #[must_use]
    pub const fn local_backend_id(&self) -> BackendId {
        self.local_backend_id
    }

    /// Sets the directory used by online logical backups.
    #[must_use]
    pub fn with_backup_directory(mut self, directory: impl Into<PathBuf>) -> Self {
        self.backup_directory = Some(directory.into());
        self
    }

    /// Sets the per-step timeout enforced at step boundaries.
    #[must_use]
    pub fn with_workflow_step_timeout(mut self, timeout: Duration) -> Self {
        self.workflow_step_timeout = Some(timeout);
        self
    }

    /// Makes asynchronous execution the default for `WF_START`.
    #[must_use]
    pub fn with_workflow_default_async(mut self, default_async: bool) -> Self {
        self.workflow_default_async = default_async;
        self
    }

    /// Returns the configured per-step timeout, if any.
    #[must_use]
    pub const fn workflow_step_timeout(&self) -> Option<Duration> {
        self.workflow_step_timeout
    }

    /// Returns whether `WF_START` runs asynchronously by default.
    #[must_use]
    pub const fn workflow_default_async(&self) -> bool {
        self.workflow_default_async
    }

    /// Returns the backing backend for internal subsystems.
    #[must_use]
    pub(crate) fn backend(&self) -> &B {
        &self.backend
    }

    /// Returns the current catalog generation.
    #[must_use]
    pub fn catalog_generation(&self) -> CatalogGeneration {
        self.catalog().generation()
    }

    /// Returns an immutable catalog snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] if an internal catalog lock is poisoned.
    pub fn catalog_snapshot(&self) -> Result<CatalogSnapshot, DocumentError> {
        Ok(self.catalog().snapshot()?)
    }

    /// Resolves the replica leader from the local catalog.
    ///
    /// Returns [`LeaderResolution::Remote`] only when every replica set
    /// agrees on one leader with a non-empty advertised address; otherwise
    /// the catalog gives no guidance and callers fall back to configured
    /// endpoints.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] if the catalog lock is poisoned.
    pub fn resolve_leader(&self) -> Result<LeaderResolution, DocumentError> {
        let snapshot = self.catalog_snapshot()?;
        let mut leaders = snapshot.replica_sets.values().map(|set| set.leader().get());
        let Some(leader) = leaders.next() else {
            return Ok(LeaderResolution::Unknown);
        };
        if leaders.any(|other| other != leader) {
            return Ok(LeaderResolution::Unknown);
        }
        if leader == self.local_backend_id().get() {
            return Ok(LeaderResolution::Local);
        }
        let address = snapshot
            .backends
            .get(&BackendId::new(leader))
            .map(|descriptor| descriptor.address().to_owned())
            .unwrap_or_default();
        if address.is_empty() {
            return Ok(LeaderResolution::Unknown);
        }
        Ok(LeaderResolution::Remote {
            backend: BackendId::new(leader),
            address,
        })
    }

    /// Validates that a user-facing write may land on this backend.
    ///
    /// Placement first: a replica-led bucket accepts writes only on its
    /// leader, a placed bucket only on its placed backend. With lease
    /// quorum enforcement enabled, the replica leader additionally
    /// requires a majority of the replica set to have applied its latest
    /// lease entry, which fences a partitioned leader.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError::PlacementRejected`] on a foreign placement
    /// and [`DocumentError::LeaseQuorumLost`] when quorum enforcement is on
    /// and the majority has not acknowledged the lease.
    fn check_write_placement(
        &self,
        snapshot: &CatalogSnapshot,
        bucket_id: BucketId,
    ) -> Result<(), DocumentError> {
        check_bucket_placement(snapshot, bucket_id, self.local_backend_id)?;
        if self.lease_quorum
            && let Some(replica_set) = snapshot.replica_sets.get(&bucket_id)
            && replica_set.leader() == self.local_backend_id
        {
            self.check_lease_quorum(bucket_id, replica_set)?;
        }

        Ok(())
    }

    fn check_lease_quorum(
        &self,
        bucket_id: BucketId,
        replica_set: &recolith_catalog::ReplicaSet,
    ) -> Result<(), DocumentError> {
        let quorum = replica_set.members().len() / 2 + 1;
        // The oldest of the last two lease positions: followers get a full
        // heartbeat interval to acknowledge the newest one, so a write never
        // fails transiently while the follower fleet keeps up.
        let lease_ts = {
            let positions = self.lease_positions.lock().map_err(|_| lock_error())?;
            positions
                .get(&bucket_id)
                .and_then(|history| history.front().copied())
        };
        let Some(lease_ts) = lease_ts else {
            return Err(DocumentError::LeaseQuorumLost {
                bucket: bucket_id,
                quorum,
                acked: 0,
            });
        };
        // A follower acknowledges the lease once its reported cursor covers
        // the lease entry's log position.
        let cursors = self.replication_follower_cursors();
        let acked = 1_usize
            + replica_set
                .members()
                .iter()
                .filter(|member| {
                    let member_id = member.backend_id().get();
                    member_id != self.local_backend_id.get()
                        && cursors.iter().any(|(backend, cursor_ts, _)| {
                            backend == &member_id && cursor_ts >= &lease_ts
                        })
                })
                .count();
        if acked < quorum {
            return Err(DocumentError::LeaseQuorumLost {
                bucket: bucket_id,
                quorum,
                acked,
            });
        }

        Ok(())
    }

    /// Waits until a majority of `bucket_id`'s replica set has applied
    /// `commit_ts`.
    ///
    /// Followers acknowledge through their reported cursors, so the wait
    /// resolves the moment a cursor report covers the write — the cursor
    /// map's condition variable wakes the waiter instead of a polling
    /// interval. Times out with [`DocumentError::WriteQuorumTimeout`] when
    /// the majority does not acknowledge in the configured window; the
    /// local write already committed, so the client can retry with the
    /// same idempotency key. No-op when write quorum is disabled, the
    /// bucket is not replica-led, or this backend is not the leader.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for catalog, lock, or timeout failures.
    fn await_write_quorum(&self, bucket_id: BucketId, commit_ts: u64) -> Result<(), DocumentError> {
        if !self.write_quorum {
            return Ok(());
        }
        let snapshot = self.catalog_snapshot()?;
        let Some(replica_set) = snapshot.replica_sets.get(&bucket_id) else {
            return Ok(());
        };
        if replica_set.leader() != self.local_backend_id {
            return Ok(());
        }
        let quorum = replica_set.members().len() / 2 + 1;
        let deadline = std::time::Instant::now() + self.write_quorum_timeout;
        let mut cursors = self.replication_cursors.lock().map_err(|_| lock_error())?;
        loop {
            let acked = 1_usize
                + replica_set
                    .members()
                    .iter()
                    .filter(|member| {
                        let id = member.backend_id().get();
                        id != self.local_backend_id.get()
                            && cursors
                                .get(&id)
                                .is_some_and(|(cursor_ts, _)| *cursor_ts >= commit_ts)
                    })
                    .count();
            if acked >= quorum {
                return Ok(());
            }
            if std::time::Instant::now() >= deadline {
                return Err(DocumentError::WriteQuorumTimeout {
                    bucket: bucket_id,
                    acked,
                    quorum,
                });
            }
            let (guard, timeout) = self
                .quorum_signal
                .wait_timeout(cursors, Duration::from_millis(2))
                .map_err(|_| lock_error())?;
            cursors = guard;
            let _ = timeout;
        }
    }

    /// Resolves the replica leader address for one bucket.
    ///
    /// Returns `None` when the bucket has no replica set, its leader has no
    /// advertised address, or the leader is this backend.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] if the catalog lock is poisoned.
    /// Returns the leader's view of every follower's applied cursor for one
    /// bucket, as carried by its latest lease entry.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures or a malformed view.
    pub fn replication_leader_view(
        &self,
        bucket_id: BucketId,
    ) -> Result<Option<FollowerCursorView>, DocumentError> {
        let storage = self.backend.snapshot()?;
        let Some(value) = storage.get(&lease_view_key(bucket_id))? else {
            return Ok(None);
        };
        let heartbeat = recolith_protocol::messages::LeaseHeartbeat::decode(value.as_slice())
            .map_err(|error| DocumentError::InvalidRequest(error.to_string()))?;
        let cursors = heartbeat
            .cursors
            .iter()
            .map(|cursor| {
                (
                    cursor.backend_id,
                    cursor.commit_ts,
                    u16::try_from(cursor.sequence).unwrap_or(u16::MAX),
                )
            })
            .collect();

        Ok(Some(cursors))
    }

    pub fn replica_leader_address(
        &self,
        bucket: BucketId,
    ) -> Result<Option<String>, DocumentError> {
        let snapshot = self.catalog_snapshot()?;
        let Some(set) = snapshot.replica_sets.get(&bucket) else {
            return Ok(None);
        };
        let leader = set.leader();
        if leader == self.local_backend_id() {
            return Ok(None);
        }
        let Some(descriptor) = snapshot.backends.get(&leader) else {
            return Ok(None);
        };
        let address = descriptor.address();
        Ok((!address.is_empty()).then(|| address.to_owned()))
    }

    /// Writes a consistent logical backup into the configured directory.
    ///
    /// The snapshot is captured under the read gate, then written without
    /// blocking reads or writes.
    ///
    /// # Errors
    ///
    /// Returns [`BackupError`] when backup is not configured, the name is
    /// invalid, the output exists, or the snapshot or file write fails.
    pub fn backup(&self, name: &str) -> Result<(BackupStats, CatalogGeneration), BackupError> {
        let directory = self
            .backup_directory
            .as_ref()
            .ok_or(BackupError::NotConfigured)?;
        backup::validate_name(name)?;
        let _backup = self
            .backup_lock
            .lock()
            .map_err(|_| BackupError::Unavailable)?;
        let (generation, snapshot) = {
            let _read = self.read_guard().map_err(|_| BackupError::Unavailable)?;
            (self.catalog_generation(), self.backend.snapshot()?)
        };
        let stats = backup::backup_snapshot(&snapshot, directory.join(name))?;

        Ok((stats, generation))
    }

    /// Creates a query engine sharing this store's catalog and backend.
    #[must_use]
    pub fn query_engine(&self) -> QueryEngine<B> {
        QueryEngine::new(self.catalog(), self.backend.clone())
    }

    /// Acquires a shared data gate for reads and query execution.
    ///
    /// Catalog changes hold the gate exclusively while purging data or
    /// backfilling indexes.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] if the gate lock is poisoned.
    pub fn read_guard(&self) -> Result<std::sync::RwLockReadGuard<'_, ()>, DocumentError> {
        self.data_gate.read().map_err(|_| lock_error())
    }

    /// Applies additive catalog definitions atomically.
    ///
    /// New indexes are backfilled from existing records in the same backend
    /// transaction that persists the catalog. Writes are excluded for the
    /// duration so the backfill cannot miss concurrent documents.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for conflicting definitions, missing
    /// references, invalid indexes, oversized backfills, or backend failures.
    pub fn apply_catalog(
        &self,
        changes: &CatalogChanges,
        expected: Option<CatalogGeneration>,
    ) -> Result<CatalogGeneration, DocumentError> {
        let _ddl = self.ddl_lock.lock().map_err(|_| lock_error())?;
        let _gate = self.data_gate.write().map_err(|_| lock_error())?;
        let current = self.catalog();
        let snapshot = current.snapshot()?;
        if expected.is_some_and(|generation| generation != snapshot.generation) {
            return Err(DocumentError::StaleCatalog);
        }

        let Some(candidate) = current.apply_changes(changes)? else {
            return Ok(snapshot.generation);
        };
        let pending = pending_indexes(&snapshot, changes);
        let candidate_snapshot = candidate.snapshot()?;
        let backfill = collect_backfill(self.backend.as_ref(), &candidate_snapshot, pending)?;
        let catalog_write = CatalogWrite::prepare(self.backend.as_ref(), &candidate)?;
        let mut transaction = self.backend.begin(TxnOptions::default())?;
        if let Err(error) = write_backfill(&mut transaction, &backfill) {
            transaction.rollback();
            return Err(error);
        }
        catalog_write.stage(&mut transaction);
        transaction.commit()?;

        let generation = candidate.generation();
        *self.catalog.write().map_err(|_| lock_error())? = Arc::new(candidate);
        capture_replication_catalog(self)?;

        Ok(generation)
    }

    /// Removes one catalog object and optionally purges its data.
    ///
    /// Data is deleted in bounded batches before the catalog snapshot is
    /// persisted. A crash during purge leaves the object visible, so the drop
    /// can be retried safely.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for missing or referenced objects, non-empty
    /// targets without `purge`, or backend failures.
    pub fn drop_catalog(
        &self,
        target: CatalogDrop,
        purge: bool,
        expected: Option<CatalogGeneration>,
    ) -> Result<CatalogGeneration, DocumentError> {
        let _ddl = self.ddl_lock.lock().map_err(|_| lock_error())?;
        let _gate = self.data_gate.write().map_err(|_| lock_error())?;
        let current = self.catalog();
        let snapshot = current.snapshot()?;
        if expected.is_some_and(|generation| generation != snapshot.generation) {
            return Err(DocumentError::StaleCatalog);
        }

        let candidate = current.drop_object(target)?;
        let scope = DropScope::resolve(&snapshot, target)?;
        if purge {
            scope.purge(self.backend.as_ref())?;
        } else {
            scope.ensure_empty(self.backend.as_ref())?;
        }
        save_catalog(self.backend.as_ref(), &candidate)?;

        let generation = candidate.generation();
        *self.catalog.write().map_err(|_| lock_error())? = Arc::new(candidate);
        capture_replication_catalog(self)?;

        Ok(generation)
    }

    /// Alters one catalog object and optionally migrates bucket records.
    ///
    /// Compatible schema changes can switch the bucket version without
    /// rewriting records. Incompatible changes require a declarative migration
    /// and rewrite all bucket records in the catalog transaction.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for missing objects, missing migrations,
    /// invalid mappings, oversized migrations, conflicts, or backend failures.
    pub fn alter_catalog(
        &self,
        alter: CatalogAlter,
        migration: Option<&SchemaMigration>,
        expected: Option<CatalogGeneration>,
    ) -> Result<CatalogGeneration, DocumentError> {
        let _ddl = self.ddl_lock.lock().map_err(|_| lock_error())?;
        let _gate = self.data_gate.write().map_err(|_| lock_error())?;
        let current = self.catalog();
        let snapshot = current.snapshot()?;
        if expected.is_some_and(|generation| generation != snapshot.generation) {
            return Err(DocumentError::StaleCatalog);
        }
        if let CatalogAlter::BucketSchema { bucket, version } = &alter {
            let current_bucket = snapshot
                .buckets
                .get(bucket)
                .ok_or(DocumentError::MissingMetadata("bucket"))?;
            if current_bucket.schema_version() == *version {
                return Ok(snapshot.generation);
            }
            if *version < current_bucket.schema_version() {
                return Err(DocumentError::InvalidRequest(
                    "schema version must increase".to_owned(),
                ));
            }
        }

        let candidate = current.alter_object(alter.clone())?;
        let catalog_write = CatalogWrite::prepare(self.backend.as_ref(), &candidate)?;
        let mut transaction = self.backend.begin(TxnOptions::default())?;
        let result = (|| -> Result<(), DocumentError> {
            match &alter {
                CatalogAlter::BucketSchema { bucket, version } => {
                    let bucket_meta = snapshot
                        .buckets
                        .get(bucket)
                        .ok_or(DocumentError::MissingMetadata("bucket"))?;
                    let old_schema = snapshot
                        .schemas
                        .schemas
                        .get(&(bucket_meta.schema_id(), bucket_meta.schema_version()))
                        .ok_or(DocumentError::MissingMetadata("schema"))?;
                    let new_schema = snapshot
                        .schemas
                        .schemas
                        .get(&(bucket_meta.schema_id(), *version))
                        .ok_or(DocumentError::MissingMetadata("schema"))?;
                    let compatibility =
                        check_compatibility(old_schema, new_schema).map_err(CatalogError::from)?;
                    if compatibility == Compatibility::RequiresMigration && migration.is_none() {
                        return Err(DocumentError::MigrationRequired);
                    }
                    if let Some(migration) = migration {
                        let records =
                            collect_bucket_records(self.backend.as_ref(), &snapshot, *bucket)?;
                        let indexes: Vec<IndexDefinition> = snapshot
                            .indexes
                            .get(bucket)
                            .map(|indexes| indexes.values().cloned().collect())
                            .unwrap_or_default();
                        rewrite_records(
                            &mut transaction,
                            *bucket,
                            &records,
                            new_schema,
                            migration,
                            &indexes,
                        )?;
                    }
                }
                CatalogAlter::Index {
                    bucket,
                    index,
                    definition,
                } => {
                    let old_index = snapshot
                        .indexes
                        .get(bucket)
                        .and_then(|indexes| indexes.get(index))
                        .cloned()
                        .ok_or(DocumentError::MissingMetadata("index"))?;
                    let bucket_meta = snapshot
                        .buckets
                        .get(bucket)
                        .ok_or(DocumentError::MissingMetadata("bucket"))?;
                    let records =
                        collect_bucket_records(self.backend.as_ref(), &snapshot, *bucket)?;
                    let old_keys = collect_index_keys(
                        self.backend.as_ref(),
                        *bucket,
                        old_index.id(),
                        bucket_meta.partition_count(),
                    )?;
                    for key in &old_keys {
                        transaction.delete(key);
                    }
                    write_index_entries(&mut transaction, *bucket, &records, definition)?;
                }
                CatalogAlter::ReplicaLeader { .. } => {
                    // Rotation only touches catalog metadata; the staged
                    // catalog write above carries the change.
                }
            }

            Ok(())
        })();
        if let Err(error) = result {
            transaction.rollback();
            return Err(error);
        }
        catalog_write.stage(&mut transaction);
        transaction.commit()?;

        let generation = candidate.generation();
        *self.catalog.write().map_err(|_| lock_error())? = Arc::new(candidate);
        capture_replication_catalog(self)?;

        Ok(generation)
    }

    fn catalog(&self) -> Arc<Catalog> {
        self.catalog
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Writes all requested fragments with one commit timestamp.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for unknown metadata, invalid fragment targets,
    /// optimistic conflicts, schema errors, or backend failures.
    pub fn write(&self, request: &DocumentWrite) -> Result<CommitTs, DocumentError> {
        let _gate = self.data_gate.read().map_err(|_| lock_error())?;
        let snapshot = self.catalog().snapshot()?;
        let collection = snapshot
            .collections
            .get(&request.collection)
            .ok_or(DocumentError::UnknownCollection(request.collection))?;
        if request.fragments.is_empty() {
            return Err(DocumentError::InvalidRequest(
                "write must include at least one fragment".to_owned(),
            ));
        }
        if request.document_key.is_empty() {
            return Err(DocumentError::InvalidRequest(
                "document key must not be empty".to_owned(),
            ));
        }
        if request.document_key.len() > MAX_DOCUMENT_KEY_LEN {
            return Err(DocumentError::InvalidRequest(format!(
                "document key is {} bytes, limit is {MAX_DOCUMENT_KEY_LEN}",
                request.document_key.len()
            )));
        }

        let mut seen_targets = BTreeSet::new();
        let mut targets = Vec::with_capacity(request.fragments.len());
        for fragment_request in &request.fragments {
            let fragment = collection
                .fragments()
                .iter()
                .find(|fragment| fragment.id() == fragment_request.fragment)
                .ok_or(DocumentError::UnknownFragment(fragment_request.fragment))?;
            let bucket = snapshot
                .buckets
                .get(&fragment.bucket_id())
                .ok_or(DocumentError::MissingMetadata("bucket"))?;
            if request.partition.get() >= bucket.partition_count() {
                return Err(DocumentError::InvalidRequest(format!(
                    "partition {} is outside bucket {} with {} partitions",
                    request.partition,
                    bucket.id(),
                    bucket.partition_count()
                )));
            }
            self.check_write_placement(&snapshot, bucket.id())?;
            match fragment.cardinality() {
                FragmentCardinality::One if !fragment_request.subkey.is_empty() => {
                    return Err(DocumentError::InvalidRequest(format!(
                        "one fragment {} requires an empty subkey",
                        fragment.id()
                    )));
                }
                FragmentCardinality::Many if fragment_request.subkey.is_empty() => {
                    return Err(DocumentError::InvalidRequest(format!(
                        "many fragment {} requires a subkey",
                        fragment.id()
                    )));
                }
                _ => {}
            }

            let schema = snapshot
                .schemas
                .schemas
                .get(&(bucket.schema_id(), bucket.schema_version()))
                .ok_or(DocumentError::MissingMetadata("schema"))?;
            let key = encode_record_key(
                bucket.id(),
                request.partition,
                &request.document_key,
                fragment.id(),
                &fragment_request.subkey,
            );
            if !seen_targets.insert(key.clone()) {
                return Err(DocumentError::InvalidRequest(format!(
                    "duplicate target for fragment {}",
                    fragment.id()
                )));
            }
            let indexes = snapshot
                .indexes
                .get(&bucket.id())
                .map(|indexes| indexes.values().cloned().collect())
                .unwrap_or_default();
            targets.push(Target {
                key,
                schema: schema.clone(),
                data: fragment_request.data.clone(),
                if_match: fragment_request.if_match,
                indexes,
                bucket_id: bucket.id(),
                fragment_id: fragment.id(),
                subkey: fragment_request.subkey.clone(),
            });
        }

        let mut path =
            LocalWritePath::begin_unclocked(self.backend.as_ref(), TxnOptions::default())?;
        if let Some(idempotency) = request.idempotency()
            && let Some(value) = path.get_raw(idempotency.key())?
        {
            let (hash, commit_ts) = decode_idempotency(&value)?;
            if hash != idempotency.request_hash() {
                return Err(DocumentError::IdempotencyConflict);
            }

            return Ok(commit_ts);
        }

        let mut writes = Vec::with_capacity(targets.len());
        for target in &targets {
            let old = match path.get_raw(&target.key)? {
                Some(frame) => {
                    let decoded = decode_record(&frame)?;
                    let schema = record_schema(&snapshot, &target.schema, decoded.header())?;
                    Some(decode_fields(&schema, decoded.payload())?)
                }
                None => None,
            };
            let mut write = FragmentWrite::new(
                target.key.clone(),
                target.schema.clone(),
                target.data.clone(),
            );
            for index in &target.indexes {
                let old_values = match &old {
                    Some(data) => encoded_index_values(index, data)?,
                    None => None,
                };
                let new_values = encoded_index_values(index, &target.data)?;
                if old_values == new_values {
                    continue;
                }
                write = write.with_index(IndexUpdate::new(
                    index.id(),
                    old_values,
                    new_values,
                    index.kind() == IndexKind::Unique,
                ));
            }
            if let Some(expected) = target.if_match {
                write = write.with_if_match(expected);
            }
            enforce_unique_reservations(
                &mut path,
                &target.schema,
                request.collection,
                request.partition,
                &request.document_key,
                old.as_ref(),
                &target.data,
                current_micros(),
            )?;
            writes.push(write);
        }
        let commit_ts = self.clock.reserve(self.backend.as_ref())?;
        path.write_fragments_at(&writes, commit_ts)?;
        let mut capture_count = 0_u64;
        for (index, target) in targets.iter().enumerate() {
            capture_replication_put(
                &mut path,
                commit_ts,
                index as u16,
                target.bucket_id,
                request.partition,
                target.fragment_id,
                &request.document_key,
                &target.subkey,
                &target.schema,
                &target.data,
                request.ttl_seconds(),
                request.collection.get(),
            )?;
            capture_count += 1;
        }
        self.track_log_entries(capture_count);
        if request.ttl_seconds().is_some() {
            apply_ttl(
                &mut path,
                request.collection,
                request.partition,
                &request.document_key,
                request.ttl_seconds(),
                current_micros(),
            )?;
        }
        if let Some(idempotency) = request.idempotency() {
            path.put_raw(
                idempotency.key(),
                encode_idempotency(idempotency.request_hash(), commit_ts),
            );
        }
        path.commit()?;
        self.notify_push_waiters();

        let mut waited = BTreeSet::new();
        for target in &targets {
            if waited.insert(target.bucket_id) {
                self.await_write_quorum(target.bucket_id, commit_ts.get())?;
            }
        }

        Ok(commit_ts)
    }

    /// Deletes every record and index entry for one document.
    ///
    /// Missing documents return `false`. The operation is atomic across all
    /// fragments of the document.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for unknown metadata, invalid keys or
    /// partitions, storage failures, or transaction conflicts.
    pub fn delete_document(
        &self,
        collection_id: CollectionId,
        partition: PartitionId,
        document_key: &[u8],
    ) -> Result<bool, DocumentError> {
        self.delete_document_inner(collection_id, partition, document_key, None, true)
    }

    /// Deletes a document only when its expiry still matches and has passed.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for metadata, key, storage, or transaction
    /// failures.
    pub fn delete_expired_document(
        &self,
        collection_id: CollectionId,
        partition: PartitionId,
        document_key: &[u8],
        expected_expiry_micros: u64,
        now_micros: u64,
    ) -> Result<bool, DocumentError> {
        // The expiry reaper is internal maintenance: it must delete records
        // regardless of the bucket's placement so the node can repair its
        // local data.
        self.delete_document_inner(
            collection_id,
            partition,
            document_key,
            Some((expected_expiry_micros, now_micros)),
            false,
        )
    }

    fn delete_document_inner(
        &self,
        collection_id: CollectionId,
        partition: PartitionId,
        document_key: &[u8],
        expiration: Option<(u64, u64)>,
        placement_check: bool,
    ) -> Result<bool, DocumentError> {
        let _gate = self.data_gate.read().map_err(|_| lock_error())?;
        let snapshot = self.catalog().snapshot()?;
        let collection = snapshot
            .collections
            .get(&collection_id)
            .ok_or(DocumentError::UnknownCollection(collection_id))?;
        if document_key.is_empty() {
            return Err(DocumentError::InvalidRequest(
                "document key must not be empty".to_owned(),
            ));
        }
        if document_key.len() > MAX_DOCUMENT_KEY_LEN {
            return Err(DocumentError::InvalidRequest(format!(
                "document key is {} bytes, limit is {MAX_DOCUMENT_KEY_LEN}",
                document_key.len()
            )));
        }
        for fragment in collection.fragments() {
            let bucket = snapshot
                .buckets
                .get(&fragment.bucket_id())
                .ok_or(DocumentError::MissingMetadata("bucket"))?;
            if partition.get() >= bucket.partition_count() {
                return Err(DocumentError::InvalidRequest(format!(
                    "partition {} is outside bucket {} with {} partitions",
                    partition,
                    bucket.id(),
                    bucket.partition_count()
                )));
            }
            if placement_check {
                self.check_write_placement(&snapshot, bucket.id())?;
            }
            snapshot
                .schemas
                .schemas
                .get(&(bucket.schema_id(), bucket.schema_version()))
                .ok_or(DocumentError::MissingMetadata("schema"))?;
        }

        let mut path =
            LocalWritePath::begin_unclocked(self.backend.as_ref(), TxnOptions::default())?;
        if let Some((expected, now)) = expiration {
            let actual = read_ttl(&mut path, collection_id, partition, document_key)?;
            match actual {
                Some(actual) if actual == expected && actual <= now => {}
                Some(actual) if actual == expected => {
                    path.rollback();
                    return Ok(false);
                }
                _ => {
                    path.delete_raw(&encode_ttl_index_key(
                        expected,
                        collection_id,
                        partition,
                        document_key,
                    ));
                    path.commit()?;
                    return Ok(false);
                }
            }
        }

        // The replication log keys deletions by commit timestamp, so the
        // clock reserves one range even though deletions themselves are
        // unversioned in the transaction layer.
        let commit_ts = self.clock.reserve(self.backend.as_ref())?;
        let mut deleted = false;
        let mut replication_sequence: u16 = 0;
        let mut quorum_buckets: Vec<BucketId> = Vec::new();
        for fragment in collection.fragments() {
            let bucket = snapshot
                .buckets
                .get(&fragment.bucket_id())
                .ok_or(DocumentError::MissingMetadata("bucket"))?;
            let schema = snapshot
                .schemas
                .schemas
                .get(&(bucket.schema_id(), bucket.schema_version()))
                .ok_or(DocumentError::MissingMetadata("schema"))?;
            let indexes: Vec<&IndexDefinition> = snapshot
                .indexes
                .get(&bucket.id())
                .map(|indexes| indexes.values().collect())
                .unwrap_or_default();
            let mut prefix = encode_document_prefix(bucket.id(), partition, document_key);
            prefix.extend_from_slice(&fragment.id().get().to_be_bytes());
            let keys = path.scan_raw(&KeyRange::prefix(&prefix), ScanOptions::default())?;
            for (key, _) in keys {
                let Ok(decoded) = decode_record_key(&key) else {
                    continue;
                };
                if decoded.head().partition() != partition
                    || decoded.document_key() != document_key
                    || decoded.fragment() != fragment.id()
                {
                    continue;
                }
                let Some(frame) = path.get_raw(&key)? else {
                    continue;
                };
                let record = decode_record(&frame)?;
                let record_schema = record_schema(&snapshot, schema, record.header())?;
                let data = decode_fields(&record_schema, record.payload())?;
                let mut updates = Vec::new();
                for index in &indexes {
                    if let Some(values) = encoded_index_values(index, &data)? {
                        updates.push(IndexUpdate::new(
                            index.id(),
                            Some(values),
                            None,
                            index.kind() == IndexKind::Unique,
                        ));
                    }
                }
                capture_replication_delete(
                    &mut path,
                    commit_ts,
                    replication_sequence,
                    bucket.id(),
                    partition,
                    fragment.id(),
                    document_key,
                    decoded.subkey(),
                    collection_id.get(),
                );
                replication_sequence = replication_sequence.saturating_add(1);
                path.delete_fragment(&key, &updates)?;
                for field in record_schema.fields() {
                    if !field.unique() {
                        continue;
                    }
                    if let Some(value) = data.get(field.id()) {
                        let key = reservation_key(record_schema.id(), field.id(), value)?;
                        if let Some(reservation) = path
                            .get_raw(&key)?
                            .and_then(|value| decode_reservation_record(&value))
                            && owner_matches(
                                &reservation.owner,
                                collection_id,
                                partition,
                                document_key,
                            )
                        {
                            path.delete_raw(&key);
                        }
                    }
                }
                deleted = true;
                if !quorum_buckets.contains(&bucket.id()) {
                    quorum_buckets.push(bucket.id());
                }
            }
        }
        let ttl_removed = clear_ttl(&mut path, collection_id, partition, document_key)?.is_some();
        let removed = deleted || ttl_removed;
        if removed {
            path.commit()?;
            self.notify_push_waiters();
        } else {
            path.rollback();
        }
        // Internal reaper deletions skip the placement check and therefore
        // also skip the quorum wait: they repair local state only.
        if removed && placement_check {
            for bucket_id in &quorum_buckets {
                self.await_write_quorum(*bucket_id, commit_ts.get())?;
            }
        }

        Ok(removed)
    }

    /// Deletes a bounded batch of expired documents.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend or deletion failures.
    pub fn sweep_expired(&self, now_micros: u64, limit: usize) -> Result<TtlSweep, DocumentError> {
        if limit == 0 {
            return Ok(TtlSweep::default());
        }
        let snapshot = self.backend.snapshot()?;
        let entries = snapshot.scan(
            &KeyRange::prefix(ttl_index_prefix()),
            ScanOptions {
                limit: Some(limit),
                reverse: false,
            },
        )?;
        let mut sweep = TtlSweep::default();
        for (key, _) in entries {
            let Some(entry) = decode_ttl_index_key(&key) else {
                continue;
            };
            if entry.expires_at_micros() > now_micros {
                break;
            }
            sweep.scanned = sweep.scanned.saturating_add(1);
            match self.delete_expired_document(
                entry.collection(),
                entry.partition(),
                entry.document_key(),
                entry.expires_at_micros(),
                now_micros,
            ) {
                Ok(true) => sweep.deleted = sweep.deleted.saturating_add(1),
                Ok(false) => {}
                Err(
                    DocumentError::UnknownCollection(_)
                    | DocumentError::UnknownFragment(_)
                    | DocumentError::MissingMetadata(_),
                ) => self.remove_expiry_entry(
                    entry.collection(),
                    entry.partition(),
                    entry.document_key(),
                    entry.expires_at_micros(),
                )?,
                Err(error) => return Err(error),
            }
        }

        Ok(sweep)
    }

    fn remove_expiry_entry(
        &self,
        collection: CollectionId,
        partition: PartitionId,
        document_key: &[u8],
        expires_at_micros: u64,
    ) -> Result<(), DocumentError> {
        let mut path =
            LocalWritePath::begin_unclocked(self.backend.as_ref(), TxnOptions::default())?;
        path.delete_raw(&encode_ttl_index_key(
            expires_at_micros,
            collection,
            partition,
            document_key,
        ));
        path.delete_raw(&encode_ttl_key(collection, partition, document_key));
        path.commit()?;

        Ok(())
    }

    /// Atomically increments a numeric field of a `one` fragment.
    ///
    /// The document must exist and the field must be `i64` or `u64`. The value
    /// is read and written in one transaction, so concurrent increments are
    /// serialized by the backend. An optional idempotency binding deduplicates
    /// workflow step retries and returns the recorded result.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for unknown metadata, a missing document or
    /// field, out-of-range results, or backend failures.
    #[allow(clippy::too_many_arguments)]
    pub fn increment_field(
        &self,
        collection_id: CollectionId,
        partition: PartitionId,
        document_key: &[u8],
        fragment_id: FragmentId,
        field_id: FieldId,
        delta: i64,
        idempotency: Option<(&[u8], [u8; 32])>,
    ) -> Result<CounterChange, DocumentError> {
        let _gate = self.data_gate.read().map_err(|_| lock_error())?;
        let snapshot = self.catalog().snapshot()?;
        let collection = snapshot
            .collections
            .get(&collection_id)
            .ok_or(DocumentError::UnknownCollection(collection_id))?;
        if delta == 0 {
            return Err(DocumentError::InvalidRequest(
                "counter delta must not be zero".to_owned(),
            ));
        }
        let fragment = collection
            .fragments()
            .iter()
            .find(|fragment| fragment.id() == fragment_id)
            .ok_or(DocumentError::UnknownFragment(fragment_id))?;
        if fragment.cardinality() != FragmentCardinality::One {
            return Err(DocumentError::InvalidRequest(format!(
                "fragment {fragment_id} must be one cardinality for counters"
            )));
        }
        let bucket = snapshot
            .buckets
            .get(&fragment.bucket_id())
            .ok_or(DocumentError::MissingMetadata("bucket"))?;
        if partition.get() >= bucket.partition_count() {
            return Err(DocumentError::InvalidRequest(format!(
                "partition {} is outside bucket {} with {} partitions",
                partition,
                bucket.id(),
                bucket.partition_count()
            )));
        }
        self.check_write_placement(&snapshot, bucket.id())?;
        let schema = snapshot
            .schemas
            .schemas
            .get(&(bucket.schema_id(), bucket.schema_version()))
            .ok_or(DocumentError::MissingMetadata("schema"))?;
        let field = schema
            .field(field_id)
            .ok_or(DocumentError::MissingMetadata("field"))?;
        if !matches!(
            field.ty(),
            recolith_schema::Type::I64 | recolith_schema::Type::U64
        ) {
            return Err(DocumentError::InvalidRequest(format!(
                "field {} is not an i64 or u64 counter",
                field.name()
            )));
        }
        let key = encode_record_key(bucket.id(), partition, document_key, fragment_id, &[]);
        let indexes: Vec<&IndexDefinition> = snapshot
            .indexes
            .get(&bucket.id())
            .map(|indexes| indexes.values().collect())
            .unwrap_or_default();

        let mut path =
            LocalWritePath::begin_unclocked(self.backend.as_ref(), TxnOptions::default())?;
        if let Some((idempotency_key, request_hash)) = idempotency
            && let Some(record) = path.get_raw(idempotency_key)?
        {
            if record.first() != Some(&WORKFLOW_DEDUP_VERSION) || record.len() != 65 {
                return Err(DocumentError::InvalidRequest(
                    "malformed workflow dedup record".to_owned(),
                ));
            }
            if record[1..33] != request_hash {
                return Err(DocumentError::IdempotencyConflict);
            }
            let before = i128::from_be_bytes(record[33..49].try_into().expect("16 bytes"));
            let after = i128::from_be_bytes(record[49..65].try_into().expect("16 bytes"));
            path.rollback();

            return Ok(CounterChange {
                before: counter_value(field.ty(), before)?,
                after: counter_value(field.ty(), after)?,
                deduplicated: true,
            });
        }

        let Some(frame) = path.get_raw(&key)? else {
            path.rollback();

            return Err(DocumentError::InvalidRequest(
                "counter document does not exist".to_owned(),
            ));
        };
        let record = decode_record(&frame)?;
        let record_schema = record_schema(&snapshot, schema, record.header())?;
        let mut data = decode_fields(&record_schema, record.payload())?;
        let current = data
            .get(field_id)
            .cloned()
            .ok_or(DocumentError::InvalidRequest(format!(
                "field {} is missing",
                field.name()
            )))?;
        let before = counter_i128(&current)?;
        let after = before
            .checked_add(i128::from(delta))
            .ok_or(DocumentError::InvalidRequest(format!(
                "counter field {} overflows",
                field.name()
            )))?;
        let new_value = counter_value(field.ty(), after)?;
        let old_data = data.clone();
        data.insert(field_id, new_value.clone());

        let mut write = FragmentWrite::new(key.clone(), record_schema.clone(), data.clone());
        for index in &indexes {
            let old_values = encoded_index_values(index, &old_data)?;
            let new_values = encoded_index_values(index, &data)?;
            if old_values == new_values {
                continue;
            }
            write = write.with_index(IndexUpdate::new(
                index.id(),
                old_values,
                new_values,
                index.kind() == IndexKind::Unique,
            ));
        }
        let commit_ts = self.clock.reserve(self.backend.as_ref())?;
        path.write_fragments_at(&[write], commit_ts)?;
        if let Some((idempotency_key, request_hash)) = idempotency {
            let mut payload = Vec::with_capacity(65);
            payload.push(WORKFLOW_DEDUP_VERSION);
            payload.extend_from_slice(&request_hash);
            payload.extend_from_slice(&before.to_be_bytes());
            payload.extend_from_slice(&after.to_be_bytes());
            path.put_raw(idempotency_key, payload);
        }
        path.commit()?;
        self.notify_push_waiters();
        self.await_write_quorum(bucket.id(), commit_ts.get())?;

        Ok(CounterChange {
            before: current,
            after: new_value,
            deduplicated: false,
        })
    }

    /// Claims a global unique reservation (`TCC try`).
    ///
    /// The reservation is created in the `Reserved` state with a TTL when the
    /// value is free. Re-claiming by the same owner is idempotent.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] when the value is held by another owner or the
    /// backend fails.
    #[allow(clippy::too_many_arguments)]
    pub fn claim_reservation(
        &self,
        schema_id: SchemaId,
        field_id: FieldId,
        value: &Value,
        owner_collection: CollectionId,
        partition: PartitionId,
        owner_key: &[u8],
        ttl_seconds: u64,
        idempotency: Option<(&[u8], [u8; 32])>,
    ) -> Result<(), DocumentError> {
        let _gate = self.data_gate.read().map_err(|_| lock_error())?;
        let mut path =
            LocalWritePath::begin_unclocked(self.backend.as_ref(), TxnOptions::default())?;
        if let Some((idempotency_key, request_hash)) = idempotency
            && let Some(record) = path.get_raw(idempotency_key)?
        {
            if record.len() != 33 || record.first() != Some(&WORKFLOW_DEDUP_VERSION) {
                return Err(DocumentError::InvalidRequest(
                    "malformed workflow dedup record".to_owned(),
                ));
            }
            if record[1..33] != request_hash {
                return Err(DocumentError::IdempotencyConflict);
            }
            path.rollback();

            return Ok(());
        }
        let key = reservation_key(schema_id, field_id, value)?;
        let now = current_micros();
        let existing = path
            .get_raw(&key)?
            .and_then(|value| decode_reservation_record(&value));
        match existing {
            Some(record) => {
                let live = record.state == RESERVATION_STATE_COMMITTED
                    || (record.state == RESERVATION_STATE_RESERVED
                        && (record.expires_at_micros == 0 || record.expires_at_micros > now));
                if !owner_matches(&record.owner, owner_collection, partition, owner_key) && live {
                    path.rollback();

                    return Err(DocumentError::InvalidRequest(
                        "unique value is reserved by another document".to_owned(),
                    ));
                }
                if record.state == RESERVATION_STATE_RESERVED {
                    let expires_at = ttl_expiry(now, ttl_seconds)?;
                    let refreshed = ReservationRecord {
                        state: RESERVATION_STATE_RESERVED,
                        expires_at_micros: expires_at,
                        owner: ReservationOwner {
                            collection: owner_collection,
                            partition,
                            document_key: owner_key.to_vec(),
                        },
                    };
                    path.put_raw(&key, encode_reservation_record(&refreshed));
                }
            }
            None => {
                let expires_at = ttl_expiry(now, ttl_seconds)?;
                let record = ReservationRecord {
                    state: RESERVATION_STATE_RESERVED,
                    expires_at_micros: expires_at,
                    owner: ReservationOwner {
                        collection: owner_collection,
                        partition,
                        document_key: owner_key.to_vec(),
                    },
                };
                path.put_raw(&key, encode_reservation_record(&record));
            }
        }
        if let Some((idempotency_key, request_hash)) = idempotency {
            let mut payload = Vec::with_capacity(33);
            payload.push(WORKFLOW_DEDUP_VERSION);
            payload.extend_from_slice(&request_hash);
            path.put_raw(idempotency_key, payload);
        }
        path.commit()?;

        Ok(())
    }

    /// Marks a reservation `Committed` (`TCC confirm`).
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] when the reservation is missing, held by
    /// another owner, or the backend fails.
    #[allow(clippy::too_many_arguments)]
    pub fn confirm_reservation(
        &self,
        schema_id: SchemaId,
        field_id: FieldId,
        value: &Value,
        owner_collection: CollectionId,
        partition: PartitionId,
        owner_key: &[u8],
        idempotency: Option<(&[u8], [u8; 32])>,
    ) -> Result<(), DocumentError> {
        let _gate = self.data_gate.read().map_err(|_| lock_error())?;
        let mut path =
            LocalWritePath::begin_unclocked(self.backend.as_ref(), TxnOptions::default())?;
        if let Some((idempotency_key, request_hash)) = idempotency
            && let Some(record) = path.get_raw(idempotency_key)?
        {
            if record.len() != 33 || record.first() != Some(&WORKFLOW_DEDUP_VERSION) {
                return Err(DocumentError::InvalidRequest(
                    "malformed workflow dedup record".to_owned(),
                ));
            }
            if record[1..33] != request_hash {
                return Err(DocumentError::IdempotencyConflict);
            }
            path.rollback();

            return Ok(());
        }
        let key = reservation_key(schema_id, field_id, value)?;
        let Some(record) = path
            .get_raw(&key)?
            .and_then(|value| decode_reservation_record(&value))
        else {
            path.rollback();

            return Err(DocumentError::InvalidRequest(
                "unique reservation does not exist".to_owned(),
            ));
        };
        if !owner_matches(&record.owner, owner_collection, partition, owner_key) {
            path.rollback();

            return Err(DocumentError::InvalidRequest(
                "unique reservation is owned by another document".to_owned(),
            ));
        }
        if record.state == RESERVATION_STATE_RESERVED {
            let committed = ReservationRecord {
                state: RESERVATION_STATE_COMMITTED,
                expires_at_micros: 0,
                owner: ReservationOwner {
                    collection: owner_collection,
                    partition,
                    document_key: owner_key.to_vec(),
                },
            };
            path.put_raw(&key, encode_reservation_record(&committed));
        }
        if let Some((idempotency_key, request_hash)) = idempotency {
            let mut payload = Vec::with_capacity(33);
            payload.push(WORKFLOW_DEDUP_VERSION);
            payload.extend_from_slice(&request_hash);
            path.put_raw(idempotency_key, payload);
        }
        path.commit()?;

        Ok(())
    }

    /// Releases a reservation owned by one document (`TCC cancel`).
    ///
    /// A missing reservation is treated as already released.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn release_reservation(
        &self,
        schema_id: SchemaId,
        field_id: FieldId,
        value: &Value,
        owner_collection: CollectionId,
        partition: PartitionId,
        owner_key: &[u8],
    ) -> Result<bool, DocumentError> {
        let _gate = self.data_gate.read().map_err(|_| lock_error())?;
        let mut path =
            LocalWritePath::begin_unclocked(self.backend.as_ref(), TxnOptions::default())?;
        let key = reservation_key(schema_id, field_id, value)?;
        let released = path
            .get_raw(&key)?
            .and_then(|value| decode_reservation_record(&value))
            .is_some_and(|record| {
                owner_matches(&record.owner, owner_collection, partition, owner_key)
            });
        if released {
            path.delete_raw(&key);
            path.commit()?;
        } else {
            path.rollback();
        }

        Ok(released)
    }

    /// Deletes expired `Reserved` reservations in bounded batches.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn sweep_expired_reservations(
        &self,
        now_micros: u64,
        limit: usize,
    ) -> Result<u64, DocumentError> {
        if limit == 0 {
            return Ok(0);
        }
        let snapshot = self.backend().snapshot()?;
        let entries = snapshot.scan(
            &KeyRange::prefix(RESERVATION_PREFIX),
            ScanOptions {
                limit: Some(limit),
                reverse: false,
            },
        )?;
        let mut deleted = 0_u64;
        let mut transaction = self.backend.begin(TxnOptions::default())?;
        for (key, value) in entries {
            let Some(record) = decode_reservation_record(&value) else {
                continue;
            };
            if record.state == RESERVATION_STATE_RESERVED
                && record.expires_at_micros != 0
                && record.expires_at_micros <= now_micros
            {
                transaction.delete(&key);
                deleted = deleted.saturating_add(1);
            }
        }
        if deleted > 0 {
            transaction.commit()?;
        } else {
            transaction.rollback();
        }

        Ok(deleted)
    }

    /// Repairs orphaned unique reservations in bounded batches.
    ///
    /// Expired `Reserved` records whose owner document already carries the
    /// reserved value are confirmed; every other record whose owner document
    /// is missing or no longer holds the value is released.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn reconcile_reservations(
        &self,
        now_micros: u64,
        limit: usize,
    ) -> Result<ReconcileStats, DocumentError> {
        if limit == 0 {
            return Ok(ReconcileStats::default());
        }
        let _gate = self.data_gate.read().map_err(|_| lock_error())?;
        let snapshot = self.backend().snapshot()?;
        let catalog_snapshot = self.catalog().snapshot()?;
        let entries = snapshot.scan(
            &KeyRange::prefix(RESERVATION_PREFIX),
            ScanOptions {
                limit: Some(limit),
                reverse: false,
            },
        )?;

        let mut stats = ReconcileStats::default();
        let mut transaction = self.backend.begin(TxnOptions::default())?;
        for (key, value) in entries {
            let Some((schema_id, field_id, normalized, record)) =
                decode_reservation_entry(&key, &value)
            else {
                continue;
            };
            stats.checked = stats.checked.saturating_add(1);

            let holds = owner_document_holds_value(
                &snapshot,
                &catalog_snapshot,
                schema_id,
                field_id,
                record.owner.collection,
                record.owner.partition,
                &record.owner.document_key,
                &normalized,
            );
            let expired = record.state == RESERVATION_STATE_RESERVED
                && record.expires_at_micros != 0
                && record.expires_at_micros <= now_micros;

            match record.state {
                RESERVATION_STATE_RESERVED => match holds {
                    // The owner document already carries the reserved value:
                    // confirm the claim.
                    Some(true) => {
                        let committed = ReservationRecord {
                            state: RESERVATION_STATE_COMMITTED,
                            expires_at_micros: 0,
                            owner: record.owner,
                        };
                        transaction.put(&key, encode_reservation_record(&committed));
                        stats.confirmed = stats.confirmed.saturating_add(1);
                    }
                    // Expired without the value: release.
                    Some(false) if expired => {
                        transaction.delete(&key);
                        stats.released = stats.released.saturating_add(1);
                    }
                    // Still a pending claim; leave it alone.
                    _ => {
                        stats.unchanged = stats.unchanged.saturating_add(1);
                    }
                },
                RESERVATION_STATE_COMMITTED => match holds {
                    // The owner document still holds the value: healthy.
                    Some(true) => {
                        stats.unchanged = stats.unchanged.saturating_add(1);
                    }
                    // The document no longer holds the value: orphaned.
                    Some(false) => {
                        transaction.delete(&key);
                        stats.released = stats.released.saturating_add(1);
                    }
                    // Undeterminable (many fragment, decode failure): leave.
                    None => {
                        stats.unchanged = stats.unchanged.saturating_add(1);
                    }
                },
                _ => {
                    stats.unchanged = stats.unchanged.saturating_add(1);
                }
            }
        }
        if stats.confirmed > 0 || stats.released > 0 {
            transaction.commit()?;
        } else {
            transaction.rollback();
        }

        Ok(stats)
    }

    /// Reads one record directly from a bucket.
    ///
    /// Allowed under every bucket policy; the record is returned without
    /// document assembly.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for unknown metadata or storage failures.
    pub fn bucket_get(
        &self,
        bucket_id: BucketId,
        partition: PartitionId,
        fragment_id: FragmentId,
        document_key: &[u8],
        subkey: &[u8],
    ) -> Result<Option<BucketRecordData>, DocumentError> {
        let _gate = self.read_guard()?;
        let snapshot = self.catalog().snapshot()?;
        let (bucket, schema) = bucket_with_schema(&snapshot, bucket_id)?;
        validate_bucket_partition(bucket, partition)?;
        bucket_fragment_cardinality(&snapshot, bucket, fragment_id)?;
        let key = encode_record_key(bucket.id(), partition, document_key, fragment_id, subkey);
        let storage = self.backend.snapshot()?;
        let Some(frame) = storage.get(&key)? else {
            return Ok(None);
        };
        let record = decode_record(&frame)?;
        let decode_schema = decode_schema_for_policy(schema, bucket.policy());
        let record_schema = record_schema(&snapshot, &decode_schema, record.header())?;
        let data = decode_fields(&record_schema, record.payload())?;

        Ok(Some(BucketRecordData {
            schema_id: record_schema.id(),
            schema_version: record_schema.version(),
            commit_ts: record.header().commit_ts(),
            data,
        }))
    }

    /// Writes one record directly to a bucket.
    ///
    /// `managed` buckets validate fields against the bound schema, maintain
    /// local indexes, and enforce unique reservations; `raw` buckets skip
    /// validation, indexes, and unique enforcement; `strict` buckets reject
    /// direct writes.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for unknown metadata, policy rejection,
    /// schema errors, or backend failures.
    #[allow(clippy::too_many_arguments)]
    pub fn bucket_put(
        &self,
        bucket_id: BucketId,
        partition: PartitionId,
        fragment_id: FragmentId,
        document_key: &[u8],
        subkey: &[u8],
        data: &RecordData,
        if_match: Option<CommitTs>,
    ) -> Result<CommitTs, DocumentError> {
        let _gate = self.data_gate.read().map_err(|_| lock_error())?;
        let snapshot = self.catalog().snapshot()?;
        let (bucket, schema) = bucket_with_schema(&snapshot, bucket_id)?;
        validate_bucket_partition(bucket, partition)?;
        self.check_write_placement(&snapshot, bucket.id())?;
        if bucket.policy() == BucketPolicy::Strict {
            return Err(policy_rejected(bucket));
        }
        let cardinality = bucket_fragment_cardinality(&snapshot, bucket, fragment_id)?;
        if let Some(cardinality) = cardinality {
            match cardinality {
                FragmentCardinality::One if !subkey.is_empty() => {
                    return Err(DocumentError::InvalidRequest(format!(
                        "one fragment {fragment_id} requires an empty subkey"
                    )));
                }
                FragmentCardinality::Many if subkey.is_empty() => {
                    return Err(DocumentError::InvalidRequest(format!(
                        "many fragment {fragment_id} requires a subkey"
                    )));
                }
                _ => {}
            }
        }
        let indexes: Vec<&IndexDefinition> = snapshot
            .indexes
            .get(&bucket.id())
            .map(|indexes| indexes.values().collect())
            .unwrap_or_default();
        let managed = bucket.policy() == BucketPolicy::Managed;
        let encode_schema = if managed {
            schema.clone()
        } else {
            schema_all_optional(schema)
        };

        if document_key.is_empty() {
            return Err(DocumentError::InvalidRequest(
                "document key must not be empty".to_owned(),
            ));
        }
        if document_key.len() > MAX_DOCUMENT_KEY_LEN {
            return Err(DocumentError::InvalidRequest(format!(
                "document key is {} bytes, limit is {MAX_DOCUMENT_KEY_LEN}",
                document_key.len()
            )));
        }

        let key = encode_record_key(bucket.id(), partition, document_key, fragment_id, subkey);
        let mut path =
            LocalWritePath::begin_unclocked(self.backend.as_ref(), TxnOptions::default())?;
        let old = if managed {
            match path.get_raw(&key)? {
                Some(frame) => {
                    let decoded = decode_record(&frame)?;
                    let record_schema = record_schema(&snapshot, schema, decoded.header())?;
                    Some(decode_fields(&record_schema, decoded.payload())?)
                }
                None => None,
            }
        } else {
            None
        };

        let mut write = FragmentWrite::new(key.clone(), encode_schema.clone(), data.clone());
        if managed {
            for index in &indexes {
                let old_values = if let Some(old) = old.as_ref() {
                    encoded_index_values(index, old)?
                } else {
                    None
                };
                let new_values = encoded_index_values(index, data)?;
                if old_values == new_values {
                    continue;
                }
                write = write.with_index(IndexUpdate::new(
                    index.id(),
                    old_values,
                    new_values,
                    index.kind() == IndexKind::Unique,
                ));
            }
            let owner_collection = collection_for_bucket(&snapshot, bucket.id());
            if let Some(collection_id) = owner_collection {
                enforce_unique_reservations(
                    &mut path,
                    schema,
                    collection_id,
                    partition,
                    document_key,
                    old.as_ref(),
                    data,
                    current_micros(),
                )?;
            }
        }
        if let Some(expected) = if_match {
            write = write.with_if_match(expected);
        }
        let commit_ts = self.clock.reserve(self.backend.as_ref())?;
        path.write_fragments_at(&[write], commit_ts)?;
        capture_replication_put(
            &mut path,
            commit_ts,
            0,
            bucket.id(),
            partition,
            fragment_id,
            document_key,
            subkey,
            &encode_schema,
            data,
            None,
            0,
        )?;
        path.commit()?;
        self.notify_push_waiters();
        self.await_write_quorum(bucket.id(), commit_ts.get())?;

        Ok(commit_ts)
    }

    /// Deletes one record directly from a bucket.
    ///
    /// `managed` buckets maintain local indexes on delete; `raw` buckets skip
    /// index maintenance; `strict` buckets reject direct deletes.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for unknown metadata, policy rejection, or
    /// backend failures.
    pub fn bucket_delete(
        &self,
        bucket_id: BucketId,
        partition: PartitionId,
        fragment_id: FragmentId,
        document_key: &[u8],
        subkey: &[u8],
    ) -> Result<bool, DocumentError> {
        let _gate = self.data_gate.read().map_err(|_| lock_error())?;
        let snapshot = self.catalog().snapshot()?;
        let (bucket, schema) = bucket_with_schema(&snapshot, bucket_id)?;
        validate_bucket_partition(bucket, partition)?;
        self.check_write_placement(&snapshot, bucket.id())?;
        if bucket.policy() == BucketPolicy::Strict {
            return Err(policy_rejected(bucket));
        }
        bucket_fragment_cardinality(&snapshot, bucket, fragment_id)?;
        let indexes: Vec<&IndexDefinition> = snapshot
            .indexes
            .get(&bucket.id())
            .map(|indexes| indexes.values().collect())
            .unwrap_or_default();
        let managed = bucket.policy() == BucketPolicy::Managed;

        let key = encode_record_key(bucket.id(), partition, document_key, fragment_id, subkey);
        let mut path =
            LocalWritePath::begin_unclocked(self.backend.as_ref(), TxnOptions::default())?;
        let Some(frame) = path.get_raw(&key)? else {
            path.rollback();

            return Ok(false);
        };
        let mut updates = Vec::new();
        if managed {
            let decoded = decode_record(&frame)?;
            let decode_schema = record_schema(&snapshot, schema, decoded.header())?;
            let old_data = decode_fields(&decode_schema, decoded.payload())?;
            for index in &indexes {
                if let Some(old_values) = encoded_index_values(index, &old_data)? {
                    updates.push(IndexUpdate::new(
                        index.id(),
                        Some(old_values),
                        None,
                        index.kind() == IndexKind::Unique,
                    ));
                }
            }
        }
        let commit_ts = self.clock.reserve(self.backend.as_ref())?;
        capture_replication_delete(
            &mut path,
            commit_ts,
            0,
            bucket.id(),
            partition,
            fragment_id,
            document_key,
            subkey,
            0,
        );
        path.delete_fragment(&key, &updates)?;
        path.commit()?;
        self.notify_push_waiters();
        self.await_write_quorum(bucket.id(), commit_ts.get())?;

        Ok(true)
    }

    /// Scans records of one bucket partition in bounded batches.
    ///
    /// Records are ordered by storage key; `fragment_id` filters by fragment,
    /// and `start_after` is the opaque record key of the last record from the
    /// previous page.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for unknown metadata or storage failures.
    pub fn bucket_scan(
        &self,
        bucket_id: BucketId,
        partition: PartitionId,
        fragment_id: Option<FragmentId>,
        start_after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, BucketRecordData)>, DocumentError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let _gate = self.read_guard()?;
        let snapshot = self.catalog().snapshot()?;
        let (bucket, schema) = bucket_with_schema(&snapshot, bucket_id)?;
        validate_bucket_partition(bucket, partition)?;

        let prefix = encode_partition_prefix(bucket.id(), partition);
        let end = KeyRange::prefix(&prefix).end_bound().clone();
        let start = match start_after {
            Some(last) => Bound::Excluded(last.to_vec()),
            None => Bound::Included(prefix.clone()),
        };
        let storage = self.backend.snapshot()?;
        let decode_schema = decode_schema_for_policy(schema, bucket.policy());
        let mut results = Vec::new();
        let mut range = KeyRange::new(start, end.clone());
        loop {
            let remaining = limit - results.len();
            let entries = storage.scan(
                &range,
                ScanOptions {
                    limit: Some(remaining.min(BACKFILL_SCAN_ENTRIES)),
                    reverse: false,
                },
            )?;
            if entries.is_empty() {
                break;
            }
            let last = entries.last().expect("non-empty scan").0.clone();
            for (key, frame) in entries {
                let Ok(decoded_key) = decode_record_key(&key) else {
                    continue;
                };
                if let Some(fragment_id) = fragment_id
                    && decoded_key.fragment() != fragment_id
                {
                    continue;
                }
                let Ok(record) = decode_record(&frame) else {
                    continue;
                };
                let Ok(record_schema) = record_schema(&snapshot, &decode_schema, record.header())
                else {
                    continue;
                };
                let Ok(data) = decode_fields(&record_schema, record.payload()) else {
                    continue;
                };
                results.push((
                    key,
                    BucketRecordData {
                        schema_id: record_schema.id(),
                        schema_version: record_schema.version(),
                        commit_ts: record.header().commit_ts(),
                        data,
                    },
                ));
                if results.len() >= limit {
                    return Ok(results);
                }
            }
            range = KeyRange::new(Bound::Excluded(last), end.clone());
        }

        Ok(results)
    }

    /// Returns the newest replication log position.
    ///
    /// `(0, 0)` when the log is empty. Compacted logs report their retained
    /// head, not the original start.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn replication_head(&self) -> Result<(u64, u16), DocumentError> {
        let _gate = self.read_guard()?;
        let storage = self.backend.snapshot()?;
        let end = KeyRange::prefix(REPLICATION_LOG_PREFIX).end_bound().clone();
        let entries = storage.scan(
            &KeyRange::new(Bound::Included(REPLICATION_LOG_PREFIX.to_vec()), end),
            ScanOptions {
                limit: Some(1),
                reverse: true,
            },
        )?;
        if let Some((key, _)) = entries.last() {
            return Ok(replication_log_position(key));
        }
        // The log is empty: if compaction has occurred, the compaction point
        // is the last known position (not the origin).
        let compacted = self.compacted_through.lock().map_err(|_| lock_error())?;
        if let Some((ts, seq)) = *compacted {
            return Ok((ts, seq));
        }

        Ok((0, 0))
    }

    fn track_log_entries(&self, count: u64) {
        let total = self.log_count.fetch_add(count, Ordering::Relaxed) + count;
        if self.max_log_entries > 0 && total > self.max_log_entries {
            tracing::warn!(
                total,
                max_log_entries = self.max_log_entries,
                "replication log exceeds max_log_entries;                  check that followers are reporting cursors"
            );
        }
    }

    /// Reads replication log entries strictly after the given cursor.
    ///
    /// The cursor is the `(commit timestamp, sequence)` pair of the last
    /// applied entry; entries are returned in log order.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn replication_entries(
        &self,
        after_commit_ts: u64,
        after_sequence: u16,
        limit: usize,
    ) -> Result<Vec<ReplicationEntry>, DocumentError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let _gate = self.read_guard()?;
        let storage = self.backend.snapshot()?;
        let start = replication_log_key(after_commit_ts, after_sequence);
        let end = KeyRange::prefix(REPLICATION_LOG_PREFIX).end_bound().clone();
        {
            let compacted = self.compacted_through.lock().map_err(|_| lock_error())?;
            if let Some((compacted_ts, compacted_seq)) = *compacted
                && (after_commit_ts, after_sequence) < (compacted_ts, compacted_seq)
            {
                return Err(DocumentError::ReplicationMissedData {
                    cursor_commit_ts: after_commit_ts,
                    cursor_sequence: after_sequence,
                    compacted_commit_ts: compacted_ts,
                    compacted_sequence: compacted_seq,
                });
            }
        }
        let entries = storage.scan(
            &KeyRange::new(Bound::Excluded(start), end),
            ScanOptions {
                limit: Some(limit),
                reverse: false,
            },
        )?;

        Ok(entries
            .into_iter()
            .filter_map(|(_, value)| ReplicationEntry::decode(value.as_slice()).ok())
            .collect())
    }

    /// Returns the persisted replication cursor of this follower.
    ///
    /// The cursor is the `(commit timestamp, sequence)` pair of the last
    /// applied leader entry; `(0, 0)` means nothing has been applied.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn replication_cursor(&self) -> Result<(u64, u16), DocumentError> {
        let storage = self.backend.snapshot()?;
        let Some(value) = storage.get(REPLICATION_CURSOR_KEY)? else {
            return Ok((0, 0));
        };
        if value.len() != 10 {
            return Err(DocumentError::InvalidRequest(
                "stored replication cursor is malformed".to_owned(),
            ));
        }

        Ok((
            u64::from_be_bytes(value[..8].try_into().expect("eight bytes")),
            u16::from_be_bytes(value[8..].try_into().expect("two bytes")),
        ))
    }

    /// Generates replication entries from the leader's current data for
    /// seeding a fresh follower.
    ///
    /// Scans all data records after `after_key` (a raw storage key) and
    /// produces one put entry per record. Returns the entries, the last
    /// processed storage key, and whether more data remains.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn replication_seed_entries(
        &self,
        after_key: &[u8],
        limit: usize,
    ) -> Result<(Vec<ReplicationEntry>, Vec<u8>, bool), DocumentError> {
        if limit == 0 {
            return Ok((Vec::new(), after_key.to_vec(), false));
        }
        let _gate = self.read_guard()?;
        let snapshot = self.catalog().snapshot()?;
        let storage = self.backend.snapshot()?;
        let start = if after_key.is_empty() {
            Bound::Unbounded
        } else {
            Bound::Excluded(after_key.to_vec())
        };
        let entries = storage.scan(
            &KeyRange::new(start, Bound::Unbounded),
            ScanOptions {
                limit: Some(limit + 1),
                reverse: false,
            },
        )?;

        let mut result = Vec::new();
        let mut last_key = after_key.to_vec();
        let mut has_more = false;

        for (key, value) in entries {
            if result.len() >= limit {
                has_more = true;
                break;
            }
            let Ok(decoded) = decode_record_key(&key) else {
                last_key = key;
                continue;
            };
            let Some(bucket) = snapshot.buckets.get(&decoded.head().bucket()) else {
                last_key = key;
                continue;
            };
            let Some(schema) = snapshot
                .schemas
                .schemas
                .get(&(bucket.schema_id(), bucket.schema_version()))
            else {
                last_key = key;
                continue;
            };
            let Ok(record) = decode_record(&value) else {
                last_key = key;
                continue;
            };
            let Ok(record_schema) = record_schema(&snapshot, schema, record.header()) else {
                last_key = key;
                continue;
            };

            result.push(ReplicationEntry {
                commit_ts: record.header().commit_ts().get(),
                sequence: 0,
                bucket_id: decoded.head().bucket().get(),
                partition: decoded.head().partition().get(),
                fragment_id: decoded.fragment().get(),
                document_key: decoded.document_key().to_vec(),
                subkey: decoded.subkey().to_vec(),
                deleted: false,
                schema_id: record_schema.id().get(),
                schema_version: record_schema.version().get(),
                payload: record.payload().to_vec(),
                ttl_seconds: 0,
                collection_id: 0,
                catalog: false,
                lease: false,
            });
            last_key = key;
        }

        Ok((result, last_key, has_more))
    }

    /// Records a follower's applied cursor and prunes log entries that every
    /// reporting follower has consumed.
    ///
    /// The in-memory cursor updates on every report — lease quorum checks
    /// and leader views read it — while the persisted cursor and log
    /// compaction are gated to once per second: aggressive poll intervals
    /// otherwise turn each report into backend transactions that compete
    /// with client writes. A restart therefore resumes compaction from a
    /// cursor at most one second behind, which only retains extra log
    /// entries.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn replication_report(
        &self,
        follower_backend_id: u64,
        commit_ts: u64,
        sequence: u16,
    ) -> Result<u64, DocumentError> {
        {
            let compacted = self.compacted_through.lock().map_err(|_| lock_error())?;
            if let Some((compacted_ts, compacted_seq)) = *compacted
                && (commit_ts, sequence) < (compacted_ts, compacted_seq)
            {
                return Err(DocumentError::ReplicationMissedData {
                    cursor_commit_ts: commit_ts,
                    cursor_sequence: sequence,
                    compacted_commit_ts: compacted_ts,
                    compacted_sequence: compacted_seq,
                });
            }
        }
        {
            let mut cursors = self.replication_cursors.lock().map_err(|_| lock_error())?;
            cursors.insert(follower_backend_id, (commit_ts, sequence));
            // Write quorum waiters poll-free on this signal: the report may
            // cover their pending writes.
            self.quorum_signal.notify_all();
        }
        if self.gate_elapsed(&self.report_persist_at_ms, REPORT_GATE_MS) {
            persist_replication_follower_cursor(
                self.backend.as_ref(),
                follower_backend_id,
                commit_ts,
                sequence,
            )?;
        }
        if self.gate_elapsed(&self.report_compact_at_ms, REPORT_GATE_MS) {
            return self.compact_replication_log();
        }

        Ok(0)
    }

    /// Runs a gated action at most once per `window_ms`, updating the gate
    /// to the current wall clock.
    fn gate_elapsed(&self, gate: &AtomicU64, window_ms: u64) -> bool {
        let now = current_micros() / 1_000;
        let last = gate.load(Ordering::Relaxed);
        if now.saturating_sub(last) < window_ms {
            return false;
        }
        gate.store(now, Ordering::Relaxed);

        true
    }

    /// Returns the reported follower cursors as
    /// `(backend identifier, commit timestamp, sequence)` triples.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] when the cursor lock is poisoned.
    pub fn replication_follower_cursors(&self) -> Vec<(u64, u64, u16)> {
        let cursors = self
            .replication_cursors
            .lock()
            .expect("replication cursor lock");
        cursors
            .iter()
            .map(|(backend, (commit_ts, sequence))| (*backend, *commit_ts, *sequence))
            .collect()
    }

    /// Returns the minimum reported follower cursor.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] when the cursor lock is poisoned.
    pub fn minimum_replication_cursor(&self) -> (u64, u16) {
        let cursors = self
            .replication_cursors
            .lock()
            .expect("replication cursor lock");
        cursors.values().copied().min().unwrap_or((0, 0))
    }

    /// Removes replication log entries below the minimum reported follower
    /// cursor and records the compaction point.
    fn compact_replication_log(&self) -> Result<u64, DocumentError> {
        let cursors = self.replication_cursors.lock().map_err(|_| lock_error())?;
        let Some(min) = cursors.values().copied().min() else {
            return Ok(0);
        };
        drop(cursors);

        let mut pruned = 0_u64;
        let mut transaction = self.backend.begin(TxnOptions::default())?;
        let storage = self.backend.snapshot()?;
        let start = Bound::Included(REPLICATION_LOG_PREFIX.to_vec());
        let end = Bound::Excluded(replication_log_key(min.0, min.1));
        let entries = storage.scan(
            &KeyRange::new(start, end),
            ScanOptions {
                limit: None,
                reverse: false,
            },
        )?;
        for (key, _) in entries {
            transaction.delete(&key);
            pruned += 1;
        }
        transaction.commit()?;
        {
            let mut compacted = self.compacted_through.lock().map_err(|_| lock_error())?;
            if compacted.is_none_or(|current| (current.0, current.1) < min) {
                *compacted = Some(min);
            }
        }
        persist_compaction_point(self.backend.as_ref(), min.0, min.1)?;

        Ok(pruned)
    }

    /// Applies replication log entries from a leader and advances the cursor.
    ///
    /// The apply path bypasses placement and policy gates (followers serve
    /// data for buckets they do not lead) and skips entries whose bucket,
    /// schema, or payload cannot be resolved locally. Backend failures abort
    /// the batch without advancing the cursor so the next poll retries.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn replicate_apply(
        &self,
        entries: &[ReplicationEntry],
    ) -> Result<ReplicationApplyStats, DocumentError> {
        let _gate = self.data_gate.read().map_err(|_| lock_error())?;
        let mut stats = ReplicationApplyStats::default();
        let mut last: Option<(u64, u16)> = None;
        // Consecutive data entries share one write transaction: a poll batch
        // or seed page commits once instead of once per entry, which matters
        // at aggressive poll intervals and during bulk seeding. Catalog and
        // lease entries keep their own transactions.
        let mut batch: Option<LocalWritePath<B>> = None;

        for entry in entries {
            if entry.lease {
                if let Some(path) = batch.take() {
                    path.commit()?;
                }
                match self.apply_replication_lease(entry) {
                    Ok(()) => stats.leases += 1,
                    Err(ApplySkip::Transient(error)) => {
                        return Err(error);
                    }
                    Err(ApplySkip::Skip(reason)) => {
                        stats.skips += 1;
                        tracing::debug!(%reason, "lease entry skipped");
                    }
                }
                last = Some((entry.commit_ts, entry.sequence as u16));
                continue;
            }
            if entry.catalog {
                if let Some(path) = batch.take() {
                    path.commit()?;
                }
                match self.apply_replication_catalog(entry) {
                    Ok(()) => {
                        stats.catalogs += 1;
                        last = Some((entry.commit_ts, entry.sequence as u16));
                    }
                    Err(ApplySkip::Transient(error)) => {
                        return Err(error);
                    }
                    Err(ApplySkip::Skip(reason)) => {
                        stats.skips += 1;
                        last = Some((entry.commit_ts, entry.sequence as u16));
                        tracing::debug!(%reason, "catalog entry skipped");
                    }
                }
                continue;
            }
            if batch.is_none() {
                batch = Some(LocalWritePath::begin_unclocked(
                    self.backend.as_ref(),
                    TxnOptions::default(),
                )?);
            }
            let path = batch.as_mut().expect("batch opened above");
            match self.apply_replication_entry(path, entry) {
                Ok(()) => {
                    if entry.deleted {
                        stats.deletes += 1;
                    } else {
                        stats.puts += 1;
                    }
                    last = Some((entry.commit_ts, entry.sequence as u16));
                }
                Err(ApplySkip::Transient(error)) => {
                    // The cursor must not advance past an entry that may
                    // still succeed: the batch rolls back and the caller
                    // retries.
                    if let Some(path) = batch.take() {
                        path.rollback();
                    }
                    return Err(error);
                }
                Err(ApplySkip::Skip(reason)) => {
                    stats.skips += 1;
                    last = Some((entry.commit_ts, entry.sequence as u16));
                    tracing::debug!(bucket = entry.bucket_id, %reason, "replication entry skipped");
                }
            }
        }
        if let Some(path) = batch.take() {
            path.commit()?;
        }

        if let Some((commit_ts, sequence)) = last {
            self.store_replication_cursor(commit_ts, sequence)?;
            // Keep the local clock above applied entries so that a follower
            // promoted to leader allocates commit timestamps no other node
            // has used.
            self.clock.observe(self.backend.as_ref(), commit_ts)?;
        }

        Ok(stats)
    }

    fn apply_replication_lease(&self, entry: &ReplicationEntry) -> Result<(), ApplySkip> {
        let bucket_id = BucketId::new(entry.bucket_id);
        // v1 payloads are the raw 16-byte lease record; v2 payloads are a
        // LeaseHeartbeat that additionally carries the leader's view of
        // follower cursors.
        let (record, view) = if entry.payload.len() == 16 {
            (entry.payload.clone(), None)
        } else {
            let heartbeat =
                recolith_protocol::messages::LeaseHeartbeat::decode(entry.payload.as_slice())
                    .map_err(|error| ApplySkip::Skip(error.to_string()))?;
            let view = heartbeat.clone();
            (
                lease_record_value(heartbeat.backend_id, heartbeat.expiry_micros),
                Some(view),
            )
        };
        let mut transaction = self
            .backend
            .begin(TxnOptions::default())
            .map_err(|error| ApplySkip::Transient(error.into()))?;
        transaction.put(&lease_record_key(bucket_id), record);
        if let Some(view) = view {
            transaction.put(&lease_view_key(bucket_id), view.encode_to_vec());
        }
        transaction
            .commit()
            .map_err(|error| ApplySkip::Transient(error.into()))?;

        Ok(())
    }

    fn apply_replication_entry(
        &self,
        path: &mut LocalWritePath<B>,
        entry: &ReplicationEntry,
    ) -> Result<(), ApplySkip> {
        let snapshot = self
            .catalog()
            .snapshot()
            .map_err(|error| ApplySkip::Transient(error.into()))?;
        let bucket_id = BucketId::new(entry.bucket_id);
        let Some(bucket) = snapshot.buckets.get(&bucket_id) else {
            return Err(ApplySkip::Skip("unknown bucket".to_owned()));
        };
        if entry.partition >= bucket.partition_count() {
            return Err(ApplySkip::Skip("partition out of range".to_owned()));
        }
        let schema = snapshot
            .schemas
            .schemas
            .get(&(bucket.schema_id(), bucket.schema_version()))
            .ok_or_else(|| ApplySkip::Skip("unknown bucket schema".to_owned()))?;
        let indexes: Vec<&IndexDefinition> = snapshot
            .indexes
            .get(&bucket.id())
            .map(|indexes| indexes.values().collect())
            .unwrap_or_default();
        let managed = bucket.policy() == BucketPolicy::Managed;
        let key = encode_record_key(
            bucket.id(),
            PartitionId::new(entry.partition),
            &entry.document_key,
            FragmentId::new(entry.fragment_id),
            &entry.subkey,
        );

        if entry.deleted {
            let existed = path
                .get_raw(&key)
                .map_err(|error| ApplySkip::Transient(error.into()))?
                .is_some();
            if !existed {
                return Ok(());
            }
            let mut updates = Vec::new();
            if managed {
                let frame = path
                    .get_raw(&key)
                    .map_err(|error| ApplySkip::Transient(error.into()))?
                    .expect("checked above");
                let decoded =
                    decode_record(&frame).map_err(|error| ApplySkip::Transient(error.into()))?;
                let decode_schema = record_schema(&snapshot, schema, decoded.header())
                    .map_err(|error| ApplySkip::Skip(error.to_string()))?;
                let old_data = decode_fields(&decode_schema, decoded.payload())
                    .map_err(|error| ApplySkip::Skip(error.to_string()))?;
                for index in &indexes {
                    if let Some(old_values) =
                        encoded_index_values(index, &old_data).map_err(ApplySkip::Transient)?
                    {
                        updates.push(IndexUpdate::new(
                            index.id(),
                            Some(old_values),
                            None,
                            index.kind() == IndexKind::Unique,
                        ));
                    }
                }
            }
            path.delete_fragment(&key, &updates)
                .map_err(|error| ApplySkip::Transient(error.into()))?;

            return Ok(());
        }

        if entry.schema_id != schema.id().get() {
            return Err(ApplySkip::Skip(
                "entry schema does not match bucket".to_owned(),
            ));
        }
        let decode_schema = if entry.schema_version == schema.version().get() {
            schema.clone()
        } else {
            snapshot
                .schemas
                .schemas
                .get(&(schema.id(), SchemaVersion::new(entry.schema_version)))
                .cloned()
                .ok_or_else(|| ApplySkip::Skip("unknown entry schema version".to_owned()))?
        };
        let data = decode_fields(&decode_schema, &entry.payload)
            .map_err(|error| ApplySkip::Skip(error.to_string()))?;
        let old = if managed {
            match path
                .get_raw(&key)
                .map_err(|error| ApplySkip::Transient(error.into()))?
            {
                Some(frame) => {
                    let decoded = decode_record(&frame)
                        .map_err(|error| ApplySkip::Transient(error.into()))?;
                    let old_schema = record_schema(&snapshot, schema, decoded.header())
                        .map_err(|error| ApplySkip::Skip(error.to_string()))?;
                    Some(
                        decode_fields(&old_schema, decoded.payload())
                            .map_err(|error| ApplySkip::Skip(error.to_string()))?,
                    )
                }
                None => None,
            }
        } else {
            None
        };
        let mut write = FragmentWrite::new(key.clone(), schema.clone(), data.clone());
        if managed {
            for index in &indexes {
                let old_values = match &old {
                    Some(old) => encoded_index_values(index, old).map_err(ApplySkip::Transient)?,
                    None => None,
                };
                let new_values =
                    encoded_index_values(index, &data).map_err(ApplySkip::Transient)?;
                if old_values == new_values {
                    continue;
                }
                write = write.with_index(IndexUpdate::new(
                    index.id(),
                    old_values,
                    new_values,
                    index.kind() == IndexKind::Unique,
                ));
            }
        }
        let commit_ts = self
            .clock
            .reserve(self.backend.as_ref())
            .map_err(|error| ApplySkip::Transient(error.into()))?;
        if entry.ttl_seconds > 0 && entry.collection_id != 0 {
            apply_ttl(
                path,
                CollectionId::new(entry.collection_id),
                PartitionId::new(entry.partition),
                &entry.document_key,
                Some(entry.ttl_seconds),
                current_micros(),
            )
            .map_err(ApplySkip::Transient)?;
        }
        path.write_fragments_at(&[write], commit_ts)
            .map_err(|error| ApplySkip::Transient(error.into()))?;

        Ok(())
    }

    /// Installs a leader catalog snapshot carried by a replication entry.
    fn apply_replication_catalog(&self, entry: &ReplicationEntry) -> Result<(), ApplySkip> {
        let data = CatalogSnapshotData::decode(entry.payload.as_slice())
            .map_err(|error| ApplySkip::Skip(error.to_string()))?;
        if data.keys.len() != data.values.len() {
            return Err(ApplySkip::Skip(
                "catalog snapshot keys and values disagree".to_owned(),
            ));
        }
        let catalog = recolith_catalog::decode_catalog_entries(
            data.keys.clone().into_iter().zip(data.values),
        )
        .map_err(|error| ApplySkip::Skip(error.to_string()))?;
        if data.generation <= self.catalog().generation().get() {
            return Err(ApplySkip::Skip("catalog snapshot is not newer".to_owned()));
        }

        let _ddl = self
            .ddl_lock
            .lock()
            .map_err(|_| ApplySkip::Transient(lock_error()))?;
        let old_entries = recolith_catalog::encode_catalog_entries(&self.catalog())
            .map_err(|error| ApplySkip::Transient(error.into()))?;
        let catalog_write =
            recolith_catalog::CatalogWrite::prepare(self.backend.as_ref(), &catalog)
                .map_err(|error| ApplySkip::Transient(error.into()))?;
        let mut transaction = self
            .backend
            .begin(TxnOptions::default())
            .map_err(|error| ApplySkip::Transient(error.into()))?;
        for key in old_entries.keys() {
            transaction.delete(key);
        }
        catalog_write.stage(&mut transaction);
        transaction
            .commit()
            .map_err(|error| ApplySkip::Transient(error.into()))?;
        *self
            .catalog
            .write()
            .map_err(|_| ApplySkip::Transient(lock_error()))? = Arc::new(catalog);

        Ok(())
    }

    /// Persists the replication cursor (used by the follower after seeding).
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn set_replication_cursor(
        &self,
        commit_ts: u64,
        sequence: u16,
    ) -> Result<(), DocumentError> {
        self.store_replication_cursor(commit_ts, sequence)
    }

    /// Builds the replication entry carrying the current catalog snapshot.
    ///
    /// Seed responses prepend this entry so a follower resolves bucket
    /// metadata and the current leader from the source instead of relying
    /// only on a local bootstrap file.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for catalog encoding failures.
    pub fn catalog_replication_entry(&self) -> Result<ReplicationEntry, DocumentError> {
        catalog_snapshot_entry(self)
    }

    /// Persists one lease record and its replication entry atomically and
    /// records the entry's position for quorum checks. The two most recent
    /// positions are kept: quorum checks use the older one so followers
    /// have a full heartbeat interval to acknowledge before fencing.
    pub(crate) fn capture_replication_lease(
        &self,
        bucket_id: BucketId,
        backend_id: u64,
        expiry_micros: u64,
    ) -> Result<u64, DocumentError> {
        let commit_ts = capture_replication_lease(self, bucket_id, backend_id, expiry_micros)?;
        let mut positions = self.lease_positions.lock().map_err(|_| lock_error())?;
        let history = positions.entry(bucket_id).or_default();
        history.push_back(commit_ts.get());
        while history.len() > 2 {
            history.pop_front();
        }

        Ok(commit_ts.get())
    }

    /// Builds lease replication entries for every persisted lease record.
    pub(crate) fn lease_replication_entries(&self) -> Result<Vec<ReplicationEntry>, DocumentError> {
        lease_replication_entries(self)
    }

    /// Advances the local commit clock above the replication source's head.
    ///
    /// The follower worker feeds the source's reported head on every poll so
    /// a follower promoted to leader allocates commit timestamps no other
    /// node has used, even when it had not applied every entry before the
    /// source failed.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for clock or backend failures.
    pub fn observe_replication_head(&self, head_commit_ts: u64) -> Result<(), DocumentError> {
        self.clock.observe(self.backend.as_ref(), head_commit_ts)?;

        Ok(())
    }

    /// Returns the persisted replication source backend identifier, if any.
    ///
    /// The follower worker persists it after a successful fetch so a restart
    /// can resume incrementally from the cursor instead of re-seeding.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn replication_source(&self) -> Result<Option<u64>, DocumentError> {
        let storage = self.backend.snapshot()?;
        let Some(value) = storage.get(REPLICATION_SOURCE_KEY)? else {
            return Ok(None);
        };
        if value.len() != 8 {
            return Ok(None);
        }

        Ok(Some(u64::from_be_bytes(
            value[..8].try_into().expect("eight bytes"),
        )))
    }

    /// Persists the replication source backend identifier.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for backend failures.
    pub fn record_replication_source(&self, backend_id: u64) -> Result<(), DocumentError> {
        let mut transaction = self.backend.begin(TxnOptions::default())?;
        transaction.put(REPLICATION_SOURCE_KEY, backend_id.to_be_bytes().to_vec());
        transaction.commit()?;

        Ok(())
    }

    /// Resolves the backend identifier registered with `address`.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] if the catalog lock is poisoned.
    pub fn backend_id_for_address(&self, address: &str) -> Result<Option<u64>, DocumentError> {
        let snapshot = self.catalog_snapshot()?;
        Ok(snapshot
            .backends
            .values()
            .find(|descriptor| descriptor.address() == address)
            .map(|descriptor| descriptor.backend_id().get()))
    }

    fn store_replication_cursor(&self, commit_ts: u64, sequence: u16) -> Result<(), DocumentError> {
        let mut transaction = self.backend.begin(TxnOptions::default())?;
        transaction.put(
            REPLICATION_CURSOR_KEY,
            commit_ts
                .to_be_bytes()
                .iter()
                .chain(sequence.to_be_bytes().iter())
                .copied()
                .collect(),
        );
        transaction.commit()?;

        Ok(())
    }

    /// Reads selected fragments of one document.
    ///
    /// # Errors
    ///
    /// Returns [`DocumentError`] for binding or execution failures.
    pub fn read(&self, request: &DocumentReadRequest) -> Result<DocumentFragments, DocumentError> {
        let _gate = self.read_guard()?;
        let engine = QueryEngine::new(self.catalog(), self.backend.clone());

        Ok(engine.read_document(request)?)
    }
}

const IDEMPOTENCY_RECORD_VERSION: u8 = 1;
const IDEMPOTENCY_RECORD_LEN: usize = 1 + 32 + 8;
const RESERVATION_PREFIX: &[u8] = b"\0recolith/reservation/";
const RESERVATION_RECORD_VERSION: u8 = 1;
const RESERVATION_STATE_RESERVED: u8 = 1;
const RESERVATION_STATE_COMMITTED: u8 = 2;
/// Version tag for workflow step deduplication records.
pub(crate) const WORKFLOW_DEDUP_VERSION: u8 = 1;
const BACKFILL_SCAN_ENTRIES: usize = 1_024;
const MAX_BACKFILL_ENTRIES: usize = 100_000;
const MAX_BACKFILL_BYTES: usize = 64 * 1024 * 1024;
const PURGE_BATCH_ENTRIES: usize = 1_024;

fn lock_error() -> DocumentError {
    DocumentError::Catalog(CatalogError::LockPoisoned)
}

fn record_schema(
    snapshot: &CatalogSnapshot,
    current: &RecordSchema,
    header: &RecordHeader,
) -> Result<RecordSchema, DocumentError> {
    if header.schema_id() != current.id() {
        return Err(schema_mismatch(header, current));
    }
    if header.schema_version() == current.version() {
        return Ok(current.clone());
    }
    snapshot
        .schemas
        .schemas
        .get(&(current.id(), header.schema_version()))
        .cloned()
        .ok_or_else(|| schema_mismatch(header, current))
}

fn schema_mismatch(header: &RecordHeader, expected: &RecordSchema) -> DocumentError {
    DocumentError::Storage(StorageError::SchemaMismatch {
        record_schema: header.schema_id(),
        record_version: header.schema_version(),
        expected_schema: expected.id(),
        expected_version: expected.version(),
    })
}

struct BucketRecord {
    key: Vec<u8>,
    partition: PartitionId,
    header: RecordHeader,
    data: RecordData,
}

struct BackfillBucket {
    bucket: BucketId,
    indexes: Vec<IndexDefinition>,
    records: Vec<BucketRecord>,
}

fn pending_indexes(
    snapshot: &CatalogSnapshot,
    changes: &CatalogChanges,
) -> BTreeMap<BucketId, Vec<IndexDefinition>> {
    let mut pending: BTreeMap<BucketId, Vec<IndexDefinition>> = BTreeMap::new();
    for (bucket_id, index) in &changes.indexes {
        let exists = snapshot
            .indexes
            .get(bucket_id)
            .and_then(|indexes| indexes.get(&index.id()))
            .is_some();
        if !exists {
            pending.entry(*bucket_id).or_default().push(index.clone());
        }
    }

    pending
}

fn collect_bucket_records<B: StorageBackend>(
    backend: &B,
    snapshot: &CatalogSnapshot,
    bucket_id: BucketId,
) -> Result<Vec<BucketRecord>, DocumentError> {
    let bucket = snapshot
        .buckets
        .get(&bucket_id)
        .ok_or(DocumentError::MissingMetadata("bucket"))?;
    let current_schema = snapshot
        .schemas
        .schemas
        .get(&(bucket.schema_id(), bucket.schema_version()))
        .ok_or(DocumentError::MissingMetadata("schema"))?
        .clone();
    let storage = backend.snapshot()?;
    let prefix = encode_bucket_prefix(bucket_id);
    let end = KeyRange::prefix(&prefix).end_bound().clone();
    let mut range = KeyRange::prefix(&prefix);
    let mut records = Vec::new();
    let mut checked_entries = 0_usize;
    let mut checked_bytes = 0_usize;
    loop {
        let entries = storage.scan(
            &range,
            ScanOptions {
                limit: Some(BACKFILL_SCAN_ENTRIES),
                reverse: false,
            },
        )?;
        if entries.is_empty() {
            break;
        }
        let last = entries.last().expect("non-empty scan").0.clone();
        for (key, value) in entries {
            let Ok(decoded) = decode_record_key(&key) else {
                continue;
            };
            checked_entries += 1;
            checked_bytes = checked_bytes.saturating_add(key.len() + value.len());
            if checked_entries > MAX_BACKFILL_ENTRIES || checked_bytes > MAX_BACKFILL_BYTES {
                return Err(DocumentError::BackfillTooLarge {
                    entries: checked_entries,
                    bytes: checked_bytes,
                });
            }
            let record = decode_record(&value)?;
            let schema = record_schema(snapshot, &current_schema, record.header())?;
            let data = decode_fields(&schema, record.payload())?;
            records.push(BucketRecord {
                key,
                partition: decoded.head().partition(),
                header: record.header().clone(),
                data,
            });
        }
        range = KeyRange::new(Bound::Excluded(last), end.clone());
    }

    Ok(records)
}

fn collect_backfill<B: StorageBackend>(
    backend: &B,
    snapshot: &CatalogSnapshot,
    pending: BTreeMap<BucketId, Vec<IndexDefinition>>,
) -> Result<Vec<BackfillBucket>, DocumentError> {
    let mut output = Vec::with_capacity(pending.len());
    for (bucket_id, indexes) in pending {
        let records = collect_bucket_records(backend, snapshot, bucket_id)?;
        output.push(BackfillBucket {
            bucket: bucket_id,
            indexes,
            records,
        });
    }

    Ok(output)
}

fn write_backfill<T: Transaction>(
    transaction: &mut T,
    backfill: &[BackfillBucket],
) -> Result<(), DocumentError> {
    for bucket in backfill {
        for index in &bucket.indexes {
            write_index_entries(transaction, bucket.bucket, &bucket.records, index)?;
        }
    }

    Ok(())
}

fn write_index_entries<T: Transaction>(
    transaction: &mut T,
    bucket: BucketId,
    records: &[BucketRecord],
    index: &IndexDefinition,
) -> Result<(), DocumentError> {
    for record in records {
        let Some(values) = encoded_index_values(index, &record.data)? else {
            continue;
        };
        if index.kind() == IndexKind::Unique {
            put_unique_index_entry(
                transaction,
                bucket,
                record.partition,
                index.id(),
                &values,
                &record.key,
            )?;
        } else {
            put_index_entry(
                transaction,
                bucket,
                record.partition,
                index.id(),
                &values,
                &record.key,
            );
        }
    }

    Ok(())
}

fn collect_index_keys<B: StorageBackend>(
    backend: &B,
    bucket: BucketId,
    index: IndexId,
    partitions: u32,
) -> Result<Vec<Vec<u8>>, DocumentError> {
    let storage = backend.snapshot()?;
    let mut keys = Vec::new();
    let mut checked_bytes = 0_usize;
    for partition in 0..partitions {
        let prefix = encode_index_prefix(bucket, PartitionId::new(partition), index);
        let end = KeyRange::prefix(&prefix).end_bound().clone();
        let mut range = KeyRange::prefix(&prefix);
        loop {
            let entries = storage.scan(
                &range,
                ScanOptions {
                    limit: Some(BACKFILL_SCAN_ENTRIES),
                    reverse: false,
                },
            )?;
            if entries.is_empty() {
                break;
            }
            let last = entries.last().expect("non-empty scan").0.clone();
            for (key, _) in entries {
                checked_bytes = checked_bytes.saturating_add(key.len());
                if keys.len() >= MAX_BACKFILL_ENTRIES || checked_bytes > MAX_BACKFILL_BYTES {
                    return Err(DocumentError::BackfillTooLarge {
                        entries: keys.len() + 1,
                        bytes: checked_bytes,
                    });
                }
                keys.push(key);
            }
            range = KeyRange::new(Bound::Excluded(last), end.clone());
        }
    }

    Ok(keys)
}

fn rewrite_records<T: Transaction>(
    transaction: &mut T,
    bucket: BucketId,
    records: &[BucketRecord],
    new_schema: &RecordSchema,
    migration: &SchemaMigration,
    indexes: &[IndexDefinition],
) -> Result<(), DocumentError> {
    for record in records {
        let new_data = migrate_record(&record.data, new_schema, migration)?;
        let header = RecordHeader::new(
            new_schema.id(),
            new_schema.version(),
            record.header.commit_ts(),
        )
        .with_flags(record.header.flags())
        .with_expire_at(record.header.expire_at());
        let payload = encode_fields(new_schema, &new_data)?;
        let frame = encode_record(&header, &payload)?;
        transaction.put(&record.key, frame);

        for index in indexes {
            let old_values = encoded_index_values(index, &record.data)?;
            let new_values = encoded_index_values(index, &new_data)?;
            if old_values == new_values {
                continue;
            }
            if let Some(old) = old_values {
                delete_index_entry(
                    transaction,
                    bucket,
                    record.partition,
                    index.id(),
                    &old,
                    &record.key,
                );
            }
            if let Some(new) = new_values {
                if index.kind() == IndexKind::Unique {
                    put_unique_index_entry(
                        transaction,
                        bucket,
                        record.partition,
                        index.id(),
                        &new,
                        &record.key,
                    )?;
                } else {
                    put_index_entry(
                        transaction,
                        bucket,
                        record.partition,
                        index.id(),
                        &new,
                        &record.key,
                    );
                }
            }
        }
    }

    Ok(())
}

enum DropScope {
    Index {
        bucket: BucketId,
        index: IndexId,
        partitions: u32,
    },
    Buckets(Vec<BucketId>),
}

impl DropScope {
    fn resolve(snapshot: &CatalogSnapshot, target: CatalogDrop) -> Result<Self, DocumentError> {
        match target {
            CatalogDrop::Index { bucket, index } => {
                let bucket_meta = snapshot
                    .buckets
                    .get(&bucket)
                    .ok_or(DocumentError::MissingMetadata("bucket"))?;
                Ok(Self::Index {
                    bucket,
                    index,
                    partitions: bucket_meta.partition_count(),
                })
            }
            CatalogDrop::Collection(id) => {
                let collection = snapshot
                    .collections
                    .get(&id)
                    .ok_or(DocumentError::UnknownCollection(id))?;
                let buckets: BTreeSet<BucketId> = collection
                    .fragments()
                    .iter()
                    .map(|fragment| fragment.bucket_id())
                    .collect();
                Ok(Self::Buckets(buckets.into_iter().collect()))
            }
            CatalogDrop::Bucket(id) => Ok(Self::Buckets(vec![id])),
            CatalogDrop::Keyspace(id) => {
                let buckets = snapshot
                    .bucket_keyspaces
                    .iter()
                    .filter(|(_, keyspace_id)| **keyspace_id == id)
                    .map(|(bucket_id, _)| *bucket_id)
                    .collect();
                Ok(Self::Buckets(buckets))
            }
        }
    }

    fn ensure_empty<B: StorageBackend>(&self, backend: &B) -> Result<(), DocumentError> {
        match self {
            Self::Index {
                bucket,
                index,
                partitions,
            } => {
                for partition in 0..*partitions {
                    let prefix = encode_index_prefix(*bucket, PartitionId::new(partition), *index);
                    if prefix_has_entries(backend, &prefix)? {
                        return Err(DocumentError::TargetNotEmpty(format!(
                            "index {index} in bucket {bucket}"
                        )));
                    }
                }
            }
            Self::Buckets(buckets) => {
                for bucket in buckets {
                    if prefix_has_entries(backend, &encode_bucket_prefix(*bucket))? {
                        return Err(DocumentError::TargetNotEmpty(format!("bucket {bucket}")));
                    }
                }
            }
        }

        Ok(())
    }

    fn purge<B: StorageBackend>(&self, backend: &B) -> Result<(), DocumentError> {
        match self {
            Self::Index {
                bucket,
                index,
                partitions,
            } => {
                for partition in 0..*partitions {
                    let prefix = encode_index_prefix(*bucket, PartitionId::new(partition), *index);
                    purge_prefix(backend, &prefix)?;
                }
            }
            Self::Buckets(buckets) => {
                for bucket in buckets {
                    purge_prefix(backend, &encode_bucket_prefix(*bucket))?;
                }
            }
        }

        Ok(())
    }
}

fn prefix_has_entries<B: StorageBackend>(
    backend: &B,
    prefix: &[u8],
) -> Result<bool, DocumentError> {
    let entries = backend.snapshot()?.scan(
        &KeyRange::prefix(prefix),
        ScanOptions {
            limit: Some(1),
            reverse: false,
        },
    )?;

    Ok(!entries.is_empty())
}

fn purge_prefix<B: StorageBackend>(backend: &B, prefix: &[u8]) -> Result<(), DocumentError> {
    loop {
        let entries = backend.snapshot()?.scan(
            &KeyRange::prefix(prefix),
            ScanOptions {
                limit: Some(PURGE_BATCH_ENTRIES),
                reverse: false,
            },
        )?;
        if entries.is_empty() {
            return Ok(());
        }
        let mut transaction = backend.begin(TxnOptions::default())?;
        for (key, _) in &entries {
            transaction.delete(key);
        }
        transaction.commit()?;
    }
}

fn encode_idempotency(hash: [u8; 32], commit_ts: CommitTs) -> Vec<u8> {
    let mut value = Vec::with_capacity(IDEMPOTENCY_RECORD_LEN);
    value.push(IDEMPOTENCY_RECORD_VERSION);
    value.extend_from_slice(&hash);
    value.extend_from_slice(&commit_ts.get().to_le_bytes());
    value
}

fn decode_idempotency(value: &[u8]) -> Result<([u8; 32], CommitTs), DocumentError> {
    if value.len() != IDEMPOTENCY_RECORD_LEN || value[0] != IDEMPOTENCY_RECORD_VERSION {
        return Err(DocumentError::InvalidIdempotencyRecord);
    }
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(&value[1..33]);
    let commit_ts = u64::from_le_bytes(value[33..41].try_into().expect("eight bytes"));

    Ok((hash, CommitTs::new(commit_ts)))
}

struct Target {
    key: Vec<u8>,
    schema: RecordSchema,
    data: RecordData,
    if_match: Option<CommitTs>,
    indexes: Vec<IndexDefinition>,
    bucket_id: BucketId,
    fragment_id: FragmentId,
    subkey: Vec<u8>,
}

/// Appends one replication log entry for a put into the same transaction as
/// the data write.
#[allow(clippy::too_many_arguments)]
fn capture_replication_put(
    path: &mut LocalWritePath<impl StorageBackend>,
    commit_ts: CommitTs,
    sequence: u16,
    bucket_id: BucketId,
    partition: PartitionId,
    fragment_id: FragmentId,
    document_key: &[u8],
    subkey: &[u8],
    schema: &RecordSchema,
    data: &RecordData,
    ttl_seconds: Option<u64>,
    collection_id: u64,
) -> Result<(), DocumentError> {
    let entry = ReplicationEntry {
        commit_ts: commit_ts.get(),
        sequence: u32::from(sequence),
        bucket_id: bucket_id.get(),
        partition: partition.get(),
        fragment_id: fragment_id.get(),
        document_key: document_key.to_vec(),
        subkey: subkey.to_vec(),
        deleted: false,
        schema_id: schema.id().get(),
        schema_version: schema.version().get(),
        payload: encode_fields(schema, data)?,
        ttl_seconds: ttl_seconds.unwrap_or(0),
        collection_id,
        catalog: false,
        lease: false,
    };
    path.put_raw(
        &replication_log_key(commit_ts.get(), sequence),
        entry.encode_to_vec(),
    );

    Ok(())
}

/// Appends one replication log entry for a delete into the same transaction
/// as the data removal.
#[allow(clippy::too_many_arguments)]
fn capture_replication_delete(
    path: &mut LocalWritePath<impl StorageBackend>,
    commit_ts: CommitTs,
    sequence: u16,
    bucket_id: BucketId,
    partition: PartitionId,
    fragment_id: FragmentId,
    document_key: &[u8],
    subkey: &[u8],
    collection_id: u64,
) {
    let entry = ReplicationEntry {
        commit_ts: commit_ts.get(),
        sequence: u32::from(sequence),
        bucket_id: bucket_id.get(),
        partition: partition.get(),
        fragment_id: fragment_id.get(),
        document_key: document_key.to_vec(),
        subkey: subkey.to_vec(),
        deleted: true,
        schema_id: 0,
        schema_version: 0,
        payload: Vec::new(),
        ttl_seconds: 0,
        collection_id,
        catalog: false,
        lease: false,
    };
    path.put_raw(
        &replication_log_key(commit_ts.get(), sequence),
        entry.encode_to_vec(),
    );
}

/// Builds the replication entry carrying the current catalog snapshot.
fn catalog_snapshot_entry(
    store: &DocumentStore<impl StorageBackend>,
) -> Result<ReplicationEntry, DocumentError> {
    let entries = recolith_catalog::encode_catalog_entries(&store.catalog())?;
    let (keys, values): (Vec<Vec<u8>>, Vec<Vec<u8>>) = entries.into_iter().unzip();
    let generation = store.catalog().generation();
    let data = recolith_protocol::messages::CatalogSnapshotData {
        generation: generation.get(),
        keys,
        values,
    };

    Ok(ReplicationEntry {
        commit_ts: 0,
        sequence: 0,
        bucket_id: 0,
        partition: 0,
        fragment_id: 0,
        document_key: Vec::new(),
        subkey: Vec::new(),
        deleted: false,
        schema_id: 0,
        schema_version: 0,
        payload: data.encode_to_vec(),
        ttl_seconds: 0,
        collection_id: 0,
        catalog: true,
        lease: false,
    })
}

/// Persists one leader lease record and its replication log entry in the
/// same transaction, so followers install the lease from the log instead of
/// reading a record that only exists on the leader's backend. The entry
/// payload carries the leader's view of every follower's applied cursor so
/// promoting candidates can enforce leader completeness.
pub(crate) fn capture_replication_lease(
    store: &DocumentStore<impl StorageBackend>,
    bucket_id: BucketId,
    backend_id: u64,
    expiry_micros: u64,
) -> Result<CommitTs, DocumentError> {
    let heartbeat = recolith_protocol::messages::LeaseHeartbeat {
        backend_id,
        expiry_micros,
        cursors: store
            .replication_follower_cursors()
            .into_iter()
            .map(
                |(follower, commit_ts, sequence)| recolith_protocol::messages::FollowerCursor {
                    backend_id: follower,
                    commit_ts,
                    sequence: u32::from(sequence),
                },
            )
            .collect(),
    };
    let commit_ts = store.clock.reserve(store.backend.as_ref())?;
    let entry = ReplicationEntry {
        commit_ts: commit_ts.get(),
        sequence: 0,
        bucket_id: bucket_id.get(),
        partition: 0,
        fragment_id: 0,
        document_key: Vec::new(),
        subkey: Vec::new(),
        deleted: false,
        schema_id: 0,
        schema_version: 0,
        payload: heartbeat.encode_to_vec(),
        ttl_seconds: 0,
        collection_id: 0,
        catalog: false,
        lease: true,
    };
    let mut transaction = store.backend.begin(TxnOptions::default())?;
    transaction.put(
        &lease_record_key(bucket_id),
        lease_record_value(backend_id, expiry_micros),
    );
    transaction.put(
        &replication_log_key(commit_ts.get(), 0),
        entry.encode_to_vec(),
    );
    transaction.commit()?;
    store.notify_push_waiters();

    Ok(commit_ts)
}

/// Encodes the 16-byte lease record value (backend id and expiry micros).
fn lease_record_value(backend_id: u64, expiry_micros: u64) -> Vec<u8> {
    backend_id
        .to_be_bytes()
        .iter()
        .chain(expiry_micros.to_be_bytes().iter())
        .copied()
        .collect()
}

/// Builds lease replication entries for every persisted lease record.
///
/// Seed responses carry them so a freshly seeded follower does not act on a
/// stale or missing lease while waiting for the next heartbeat entry.
pub(crate) fn lease_replication_entries(
    store: &DocumentStore<impl StorageBackend>,
) -> Result<Vec<ReplicationEntry>, DocumentError> {
    let storage = store.backend.snapshot()?;
    let end = KeyRange::prefix(LEASE_PREFIX).end_bound().clone();
    let records = storage.scan(
        &KeyRange::new(Bound::Included(LEASE_PREFIX.to_vec()), end),
        ScanOptions {
            limit: None,
            reverse: false,
        },
    )?;

    Ok(records
        .into_iter()
        .filter(|(key, value)| key.len() == LEASE_PREFIX.len() + 8 && value.len() == 16)
        .map(|(key, value)| ReplicationEntry {
            commit_ts: 0,
            sequence: 0,
            bucket_id: u64::from_be_bytes(
                key[LEASE_PREFIX.len()..].try_into().expect("eight bytes"),
            ),
            partition: 0,
            fragment_id: 0,
            document_key: Vec::new(),
            subkey: Vec::new(),
            deleted: false,
            schema_id: 0,
            schema_version: 0,
            payload: value,
            ttl_seconds: 0,
            collection_id: 0,
            catalog: false,
            lease: true,
        })
        .collect())
}

/// Appends a catalog snapshot replication entry in its own transaction.
///
/// Called after a catalog change commits while the DDL and write gates are
/// still held, so the log entry orders correctly against data entries.
fn capture_replication_catalog(
    store: &DocumentStore<impl StorageBackend>,
) -> Result<(), DocumentError> {
    let entry = catalog_snapshot_entry(store)?;
    let commit_ts = store.clock.reserve(store.backend.as_ref())?;
    let entry = ReplicationEntry {
        commit_ts: commit_ts.get(),
        ..entry
    };
    let mut transaction = store.backend.begin(TxnOptions::default())?;
    transaction.put(
        &replication_log_key(commit_ts.get(), 0),
        entry.encode_to_vec(),
    );
    transaction.commit()?;
    store.notify_push_waiters();

    Ok(())
}

/// Decodes a replication log key back into its `(commit timestamp, sequence)`
/// position.
fn replication_log_position(key: &[u8]) -> (u64, u16) {
    let suffix = &key[REPLICATION_LOG_PREFIX.len()..];
    (
        u64::from_be_bytes(suffix[..8].try_into().expect("eight bytes")),
        u16::from_be_bytes(suffix[8..10].try_into().expect("two bytes")),
    )
}

fn load_replication_cursors(
    backend: &impl StorageBackend,
) -> Result<BTreeMap<u64, (u64, u16)>, DocumentError> {
    let storage = backend.snapshot()?;
    let end = KeyRange::prefix(REPLICATION_FOLLOWER_PREFIX)
        .end_bound()
        .clone();
    let entries = storage.scan(
        &KeyRange::new(Bound::Included(REPLICATION_FOLLOWER_PREFIX.to_vec()), end),
        ScanOptions {
            limit: None,
            reverse: false,
        },
    )?;
    let mut cursors = BTreeMap::new();
    for (key, value) in entries {
        let Some(suffix) = key.strip_prefix(REPLICATION_FOLLOWER_PREFIX) else {
            continue;
        };
        if suffix.len() != 8 || value.len() != 10 {
            continue;
        }
        let backend_id = u64::from_be_bytes(suffix.try_into().expect("eight bytes"));
        let commit_ts = u64::from_be_bytes(value[..8].try_into().expect("eight bytes"));
        let sequence = u16::from_be_bytes(value[8..10].try_into().expect("two bytes"));
        cursors.insert(backend_id, (commit_ts, sequence));
    }

    Ok(cursors)
}

fn min_replication_cursor(cursors: &BTreeMap<u64, (u64, u16)>) -> Option<(u64, u16)> {
    cursors.values().copied().min()
}

fn persist_replication_follower_cursor(
    backend: &impl StorageBackend,
    follower_backend_id: u64,
    commit_ts: u64,
    sequence: u16,
) -> Result<(), DocumentError> {
    let mut key = Vec::with_capacity(REPLICATION_FOLLOWER_PREFIX.len() + 8);
    key.extend_from_slice(REPLICATION_FOLLOWER_PREFIX);
    key.extend_from_slice(&follower_backend_id.to_be_bytes());
    let value: Vec<u8> = commit_ts
        .to_be_bytes()
        .iter()
        .chain(sequence.to_be_bytes().iter())
        .copied()
        .collect();
    let mut transaction = backend.begin(TxnOptions::default())?;
    transaction.put(&key, value);
    transaction.commit()?;

    Ok(())
}

fn persist_compaction_point(
    backend: &impl StorageBackend,
    commit_ts: u64,
    sequence: u16,
) -> Result<(), DocumentError> {
    let value: Vec<u8> = commit_ts
        .to_be_bytes()
        .iter()
        .chain(sequence.to_be_bytes().iter())
        .copied()
        .collect();
    let mut transaction = backend.begin(TxnOptions::default())?;
    transaction.put(REPLICATION_COMPACTED_KEY, value);
    transaction.commit()?;

    Ok(())
}

fn load_compaction_point(
    backend: &impl StorageBackend,
) -> Result<Option<(u64, u16)>, DocumentError> {
    let storage = backend.snapshot()?;
    let Some(value) = storage.get(REPLICATION_COMPACTED_KEY)? else {
        return Ok(None);
    };
    if value.len() != 10 {
        return Ok(None);
    }

    Ok(Some((
        u64::from_be_bytes(value[..8].try_into().expect("eight bytes")),
        u16::from_be_bytes(value[8..].try_into().expect("two bytes")),
    )))
}

fn current_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
        })
}

fn ttl_expiry(now_micros: u64, ttl_seconds: u64) -> Result<u64, DocumentError> {
    let ttl_micros = ttl_seconds
        .checked_mul(1_000_000)
        .ok_or_else(|| DocumentError::InvalidRequest("ttl_seconds is too large".to_owned()))?;

    now_micros
        .checked_add(ttl_micros)
        .ok_or_else(|| DocumentError::InvalidRequest("ttl_seconds is too large".to_owned()))
}

fn read_ttl<B: StorageBackend>(
    path: &mut LocalWritePath<B>,
    collection: CollectionId,
    partition: PartitionId,
    document_key: &[u8],
) -> Result<Option<u64>, DocumentError> {
    let key = encode_ttl_key(collection, partition, document_key);
    let Some(value) = path.get_raw(&key)? else {
        return Ok(None);
    };

    decode_ttl_value(&value).map(Some).ok_or_else(|| {
        DocumentError::Storage(StorageError::InvalidValue(
            "malformed document expiry record".to_owned(),
        ))
    })
}

fn clear_ttl<B: StorageBackend>(
    path: &mut LocalWritePath<B>,
    collection: CollectionId,
    partition: PartitionId,
    document_key: &[u8],
) -> Result<Option<u64>, DocumentError> {
    let expiry = read_ttl(path, collection, partition, document_key)?;
    if let Some(expiry) = expiry {
        path.delete_raw(&encode_ttl_index_key(
            expiry,
            collection,
            partition,
            document_key,
        ));
    }
    path.delete_raw(&encode_ttl_key(collection, partition, document_key));

    Ok(expiry)
}

fn apply_ttl<B: StorageBackend>(
    path: &mut LocalWritePath<B>,
    collection: CollectionId,
    partition: PartitionId,
    document_key: &[u8],
    ttl_seconds: Option<u64>,
    now_micros: u64,
) -> Result<(), DocumentError> {
    let Some(ttl_seconds) = ttl_seconds else {
        return Ok(());
    };
    let _ = clear_ttl(path, collection, partition, document_key)?;
    if ttl_seconds == 0 {
        return Ok(());
    }
    let expires_at = ttl_expiry(now_micros, ttl_seconds)?;
    path.put_raw(
        &encode_ttl_key(collection, partition, document_key),
        encode_ttl_value(expires_at).to_vec(),
    );
    path.put_raw(
        &encode_ttl_index_key(expires_at, collection, partition, document_key),
        Vec::new(),
    );

    Ok(())
}

fn counter_i128(value: &Value) -> Result<i128, DocumentError> {
    match value {
        Value::I64(value) => Ok(i128::from(*value)),
        Value::U64(value) => Ok(i128::from(*value)),
        _ => Err(DocumentError::InvalidRequest(
            "counter field is not an i64 or u64".to_owned(),
        )),
    }
}

fn counter_value(ty: &recolith_schema::Type, value: i128) -> Result<Value, DocumentError> {
    match ty {
        recolith_schema::Type::I64 => {
            let value = i64::try_from(value)
                .map_err(|_| DocumentError::InvalidRequest("counter overflows i64".to_owned()))?;
            Ok(Value::I64(value))
        }
        recolith_schema::Type::U64 => {
            let value = u64::try_from(value).map_err(|_| {
                DocumentError::InvalidRequest("counter value out of u64 range".to_owned())
            })?;
            Ok(Value::U64(value))
        }
        _ => Err(DocumentError::InvalidRequest(
            "counter field is not an i64 or u64".to_owned(),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn enforce_unique_reservations<B: StorageBackend>(
    path: &mut LocalWritePath<B>,
    schema: &RecordSchema,
    collection_id: CollectionId,
    partition: PartitionId,
    document_key: &[u8],
    old: Option<&RecordData>,
    new: &RecordData,
    now_micros: u64,
) -> Result<(), DocumentError> {
    for field in schema.fields() {
        if !field.unique() {
            continue;
        }
        let old_value = old.and_then(|data| data.get(field.id()));
        let new_value = new.get(field.id());
        let old_normalized = match old_value {
            Some(value) => Some(normalized_unique_value(value)?),
            None => None,
        }
        .filter(|normalized| !normalized.is_empty());
        let new_normalized = match new_value {
            Some(value) => Some(normalized_unique_value(value)?),
            None => None,
        }
        .filter(|normalized| !normalized.is_empty());
        if old_normalized == new_normalized {
            continue;
        }
        if let Some(value) = new_value {
            let key = reservation_key(schema.id(), field.id(), value)?;
            let Some(record) = path
                .get_raw(&key)?
                .and_then(|value| decode_reservation_record(&value))
            else {
                return Err(DocumentError::UniqueReservationRequired {
                    field: field.name().to_owned(),
                });
            };
            let live = record.state == RESERVATION_STATE_COMMITTED
                || (record.state == RESERVATION_STATE_RESERVED
                    && (record.expires_at_micros == 0 || record.expires_at_micros > now_micros));
            if !owner_matches(&record.owner, collection_id, partition, document_key) || !live {
                return Err(DocumentError::UniqueReservationRequired {
                    field: field.name().to_owned(),
                });
            }
        }
        if let Some(value) = old_value {
            let key = reservation_key(schema.id(), field.id(), value)?;
            if let Some(record) = path
                .get_raw(&key)?
                .and_then(|value| decode_reservation_record(&value))
                && owner_matches(&record.owner, collection_id, partition, document_key)
            {
                path.delete_raw(&key);
            }
        }
    }

    Ok(())
}

/// Result of one reservation reconciliation pass.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReconcileStats {
    /// Reservations examined.
    pub checked: u64,
    /// Pending claims confirmed because the owner document holds the value.
    pub confirmed: u64,
    /// Orphaned reservations released.
    pub released: u64,
    /// Reservations left untouched.
    pub unchanged: u64,
}

fn decode_reservation_entry(
    key: &[u8],
    value: &[u8],
) -> Option<(SchemaId, FieldId, Vec<u8>, ReservationRecord)> {
    let rest = key.strip_prefix(RESERVATION_PREFIX)?;
    if rest.len() < 12 {
        return None;
    }
    let schema_id = SchemaId::new(u64::from_be_bytes(
        rest[..8].try_into().expect("eight bytes"),
    ));
    let field_id = FieldId::new(u32::from_be_bytes(
        rest[8..12].try_into().expect("four bytes"),
    ));
    let normalized = rest[12..].to_vec();
    let record = decode_reservation_record(value)?;

    Some((schema_id, field_id, normalized, record))
}

/// Returns whether the owner document holds the reserved value.
///
/// `None` means the check is undeterminable (many fragment or decode
/// failure) and the caller must leave the reservation alone.
#[allow(clippy::too_many_arguments)]
fn owner_document_holds_value<S: Snapshot>(
    snapshot: &S,
    catalog: &CatalogSnapshot,
    schema_id: SchemaId,
    field_id: FieldId,
    collection_id: CollectionId,
    partition: PartitionId,
    document_key: &[u8],
    normalized: &[u8],
) -> Option<bool> {
    let collection = catalog.collections.get(&collection_id)?;
    let mut target: Option<(FragmentId, BucketId, RecordSchema, FragmentCardinality)> = None;
    for fragment in collection.fragments() {
        let bucket = catalog.buckets.get(&fragment.bucket_id())?;
        if bucket.schema_id() != schema_id {
            continue;
        }
        let schema = catalog
            .schemas
            .schemas
            .get(&(bucket.schema_id(), bucket.schema_version()))?;
        let Some(field) = schema.field(field_id) else {
            continue;
        };
        if field.unique() {
            target = Some((
                fragment.id(),
                bucket.id(),
                schema.clone(),
                fragment.cardinality(),
            ));
            break;
        }
    }
    let (fragment_id, bucket_id, schema, cardinality) = target?;
    if cardinality != FragmentCardinality::One {
        // Many-fragment unique fields are not reconcilable in v1.
        return None;
    }
    let key = encode_record_key(bucket_id, partition, document_key, fragment_id, &[]);
    let Some(frame) = snapshot.get(&key).ok()? else {
        // The owner document does not exist.
        return Some(false);
    };
    let record = decode_record(&frame).ok()?;
    let record_schema = if record.header().schema_id() == schema.id()
        && record.header().schema_version() == schema.version()
    {
        schema.clone()
    } else {
        catalog
            .schemas
            .schemas
            .get(&(schema.id(), record.header().schema_version()))
            .cloned()?
    };
    let data = decode_fields(&record_schema, record.payload()).ok()?;
    let Some(value) = data.get(field_id) else {
        return Some(false);
    };
    let doc_normalized = normalized_unique_value(value).ok()?;

    Some(doc_normalized == normalized)
}

/// One directly read bucket record.
#[derive(Clone, Debug)]
pub struct BucketRecordData {
    schema_id: SchemaId,
    schema_version: SchemaVersion,
    commit_ts: CommitTs,
    data: RecordData,
}

impl BucketRecordData {
    /// Returns the record schema identifier.
    #[must_use]
    pub const fn schema_id(&self) -> SchemaId {
        self.schema_id
    }

    /// Returns the record schema version.
    #[must_use]
    pub const fn schema_version(&self) -> SchemaVersion {
        self.schema_version
    }

    /// Returns the record commit timestamp.
    #[must_use]
    pub const fn commit_ts(&self) -> CommitTs {
        self.commit_ts
    }

    /// Returns the decoded fields.
    #[must_use]
    pub const fn data(&self) -> &RecordData {
        &self.data
    }
}

fn bucket_with_schema(
    snapshot: &CatalogSnapshot,
    bucket_id: BucketId,
) -> Result<(&Bucket, &RecordSchema), DocumentError> {
    let bucket = snapshot
        .buckets
        .get(&bucket_id)
        .ok_or(DocumentError::MissingMetadata("bucket"))?;
    let schema = snapshot
        .schemas
        .schemas
        .get(&(bucket.schema_id(), bucket.schema_version()))
        .ok_or(DocumentError::MissingMetadata("schema"))?;

    Ok((bucket, schema))
}

fn validate_bucket_partition(bucket: &Bucket, partition: PartitionId) -> Result<(), DocumentError> {
    if partition.get() >= bucket.partition_count() {
        return Err(partition_error(partition, bucket));
    }

    Ok(())
}

fn placement_rejected(bucket: BucketId, backend: BackendId, local: BackendId) -> DocumentError {
    DocumentError::PlacementRejected {
        bucket,
        backend,
        local,
    }
}

fn check_bucket_placement(
    snapshot: &CatalogSnapshot,
    bucket_id: BucketId,
    local_backend: BackendId,
) -> Result<(), DocumentError> {
    // A replica set takes precedence: only the leader accepts writes.
    if let Some(replica_set) = snapshot.replica_sets.get(&bucket_id) {
        let leader = replica_set.leader();
        if leader != local_backend {
            return Err(placement_rejected(bucket_id, leader, local_backend));
        }

        return Ok(());
    }
    if let Some(placement) = snapshot.placements.get(&bucket_id)
        && placement.backend_id() != local_backend
    {
        return Err(placement_rejected(
            bucket_id,
            placement.backend_id(),
            local_backend,
        ));
    }

    Ok(())
}

fn partition_error(partition: PartitionId, bucket: &Bucket) -> DocumentError {
    DocumentError::InvalidRequest(format!(
        "partition {} is outside bucket {} with {} partitions",
        partition,
        bucket.id(),
        bucket.partition_count()
    ))
}

fn policy_rejected(bucket: &Bucket) -> DocumentError {
    DocumentError::InvalidRequest(format!(
        "bucket {} is strict; use the document API",
        bucket.name()
    ))
}

/// Returns the fragment cardinality for collection-owned buckets, `None` for
/// standalone buckets, and an error when an owned bucket does not contain the
/// requested fragment.
fn bucket_fragment_cardinality(
    snapshot: &CatalogSnapshot,
    bucket: &Bucket,
    fragment_id: FragmentId,
) -> Result<Option<FragmentCardinality>, DocumentError> {
    for collection in snapshot.collections.values() {
        let on_bucket: Vec<&Fragment> = collection
            .fragments()
            .iter()
            .filter(|fragment| fragment.bucket_id() == bucket.id())
            .collect();
        if on_bucket.is_empty() {
            continue;
        }
        let Some(fragment) = on_bucket
            .iter()
            .find(|fragment| fragment.id() == fragment_id)
        else {
            return Err(DocumentError::UnknownFragment(fragment_id));
        };

        return Ok(Some(fragment.cardinality()));
    }

    Ok(None)
}

/// Returns the collection that owns a bucket, if any.
fn collection_for_bucket(snapshot: &CatalogSnapshot, bucket_id: BucketId) -> Option<CollectionId> {
    snapshot.collections.values().find_map(|collection| {
        collection
            .fragments()
            .iter()
            .find(|fragment| fragment.bucket_id() == bucket_id)
            .map(|_| collection.id())
    })
}

/// Returns the schema used to decode a record: the bound schema for managed
/// buckets, or an all-optional variant for raw buckets whose writes skipped
/// required-field validation.
fn decode_schema_for_policy(schema: &RecordSchema, policy: BucketPolicy) -> RecordSchema {
    if policy == BucketPolicy::Managed {
        schema.clone()
    } else {
        schema_all_optional(schema)
    }
}

/// Clones a schema with every field marked optional.
///
/// Raw bucket writes skip required-field validation but keep the bound
/// schema's field IDs and types for framing.
fn schema_all_optional(schema: &RecordSchema) -> RecordSchema {
    let fields = schema
        .fields()
        .iter()
        .map(|field| Field::new(field.id(), field.name(), field.ty().clone(), true))
        .collect();
    RecordSchema::new(schema.id(), schema.version(), schema.name(), fields)
}

pub(crate) fn normalized_unique_value(value: &Value) -> Result<Vec<u8>, DocumentError> {
    match value {
        Value::String(text) => Ok(text.trim().to_lowercase().into_bytes()),
        other => encode_index_value(other)
            .map(|encoded| encoded[1..].to_vec())
            .map_err(Into::into),
    }
}

fn reservation_key(
    schema_id: SchemaId,
    field_id: FieldId,
    value: &Value,
) -> Result<Vec<u8>, DocumentError> {
    let mut key = Vec::new();
    key.extend_from_slice(RESERVATION_PREFIX);
    key.extend_from_slice(&schema_id.get().to_be_bytes());
    key.extend_from_slice(&field_id.get().to_be_bytes());
    key.extend_from_slice(&normalized_unique_value(value)?);

    Ok(key)
}

struct ReservationOwner {
    collection: CollectionId,
    partition: PartitionId,
    document_key: Vec<u8>,
}

struct ReservationRecord {
    state: u8,
    expires_at_micros: u64,
    owner: ReservationOwner,
}

fn encode_reservation_record(record: &ReservationRecord) -> Vec<u8> {
    let mut value = Vec::new();
    value.push(RESERVATION_RECORD_VERSION);
    value.push(record.state);
    value.extend_from_slice(&record.expires_at_micros.to_be_bytes());
    value.extend_from_slice(&record.owner.collection.get().to_be_bytes());
    value.extend_from_slice(&record.owner.partition.get().to_be_bytes());
    value.extend_from_slice(&(record.owner.document_key.len() as u32).to_be_bytes());
    value.extend_from_slice(&record.owner.document_key);

    value
}

fn decode_reservation_record(value: &[u8]) -> Option<ReservationRecord> {
    if value.first() != Some(&RESERVATION_RECORD_VERSION) || value.len() < 22 {
        return None;
    }
    let state = value[1];
    let expires_at_micros = u64::from_be_bytes(value[2..10].try_into().expect("eight bytes"));
    let collection = CollectionId::new(u64::from_be_bytes(
        value[10..18].try_into().expect("eight bytes"),
    ));
    let partition = PartitionId::new(u32::from_be_bytes(
        value[18..22].try_into().expect("four bytes"),
    ));
    let owner_len = u32::from_be_bytes(value[22..26].try_into().expect("four bytes")) as usize;
    let document_key = value.get(26..26 + owner_len)?.to_vec();
    if state != RESERVATION_STATE_RESERVED && state != RESERVATION_STATE_COMMITTED {
        return None;
    }

    Some(ReservationRecord {
        state,
        expires_at_micros,
        owner: ReservationOwner {
            collection,
            partition,
            document_key,
        },
    })
}

fn owner_matches(
    owner: &ReservationOwner,
    collection: CollectionId,
    partition: PartitionId,
    document_key: &[u8],
) -> bool {
    owner.collection == collection
        && owner.partition == partition
        && owner.document_key == document_key
}

fn encoded_index_values(
    index: &IndexDefinition,
    data: &RecordData,
) -> Result<Option<Vec<u8>>, DocumentError> {
    let mut output = Vec::new();
    for field in index.fields() {
        let Some(value) = data.get(*field) else {
            return Ok(None);
        };
        output.extend_from_slice(&encode_index_value(value)?);
    }

    Ok(Some(output))
}

impl<B: StorageBackend> fmt::Debug for DocumentStore<B> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DocumentStore")
    }
}
