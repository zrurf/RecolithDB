//! Server composition root, in-process document services, and TCP sessions.
#![forbid(unsafe_code)]

pub mod backup;
pub mod bootstrap;
pub mod config;
pub mod document;
pub mod lease;
pub mod metrics;
pub mod migration;
pub mod net;
pub mod observability;
pub mod offline_migration;
mod query_cursor;
pub mod reaper;
pub mod replication;
pub mod workflow;

pub use backup::{BackupError, BackupStats, backup, backup_snapshot, restore, verify};
pub use bootstrap::{BootstrapError, load_bootstrap, parse_bootstrap};
pub use config::{
    AuthSettings, BackupSettings, CatalogSettings, Config, ConfigError, ObservabilitySettings,
    PlacementSettings, ReplicationMode, ServerSettings, StorageSettings, TlsSettings, TtlSettings,
    WorkflowExecution, WorkflowSettings,
};
pub use document::{
    BucketRecordData, CounterChange, DocumentError, DocumentStore, DocumentWrite,
    FollowerCursorView, FragmentWriteRequest, Idempotency, LeaderResolution, ReconcileStats,
    ReplicationApplyStats, TtlSweep,
};
pub use lease::{run_lease_heartbeat, run_lease_monitor};
pub use metrics::{MetricsSnapshot, ServerMetrics};
pub use migration::{
    FieldMapping, MigrationConversion, MigrationError, MigrationSource, SchemaMigration,
    migrate_record,
};
pub use net::{SERVER_VERSION, ServerConfig, TlsServerConfig, serve, serve_with_shutdown};
pub use offline_migration::{
    DEFAULT_MIGRATION_BATCH, MigrationBatch, MigrationStats, OfflineMigration,
    OfflineMigrationError, migration_in_progress,
};
pub use reaper::{run_auto_backups, run_ttl_reaper};
pub use replication::{replication_backoff_ms, run_push_leader, run_replication_follower};
pub use workflow::{MAX_WORKFLOW_ID_LEN, MAX_WORKFLOW_STEPS, WorkflowError};
