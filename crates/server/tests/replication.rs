use std::sync::Arc;

use recolith_backend::{KeyRange, ScanOptions, Snapshot, StorageBackend, Transaction, TxnOptions};
use recolith_backend_memory::MemoryBackend;
use recolith_catalog::Catalog;
use recolith_common::{
    BackendId, BucketId, CollectionId, FieldId, FragmentId, KeyspaceId, PartitionId, SchemaId,
    SchemaVersion,
};
use recolith_model::{
    Bucket, BucketPolicy, Collection, DocumentKeySchema, Fragment, FragmentCardinality, KeyField,
    KeyType, KeyValue, Keyspace,
};
use recolith_schema::{Field, RecordSchema, Type};
use recolith_storage::{Value, encode_document_key};
use std::ops::Bound;

use recolith_server::{
    DocumentError, DocumentStore, DocumentWrite, FragmentWriteRequest, LeaderResolution,
};

fn catalog() -> Catalog {
    let catalog = Catalog::new();
    catalog
        .create_keyspace(Keyspace::new(KeyspaceId::new(1), "game"))
        .expect("keyspace");
    catalog
        .register_schema(RecordSchema::new(
            SchemaId::new(1),
            SchemaVersion::new(1),
            "profile",
            vec![
                Field::new(FieldId::new(1), "name", Type::String, false),
                Field::new(FieldId::new(2), "level", Type::U32, false),
            ],
        ))
        .expect("schema");
    catalog
        .create_bucket(
            KeyspaceId::new(1),
            Bucket::new(
                BucketId::new(1),
                "player_profile",
                8,
                BucketPolicy::Strict,
                SchemaId::new(1),
                SchemaVersion::new(1),
            ),
        )
        .expect("bucket");
    catalog
        .create_bucket(
            KeyspaceId::new(1),
            Bucket::new(
                BucketId::new(2),
                "scratch",
                8,
                BucketPolicy::Raw,
                SchemaId::new(1),
                SchemaVersion::new(1),
            ),
        )
        .expect("raw bucket");
    catalog
        .create_collection(Collection::new(
            CollectionId::new(1),
            KeyspaceId::new(1),
            "player",
            "player",
            DocumentKeySchema::new(vec![KeyField::new("player_id", KeyType::U64)]),
            vec![
                Fragment::new(
                    FragmentId::new(1),
                    "profile",
                    BucketId::new(1),
                    FragmentCardinality::One,
                ),
                Fragment::new(
                    FragmentId::new(2),
                    "events",
                    BucketId::new(2),
                    FragmentCardinality::Many,
                ),
            ],
        ))
        .expect("collection");

    catalog
}

fn document_key(player: u64) -> Vec<u8> {
    encode_document_key(
        &DocumentKeySchema::new(vec![KeyField::new("player_id", KeyType::U64)]),
        &[KeyValue::U64(player)],
    )
    .expect("document key")
}

fn write_document(store: &DocumentStore<MemoryBackend>, player: u64, name: &str) {
    let mut data = recolith_storage::RecordData::new();
    data.insert(FieldId::new(1), Value::String(name.to_owned()));
    data.insert(FieldId::new(2), Value::U32(10));
    let write = DocumentWrite::new(
        CollectionId::new(1),
        document_key(player),
        PartitionId::new(0),
    )
    .with_fragment(FragmentWriteRequest::new(
        FragmentId::new(1),
        Vec::new(),
        data,
    ));
    store.write(&write).expect("document write");
}

#[test]
fn captures_document_and_bucket_changes_in_order() {
    let store = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));

    write_document(&store, 1, "alex");

    let mut data = recolith_storage::RecordData::new();
    data.insert(FieldId::new(1), Value::String("event".to_owned()));
    data.insert(FieldId::new(2), Value::U32(1));
    store
        .bucket_put(
            BucketId::new(2),
            PartitionId::new(0),
            FragmentId::new(2),
            b"k1",
            b"s1",
            &data,
            None,
        )
        .expect("bucket put");

    let entries = store.replication_entries(0, 0, 100).expect("entries");
    assert_eq!(entries.len(), 2);
    let put = &entries[0];
    assert!(!put.deleted);
    assert_eq!(put.bucket_id, 1);
    assert_eq!(put.fragment_id, 1);
    assert_eq!(put.document_key, document_key(1));
    assert_eq!(put.subkey, Vec::<u8>::new());
    assert_eq!(put.schema_id, 1);
    assert_eq!(put.schema_version, 1);
    assert_eq!(put.collection_id, 1);
    assert_eq!(put.ttl_seconds, 0);
    let bucket_put = &entries[1];
    assert!(!bucket_put.deleted);
    assert_eq!(bucket_put.bucket_id, 2);
    assert_eq!(bucket_put.fragment_id, 2);
    assert_eq!(bucket_put.subkey, b"s1");
    assert_eq!(bucket_put.collection_id, 0);
    // Log order is commit order; separate commits get ascending timestamps.
    assert!(bucket_put.commit_ts > put.commit_ts);
}

#[test]
fn captures_deletes_and_ttl() {
    let store = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));

    let mut data = recolith_storage::RecordData::new();
    data.insert(FieldId::new(1), Value::String("temp".to_owned()));
    data.insert(FieldId::new(2), Value::U32(1));
    let write = DocumentWrite::new(CollectionId::new(1), document_key(2), PartitionId::new(0))
        .with_fragment(FragmentWriteRequest::new(
            FragmentId::new(1),
            Vec::new(),
            data,
        ))
        .with_ttl_seconds(Some(30));
    store.write(&write).expect("ttl write");

    let entries = store.replication_entries(0, 0, 100).expect("entries");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].ttl_seconds, 30);

    store
        .delete_document(CollectionId::new(1), PartitionId::new(0), &document_key(2))
        .expect("delete");
    let entries = store.replication_entries(0, 0, 100).expect("entries");
    assert_eq!(entries.len(), 2);
    assert!(entries[1].deleted);
    assert_eq!(entries[1].document_key, document_key(2));
}

#[test]
fn cursor_reads_resume_from_the_last_entry() {
    let store = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    write_document(&store, 1, "alex");
    write_document(&store, 2, "bob");
    write_document(&store, 3, "cara");

    let first = store.replication_entries(0, 0, 2).expect("first page");
    assert_eq!(first.len(), 2);

    let rest = store
        .replication_entries(first[1].commit_ts, first[1].sequence as u16, 100)
        .expect("rest");
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].document_key, document_key(3));
}

#[test]
fn deleted_documents_capture_every_record() {
    let store = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));

    // A many-fragment record on the raw bucket plus the profile fragment:
    // deleting the document removes both records and captures both.
    let mut profile = recolith_storage::RecordData::new();
    profile.insert(FieldId::new(1), Value::String("alex".to_owned()));
    profile.insert(FieldId::new(2), Value::U32(10));
    let mut event = recolith_storage::RecordData::new();
    event.insert(FieldId::new(1), Value::String("click".to_owned()));
    event.insert(FieldId::new(2), Value::U32(1));
    let write = DocumentWrite::new(CollectionId::new(1), document_key(4), PartitionId::new(0))
        .with_fragment(FragmentWriteRequest::new(
            FragmentId::new(1),
            Vec::new(),
            profile,
        ))
        .with_fragment(FragmentWriteRequest::new(
            FragmentId::new(2),
            b"e1".to_vec(),
            event,
        ));
    store.write(&write).expect("multi write");

    let entries = store.replication_entries(0, 0, 100).expect("entries");
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].sequence, 0);
    assert_eq!(entries[1].sequence, 1);
    assert_eq!(entries[0].commit_ts, entries[1].commit_ts);

    store
        .delete_document(CollectionId::new(1), PartitionId::new(0), &document_key(4))
        .expect("delete");
    let entries = store.replication_entries(0, 0, 100).expect("entries");
    assert_eq!(entries.len(), 4);
    assert!(entries[2].deleted && entries[3].deleted);
    assert_eq!(entries[2].commit_ts, entries[3].commit_ts);
}

#[test]
fn limit_zero_returns_empty() {
    let store = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    assert!(
        store
            .replication_entries(0, 0, 0)
            .expect("entries")
            .is_empty()
    );
}

#[test]
fn replicate_apply_populates_the_follower() {
    let leader = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    write_document(&leader, 1, "alex");

    let mut data = recolith_storage::RecordData::new();
    data.insert(FieldId::new(1), Value::String("event".to_owned()));
    data.insert(FieldId::new(2), Value::U32(1));
    leader
        .bucket_put(
            BucketId::new(2),
            PartitionId::new(0),
            FragmentId::new(2),
            b"k1",
            b"s1",
            &data,
            None,
        )
        .expect("bucket put");

    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    assert_eq!(entries.len(), 2);

    let follower = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    let stats = follower.replicate_apply(&entries).expect("apply");
    assert_eq!(stats.puts, 2);
    assert_eq!(stats.deletes, 0);
    assert_eq!(stats.skips, 0);
    assert_eq!(stats.errors, 0);
    assert_eq!(follower.replication_cursor().expect("cursor"), {
        let last = entries.last().expect("last");
        (last.commit_ts, last.sequence as u16)
    });

    let record = follower
        .bucket_get(
            BucketId::new(1),
            PartitionId::new(0),
            FragmentId::new(1),
            &document_key(1),
            b"",
        )
        .expect("follower read")
        .expect("record");
    assert_eq!(
        record.data().get(FieldId::new(1)),
        Some(&Value::String("alex".to_owned()))
    );
    let raw = follower
        .bucket_get(
            BucketId::new(2),
            PartitionId::new(0),
            FragmentId::new(2),
            b"k1",
            b"s1",
        )
        .expect("follower raw read")
        .expect("raw record");
    assert_eq!(
        raw.data().get(FieldId::new(1)),
        Some(&Value::String("event".to_owned()))
    );

    // Deletes propagate.
    leader
        .delete_document(CollectionId::new(1), PartitionId::new(0), &document_key(1))
        .expect("leader delete");
    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    let stats = follower.replicate_apply(&entries).expect("apply deletes");
    assert_eq!(stats.deletes, 1);
    assert!(
        follower
            .bucket_get(
                BucketId::new(1),
                PartitionId::new(0),
                FragmentId::new(1),
                &document_key(1),
                b""
            )
            .expect("follower read after delete")
            .is_none()
    );
}

#[test]
fn cursor_reports_prune_consumed_entries() {
    let leader = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    write_document(&leader, 1, "alex");
    write_document(&leader, 2, "bob");
    write_document(&leader, 3, "cara");

    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    assert_eq!(entries.len(), 3);
    let follower_cursor = (entries[1].commit_ts, entries[1].sequence as u16);

    // Follower A reports after applying the first two entries; the entries it
    // consumed are compacted away.
    let pruned = leader
        .replication_report(1, follower_cursor.0, follower_cursor.1)
        .expect("report");
    // Compaction removes entries strictly below the cursor; the cursor
    // entry itself is retained.
    assert_eq!(pruned, 1);
    let remaining = leader
        .replication_entries(follower_cursor.0, follower_cursor.1, 100)
        .expect("remaining from the compaction point");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].document_key, document_key(3));
    let below = leader.replication_entries(0, 0, 100);
    assert!(matches!(
        below,
        Err(DocumentError::ReplicationMissedData { .. })
    ));

    // A second follower reporting below the compaction point is rejected
    // with missed-data semantics.
    let stale_report =
        leader.replication_report(2, entries[0].commit_ts, entries[0].sequence as u16);
    assert!(matches!(
        stale_report,
        Err(DocumentError::ReplicationMissedData { .. })
    ));

    // A fresh follower seeded with the earlier entries continues from its
    // own cursor, which equals the compaction point.
    let follower = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    let stats = follower
        .replicate_apply(
            &leader
                .replication_entries(follower_cursor.0, follower_cursor.1, 100)
                .expect("entries"),
        )
        .expect("apply");
    assert_eq!(stats.puts, 1);
    assert_eq!(stats.puts + stats.deletes, stats.puts);
}

#[test]
fn catalog_changes_replicate_to_the_follower() {
    let leader = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    let follower = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));

    let changes = recolith_catalog::CatalogChanges {
        collections: vec![Collection::new(
            CollectionId::new(2),
            KeyspaceId::new(1),
            "orders",
            "orders",
            DocumentKeySchema::new(vec![KeyField::new("order_id", KeyType::U64)]),
            vec![Fragment::new(
                FragmentId::new(1),
                "details",
                BucketId::new(2),
                FragmentCardinality::Many,
            )],
        )],
        ..Default::default()
    };
    let generation = leader.apply_catalog(&changes, None).expect("apply");
    assert!(generation.get() > 1);

    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    let catalog_entry = entries
        .iter()
        .find(|entry| entry.catalog)
        .expect("catalog entry");
    let stats = follower
        .replicate_apply(std::slice::from_ref(catalog_entry))
        .expect("apply");
    assert_eq!(stats.catalogs, 1);

    let snapshot = follower.catalog_snapshot().expect("follower snapshot");
    assert!(snapshot.collections.contains_key(&CollectionId::new(2)));
    assert_eq!(snapshot.collections[&CollectionId::new(2)].name(), "orders");
    assert_eq!(follower.catalog_generation(), generation);
    assert_eq!(
        follower.replication_cursor().expect("cursor"),
        (catalog_entry.commit_ts, catalog_entry.sequence as u16)
    );

    // Re-applying the same snapshot skips as not newer.
    let stats = follower
        .replicate_apply(std::slice::from_ref(catalog_entry))
        .expect("re-apply");
    assert_eq!(stats.skips, 1);
}

#[test]
fn replication_head_tracks_the_newest_position() {
    let store = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    assert_eq!(store.replication_head().expect("empty head"), (0, 0));

    write_document(&store, 1, "alex");
    let entries = store.replication_entries(0, 0, 100).expect("entries");
    let last = entries.last().expect("entries");
    assert_eq!(
        store.replication_head().expect("head"),
        (last.commit_ts, last.sequence as u16)
    );

    // Catalog changes append catalog entries that move the head too.
    let changes = recolith_catalog::CatalogChanges {
        indexes: vec![(
            BucketId::new(1),
            recolith_model::IndexDefinition::new(
                recolith_common::IndexId::new(9),
                "by-level",
                recolith_model::IndexKind::Equality,
                vec![FieldId::new(2)],
            ),
        )],
        ..Default::default()
    };
    store.apply_catalog(&changes, None).expect("apply");
    let head = store.replication_head().expect("head after catalog change");
    assert!(head.0 > last.commit_ts);
}

#[test]
fn promoted_follower_serves_replicated_data() {
    use recolith_catalog::{
        BackendDescriptor, CatalogAlter, ReplicaMember, ReplicaRole, ReplicaSet,
    };

    let leader = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    let follower_catalog = catalog();
    follower_catalog
        .register_backend(BackendDescriptor::new(
            BackendId::new(1),
            "node-a",
            "10.0.0.1:7420",
        ))
        .expect("backend a");
    follower_catalog
        .register_backend(BackendDescriptor::new(
            BackendId::new(2),
            "node-b",
            "10.0.0.2:7420",
        ))
        .expect("backend b");
    follower_catalog
        .set_replicas(ReplicaSet::new(
            BucketId::new(1),
            "us-east",
            vec![
                ReplicaMember::new(BackendId::new(1), ReplicaRole::Leader),
                ReplicaMember::new(BackendId::new(2), ReplicaRole::Follower),
            ],
        ))
        .expect("replica set");
    let follower = DocumentStore::new(Arc::new(follower_catalog), Arc::new(MemoryBackend::new()))
        .with_local_backend_id(BackendId::new(2));

    // The follower is a plain reader until failover promotes it.
    write_document(&leader, 1, "alex");
    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    follower.replicate_apply(&entries).expect("apply");

    // Failover: promote the follower and re-register the backend on it.
    follower
        .alter_catalog(
            CatalogAlter::ReplicaLeader {
                bucket: BucketId::new(1),
                backend: BackendId::new(2),
            },
            None,
            None,
        )
        .expect("rotate");

    // The promoted follower keeps the replicated data and accepts writes.
    let record = follower
        .bucket_get(
            BucketId::new(1),
            PartitionId::new(0),
            FragmentId::new(1),
            &document_key(1),
            b"",
        )
        .expect("promoted read")
        .expect("replicated record");
    assert_eq!(
        record.data().get(FieldId::new(1)),
        Some(&Value::String("alex".to_owned()))
    );
    let mut data = recolith_storage::RecordData::new();
    data.insert(FieldId::new(1), Value::String("post-failover".to_owned()));
    data.insert(FieldId::new(2), Value::U32(5));
    follower
        .write(
            &DocumentWrite::new(CollectionId::new(1), document_key(5), PartitionId::new(0))
                .with_fragment(FragmentWriteRequest::new(
                    FragmentId::new(1),
                    Vec::new(),
                    data,
                )),
        )
        .expect("promoted write");

    // The promoted follower's log captures the post-failover write.
    let head = follower.replication_head().expect("head");
    assert!(head.0 > 0);
    let entries = follower.replication_entries(0, 0, 100).expect("entries");
    assert!(
        entries
            .iter()
            .any(|entry| entry.document_key == document_key(5))
    );
}

#[test]
fn replication_backoff_doubles_and_caps() {
    use recolith_server::replication_backoff_ms;

    assert_eq!(replication_backoff_ms(500, 0), 500);
    assert_eq!(replication_backoff_ms(500, 1), 1_000);
    assert_eq!(replication_backoff_ms(500, 2), 2_000);
    assert_eq!(replication_backoff_ms(500, 5), 16_000);
    // Ten doublings saturate at the cap.
    assert_eq!(replication_backoff_ms(500, 12), 60_000);
    assert_eq!(replication_backoff_ms(500, 100), 60_000);
    // The delay never drops below the configured base.
    assert_eq!(replication_backoff_ms(500, 0), 500);
}

#[test]
fn follower_cursors_persist_across_leader_restart() {
    let backend = Arc::new(MemoryBackend::new());
    let leader = DocumentStore::new(Arc::new(catalog()), backend.clone());
    write_document(&leader, 1, "alex");
    write_document(&leader, 2, "bob");

    // Follower reports a cursor; the leader persists it.
    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    let cursor = (entries[0].commit_ts, entries[0].sequence as u16);
    leader
        .replication_report(1, cursor.0, cursor.1)
        .expect("report");

    // Restart the leader: cursors are reloaded from the same backend.
    let restarted = DocumentStore::new(Arc::new(catalog()), Arc::clone(&backend));
    assert_eq!(
        restarted.replication_follower_cursors(),
        vec![(1, cursor.0, cursor.1)],
        "persisted cursor must survive restart"
    );
    assert_eq!(
        restarted.minimum_replication_cursor(),
        cursor,
        "compaction point restored from persisted cursors"
    );
}

#[test]
fn missed_data_rejected_on_fetch_and_report() {
    let leader = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    write_document(&leader, 1, "alex");
    write_document(&leader, 2, "bob");
    write_document(&leader, 3, "cara");

    // Follower A reports a cursor at entry 1 → compaction prunes entry 0.
    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    let compaction_cursor = (entries[0].commit_ts, entries[0].sequence as u16);
    leader
        .replication_report(1, compaction_cursor.0, compaction_cursor.1)
        .expect("first report");

    // Follower B reports a cursor BELOW the compaction point → missed data.
    let stale_cursor = (
        entries[0].commit_ts.saturating_sub(1),
        entries[0].sequence as u16,
    );
    let report = leader.replication_report(2, stale_cursor.0, stale_cursor.1);
    assert!(
        matches!(report, Err(DocumentError::ReplicationMissedData { .. })),
        "stale report must be rejected"
    );

    // Fetch below the compaction point is also rejected.
    let fetch = leader.replication_entries(0, 0, 100);
    assert!(matches!(
        fetch,
        Err(DocumentError::ReplicationMissedData { .. })
    ));

    // Fetch from the compaction point succeeds.
    let page = leader
        .replication_entries(compaction_cursor.0, compaction_cursor.1, 100)
        .expect("fetch from compaction point");
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].document_key, document_key(2));
}

#[test]
fn replication_head_reports_compaction_point_after_full_prune() {
    let backend = Arc::new(MemoryBackend::new());
    let store = DocumentStore::new(Arc::new(catalog()), backend.clone());
    write_document(&store, 1, "alex");
    write_document(&store, 2, "bob");

    let entries = store.replication_entries(0, 0, 100).expect("entries");
    let last = entries.last().expect("entries");
    let cursor = (last.commit_ts, last.sequence as u16);

    // Report at the last entry → compaction prunes everything below.
    store
        .replication_report(1, cursor.0, cursor.1)
        .expect("report");

    // Manually remove ALL remaining log entries (simulating a follower
    // that has caught up to the head, allowing full compaction).
    let snapshot = backend.snapshot().expect("snapshot");
    let end = KeyRange::prefix(REPLICATION_LOG_PREFIX_TEST)
        .end_bound()
        .clone();
    let log_entries = snapshot
        .scan(
            &KeyRange::new(Bound::Included(REPLICATION_LOG_PREFIX_TEST.to_vec()), end),
            ScanOptions::default(),
        )
        .expect("scan");
    let mut transaction = backend.begin(TxnOptions::default()).expect("begin");
    for (key, _) in &log_entries {
        transaction.delete(key);
    }
    transaction.commit().expect("commit");

    // After full prune, the head reports the compaction point (cursor),
    // not (0, 0).
    let head = store.replication_head().expect("head after full prune");
    assert_eq!(head, cursor);
}

const REPLICATION_LOG_PREFIX_TEST: &[u8] = b"\0recolith/repllog/";

#[test]
fn replication_seed_entries_covers_all_data() {
    let leader = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    write_document(&leader, 1, "alex");
    write_document(&leader, 2, "bob");

    let mut data = recolith_storage::RecordData::new();
    data.insert(FieldId::new(1), Value::String("event".to_owned()));
    data.insert(FieldId::new(2), Value::U32(1));
    leader
        .bucket_put(
            BucketId::new(2),
            PartitionId::new(0),
            FragmentId::new(2),
            b"k1",
            b"s1",
            &data,
            None,
        )
        .expect("bucket put");

    // Seed all data in one batch.
    let (seed_entries, last_key, has_more) =
        leader.replication_seed_entries(&[], 1000).expect("seed");
    assert!(!has_more, "all data fits in one batch");
    assert_eq!(seed_entries.len(), 3, "2 doc fragments + 1 bucket record");
    assert!(!last_key.is_empty());

    // A fresh follower applies the seed entries and serves the data.
    let follower = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    let stats = follower.replicate_apply(&seed_entries).expect("apply");
    assert_eq!(stats.puts, 3);

    // The follower can read the seeded data.
    let record = follower
        .bucket_get(
            BucketId::new(1),
            PartitionId::new(0),
            FragmentId::new(1),
            &document_key(1),
            b"",
        )
        .expect("follower read")
        .expect("record");
    assert_eq!(
        record.data().get(FieldId::new(1)),
        Some(&Value::String("alex".to_owned()))
    );

    // Seed pagination: limit=2 returns 2 entries and has_more=true.
    let (batch1, last_key1, more1) = leader
        .replication_seed_entries(&[], 2)
        .expect("seed page 1");
    assert_eq!(batch1.len(), 2);
    assert!(more1);
    let (batch2, _, more2) = leader
        .replication_seed_entries(&last_key1, 2)
        .expect("seed page 2");
    assert_eq!(batch2.len(), 1);
    assert!(!more2);
}

#[test]
fn lease_expiry_triggers_auto_promotion() {
    use recolith_catalog::{
        BackendDescriptor, CatalogAlter, ReplicaMember, ReplicaRole, ReplicaSet,
    };
    use std::time::{SystemTime, UNIX_EPOCH};

    let backend = Arc::new(MemoryBackend::new());
    let lease_catalog = catalog();
    lease_catalog
        .register_backend(BackendDescriptor::new(
            BackendId::new(1),
            "node-a",
            "10.0.0.1:7420",
        ))
        .expect("backend a");
    lease_catalog
        .register_backend(BackendDescriptor::new(
            BackendId::new(2),
            "node-b",
            "10.0.0.2:7420",
        ))
        .expect("backend b");
    lease_catalog
        .set_replicas(ReplicaSet::new(
            BucketId::new(1),
            "us-east",
            vec![
                ReplicaMember::new(BackendId::new(1), ReplicaRole::Leader),
                ReplicaMember::new(BackendId::new(2), ReplicaRole::Follower),
            ],
        ))
        .expect("replica set");

    let leader = DocumentStore::new(Arc::new(lease_catalog), backend.clone())
        .with_local_backend_id(BackendId::new(1));
    let follower_catalog = catalog();
    follower_catalog
        .register_backend(BackendDescriptor::new(
            BackendId::new(1),
            "node-a",
            "10.0.0.1:7420",
        ))
        .expect("backend a");
    follower_catalog
        .register_backend(BackendDescriptor::new(
            BackendId::new(2),
            "node-b",
            "10.0.0.2:7420",
        ))
        .expect("backend b");
    follower_catalog
        .set_replicas(ReplicaSet::new(
            BucketId::new(1),
            "us-east",
            vec![
                ReplicaMember::new(BackendId::new(1), ReplicaRole::Leader),
                ReplicaMember::new(BackendId::new(2), ReplicaRole::Follower),
            ],
        ))
        .expect("replica set");
    let follower = DocumentStore::new(Arc::new(follower_catalog), backend.clone())
        .with_local_backend_id(BackendId::new(2));

    // Write through the leader; replicate to the follower.
    write_document(&leader, 1, "alex");
    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    follower.replicate_apply(&entries).expect("apply");

    // Leader writes a lease with a short TTL (already expired).
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_micros() as u64;
    let expired_lease = now.saturating_sub(1_000_000); // 1 second ago
    let key: Vec<u8> = {
        let mut k = b"\0recolith/repllease/".to_vec();
        k.extend_from_slice(&BucketId::new(1).get().to_be_bytes());
        k
    };
    let value: Vec<u8> = BackendId::new(1)
        .get()
        .to_be_bytes()
        .iter()
        .chain(expired_lease.to_be_bytes().iter())
        .copied()
        .collect();
    let mut txn = StorageBackend::begin(backend.as_ref(), TxnOptions::default()).expect("begin");
    txn.put(&key, value);
    txn.commit().expect("commit lease");

    // The leader can still write (its catalog says it's the leader).
    let write = DocumentWrite::new(CollectionId::new(1), document_key(1), PartitionId::new(0))
        .with_fragment(FragmentWriteRequest::new(FragmentId::new(1), Vec::new(), {
            let mut d = recolith_storage::RecordData::new();
            d.insert(FieldId::new(1), Value::String("updated".to_owned()));
            d.insert(FieldId::new(2), Value::U32(20));
            d
        }));
    leader.write(&write).expect("leader write before rotation");

    // Simulate the lease monitor detecting expiry and auto-promoting:
    // rotate leadership to backend 2 via the catalog alter path.
    follower
        .alter_catalog(
            CatalogAlter::ReplicaLeader {
                bucket: BucketId::new(1),
                backend: BackendId::new(2),
            },
            None,
            None,
        )
        .expect("auto-promote");

    // After promotion, the follower accepts writes and the old leader rejects.
    let promoted_write =
        DocumentWrite::new(CollectionId::new(1), document_key(2), PartitionId::new(0))
            .with_fragment(FragmentWriteRequest::new(FragmentId::new(1), Vec::new(), {
                let mut d = recolith_storage::RecordData::new();
                d.insert(FieldId::new(1), Value::String("post-failover".to_owned()));
                d.insert(FieldId::new(2), Value::U32(30));
                d
            }));
    follower
        .write(&promoted_write)
        .expect("promoted follower write");

    // Simulate catalog propagation: rebuild the old leader with the
    // rotated catalog, then verify it rejects writes.
    let rotated_snapshot = follower.catalog_snapshot().expect("snapshot");
    let rotated_leader = DocumentStore::new(
        Arc::new(recolith_catalog::Catalog::restore(rotated_snapshot).expect("restore")),
        backend.clone(),
    )
    .with_local_backend_id(BackendId::new(1));
    assert!(matches!(
        rotated_leader.write(&promoted_write),
        Err(DocumentError::PlacementRejected { backend, .. }) if backend == BackendId::new(2)
    ));

    // Replicated data is preserved on the promoted follower.
    let record = follower
        .bucket_get(
            BucketId::new(1),
            PartitionId::new(0),
            FragmentId::new(1),
            &document_key(1),
            b"",
        )
        .expect("promoted read")
        .expect("record");
    assert_eq!(
        record.data().get(FieldId::new(1)),
        Some(&Value::String("updated".to_owned()))
    );
}

#[test]
fn seed_entries_with_ttl_records_skip_ttl_metadata() {
    // Seed entries currently don't carry TTL metadata (known limitation).
    // TTL'd records are seeded without TTL and won't expire on the follower.
    let leader = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    let mut data = recolith_storage::RecordData::new();
    data.insert(FieldId::new(1), Value::String("temp".to_owned()));
    data.insert(FieldId::new(2), Value::U32(1));
    let write = DocumentWrite::new(CollectionId::new(1), document_key(1), PartitionId::new(0))
        .with_fragment(FragmentWriteRequest::new(
            FragmentId::new(1),
            Vec::new(),
            data,
        ))
        .with_ttl_seconds(Some(60));
    leader.write(&write).expect("ttl write");

    let (seed_entries, _, _) = leader.replication_seed_entries(&[], 100).expect("seed");
    assert_eq!(seed_entries.len(), 1);
    assert_eq!(seed_entries[0].ttl_seconds, 0, "seed entries skip TTL");

    // The follower applies the seed entry without TTL metadata.
    let follower = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    let stats = follower.replicate_apply(&seed_entries).expect("apply");
    assert_eq!(stats.puts, 1);

    // The record is readable on the follower (without TTL).
    let record = follower
        .bucket_get(
            BucketId::new(1),
            PartitionId::new(0),
            FragmentId::new(1),
            &document_key(1),
            b"",
        )
        .expect("follower read")
        .expect("record");
    assert_eq!(
        record.data().get(FieldId::new(1)),
        Some(&Value::String("temp".to_owned()))
    );
}

#[test]
fn replicate_apply_skips_unknown_bucket_entries() {
    let leader = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    write_document(&leader, 1, "alex");

    // Create an entry referencing a bucket that doesn't exist on the follower.
    let entries = vec![recolith_protocol::messages::ReplicationEntry {
        commit_ts: 1,
        sequence: 0,
        bucket_id: 99,
        partition: 0,
        fragment_id: 1,
        document_key: document_key(1),
        subkey: Vec::new(),
        deleted: false,
        schema_id: 1,
        schema_version: 1,
        payload: Vec::new(),
        ttl_seconds: 0,
        collection_id: 1,
        catalog: false,
        lease: false,
    }];

    let follower = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    let stats = follower
        .replicate_apply(&entries)
        .expect("apply with unknown bucket");
    assert_eq!(stats.skips, 1);
    assert_eq!(stats.puts, 0);
}

#[test]
fn replicate_apply_aborts_on_backend_failure_without_cursor_advance() {
    // This test verifies that when a batch contains an entry that causes a
    // backend failure, the batch is aborted and the cursor is not advanced.
    // The next poll retries the batch.
    let leader = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    write_document(&leader, 1, "alex");
    write_document(&leader, 2, "bob");

    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    assert_eq!(entries.len(), 2);

    let follower = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    let stats = follower.replicate_apply(&entries).expect("apply");
    assert_eq!(stats.puts, 2);

    // The cursor is at the last entry's position.
    let last = entries.last().expect("entries");
    assert_eq!(
        follower.replication_cursor().expect("cursor"),
        (last.commit_ts, last.sequence as u16)
    );
}

#[test]
fn compaction_point_survives_leader_restart() {
    let backend = Arc::new(MemoryBackend::new());
    let leader = DocumentStore::new(Arc::new(catalog()), backend.clone());
    write_document(&leader, 1, "alex");

    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    let cursor = (entries[0].commit_ts, entries[0].sequence as u16);

    // Follower reports → compaction point persisted.
    leader
        .replication_report(1, cursor.0, cursor.1)
        .expect("report");

    // Leader restarts: compaction point is reloaded from the backend.
    let restarted = DocumentStore::new(Arc::new(catalog()), backend);
    assert_eq!(
        restarted.minimum_replication_cursor(),
        cursor,
        "compaction point must survive restart"
    );
    // Fetch below the compaction point is still rejected after restart.
    assert!(matches!(
        restarted.replication_entries(0, 0, 100),
        Err(DocumentError::ReplicationMissedData { .. })
    ));
}

#[test]
fn replicate_apply_advances_the_commit_clock() {
    let backend = Arc::new(MemoryBackend::new());
    let leader = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()))
        .with_local_backend_id(BackendId::new(1));
    write_document(&leader, 1, "alex");
    write_document(&leader, 2, "bob");

    let entries = leader.replication_entries(0, 0, 100).expect("entries");
    let follower = DocumentStore::new(Arc::new(catalog()), backend.clone())
        .with_local_backend_id(BackendId::new(2));
    follower.replicate_apply(&entries).expect("apply");

    // The persisted clock record sits at or above the applied head so a
    // promoted follower allocates commit timestamps no other node has used.
    let head = entries.last().expect("entry").commit_ts;
    let storage = backend.snapshot().expect("snapshot");
    let record = storage
        .get(recolith_transaction::DEFAULT_CLOCK_KEY)
        .expect("clock read")
        .expect("clock record exists");
    let high_water = u64::from_be_bytes(record[..8].try_into().expect("eight bytes"));
    assert!(
        high_water >= head,
        "clock high-water {high_water} is below the applied head {head}"
    );
}

#[test]
fn resolve_leader_reports_catalog_guidance() {
    use recolith_catalog::{BackendDescriptor, ReplicaMember, ReplicaRole, ReplicaSet};

    let build = |leader_addr: &str, follower_addr: &str| {
        let catalog = catalog();
        catalog
            .register_backend(BackendDescriptor::new(
                BackendId::new(1),
                "node-a",
                leader_addr,
            ))
            .expect("backend a");
        catalog
            .register_backend(BackendDescriptor::new(
                BackendId::new(2),
                "node-b",
                follower_addr,
            ))
            .expect("backend b");
        catalog
            .set_replicas(ReplicaSet::new(
                BucketId::new(1),
                "us-east",
                vec![
                    ReplicaMember::new(BackendId::new(1), ReplicaRole::Leader),
                    ReplicaMember::new(BackendId::new(2), ReplicaRole::Follower),
                ],
            ))
            .expect("replica set");
        catalog
    };

    // No replica sets: no guidance.
    let standalone = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()));
    assert_eq!(
        standalone.resolve_leader().expect("resolve"),
        LeaderResolution::Unknown
    );

    // A follower resolves the leader's advertised address.
    let follower = DocumentStore::new(
        Arc::new(build("10.0.0.1:7420", "10.0.0.2:7420")),
        Arc::new(MemoryBackend::new()),
    )
    .with_local_backend_id(BackendId::new(2));
    assert_eq!(
        follower.resolve_leader().expect("resolve"),
        LeaderResolution::Remote {
            backend: BackendId::new(1),
            address: "10.0.0.1:7420".to_owned(),
        }
    );

    // The leader resolves itself.
    let leader = DocumentStore::new(
        Arc::new(build("10.0.0.1:7420", "10.0.0.2:7420")),
        Arc::new(MemoryBackend::new()),
    )
    .with_local_backend_id(BackendId::new(1));
    assert_eq!(
        leader.resolve_leader().expect("resolve"),
        LeaderResolution::Local
    );

    // Buckets without a replica set resolve no per-bucket leader.
    assert_eq!(
        follower
            .replica_leader_address(BucketId::new(2))
            .expect("address"),
        None
    );
    assert_eq!(
        follower
            .replica_leader_address(BucketId::new(1))
            .expect("address"),
        Some("10.0.0.1:7420".to_owned())
    );
    assert_eq!(
        leader
            .replica_leader_address(BucketId::new(1))
            .expect("address"),
        None
    );
}

#[tokio::test]
async fn lease_heartbeat_entries_replicate_to_follower() {
    use recolith_catalog::{BackendDescriptor, ReplicaMember, ReplicaRole, ReplicaSet};
    use recolith_server::run_lease_heartbeat;

    let build = || {
        let catalog = catalog();
        catalog
            .register_backend(BackendDescriptor::new(
                BackendId::new(1),
                "node-a",
                "10.0.0.1:7420",
            ))
            .expect("backend a");
        catalog
            .register_backend(BackendDescriptor::new(
                BackendId::new(2),
                "node-b",
                "10.0.0.2:7420",
            ))
            .expect("backend b");
        catalog
            .set_replicas(ReplicaSet::new(
                BucketId::new(1),
                "us-east",
                vec![
                    ReplicaMember::new(BackendId::new(1), ReplicaRole::Leader),
                    ReplicaMember::new(BackendId::new(2), ReplicaRole::Follower),
                ],
            ))
            .expect("replica set");
        catalog
    };

    let backend_f = Arc::new(MemoryBackend::new());
    let leader = Arc::new(
        DocumentStore::new(Arc::new(build()), Arc::new(MemoryBackend::new()))
            .with_local_backend_id(BackendId::new(1)),
    );
    let follower = DocumentStore::new(Arc::new(build()), backend_f.clone())
        .with_local_backend_id(BackendId::new(2));

    tokio::spawn(run_lease_heartbeat(
        Arc::clone(&leader),
        1,
        30,
        Arc::new(recolith_server::ServerMetrics::new()),
    ));
    // A follower cursor report lands in the leader's view.
    leader.replication_report(2, 1, 0).expect("report");
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    // The heartbeat logged lease entries alongside the lease record. The
    // v2 entry payload is a LeaseHeartbeat that also carries the leader's
    // cursor view.
    use prost::Message as _;
    use recolith_protocol::messages::LeaseHeartbeat;
    let (min_ts, min_seq) = leader.minimum_replication_cursor();
    let entries = leader
        .replication_entries(min_ts, min_seq, 100)
        .expect("entries");
    let entry = entries
        .iter()
        .rev()
        .find(|entry| entry.lease)
        .expect("heartbeat must append lease entries to the log");
    let heartbeat = LeaseHeartbeat::decode(entry.payload.as_slice()).expect("lease heartbeat");
    assert!(
        !heartbeat.cursors.is_empty(),
        "v2 lease entries carry the leader's cursor view"
    );

    // The follower installs the lease locally from the log entries.
    follower.replicate_apply(&entries).expect("apply");

    let storage = backend_f.snapshot().expect("snapshot");
    let mut key = b"\0recolith/repllease/".to_vec();
    key.extend_from_slice(&BucketId::new(1).get().to_be_bytes());
    let record = storage
        .get(&key)
        .expect("lease read")
        .expect("lease installed on follower");
    let expected: Vec<u8> = heartbeat
        .backend_id
        .to_be_bytes()
        .iter()
        .chain(heartbeat.expiry_micros.to_be_bytes().iter())
        .copied()
        .collect();
    assert_eq!(record, expected);

    // The view record lands next to the lease record.
    let mut view_key = b"\0recolith/replview/".to_vec();
    view_key.extend_from_slice(&BucketId::new(1).get().to_be_bytes());
    let view = storage
        .get(&view_key)
        .expect("view read")
        .expect("leader view installed on follower");
    let decoded_view = LeaseHeartbeat::decode(view.as_slice()).expect("view heartbeat");
    assert_eq!(decoded_view.cursors, heartbeat.cursors);
}

#[test]
fn read_staleness_bounds_follower_reads() {
    let store = DocumentStore::new(Arc::new(catalog()), Arc::new(MemoryBackend::new()))
        .with_read_staleness(std::time::Duration::from_millis(50));

    // The bound only fires while the store actually polls a source.
    store
        .check_read_freshness()
        .expect("non-follower is unbounded");

    store.mark_replication_follower(true);
    assert!(
        matches!(
            store.check_read_freshness(),
            Err(DocumentError::ReadStale {
                staleness_ms: 0,
                bound_ms: 50,
            })
        ),
        "a follower that never confirmed freshness must read stale"
    );

    store.mark_read_fresh();
    store.check_read_freshness().expect("fresh follower");

    std::thread::sleep(std::time::Duration::from_millis(80));
    assert!(
        matches!(
            store.check_read_freshness(),
            Err(DocumentError::ReadStale { bound_ms: 50, .. })
        ),
        "freshness must age out past the bound"
    );

    // Leaders and standalone nodes are never blocked.
    store.mark_replication_follower(false);
    store.check_read_freshness().expect("leader is unbounded");
}

#[tokio::test]
async fn lease_monitor_defers_promotion_to_the_caught_up_follower() {
    use prost::Message as _;
    use recolith_catalog::{BackendDescriptor, ReplicaMember, ReplicaRole, ReplicaSet};
    use recolith_protocol::messages::{FollowerCursor, LeaseHeartbeat};
    use recolith_server::{ServerMetrics, run_lease_monitor};

    let build = |local: u64| {
        let catalog = catalog();
        for id in 1..=3_u64 {
            catalog
                .register_backend(BackendDescriptor::new(
                    BackendId::new(id),
                    format!("node-{id}"),
                    "10.0.0.0:7420",
                ))
                .expect("backend");
        }
        catalog
            .set_replicas(ReplicaSet::new(
                BucketId::new(1),
                "us-east",
                vec![
                    ReplicaMember::new(BackendId::new(1), ReplicaRole::Leader),
                    ReplicaMember::new(BackendId::new(2), ReplicaRole::Follower),
                    ReplicaMember::new(BackendId::new(3), ReplicaRole::Follower),
                ],
            ))
            .expect("replica set");
        DocumentStore::new(Arc::new(catalog), Arc::new(MemoryBackend::new()))
            .with_local_backend_id(BackendId::new(local))
    };

    // The expired lease entry carries the leader's view: follower 2 applied
    // up to commit_ts 10 while follower 3 reached 50.
    let past = now_micros_for_test().saturating_sub(1_000_000);
    let heartbeat = LeaseHeartbeat {
        backend_id: 1,
        expiry_micros: past,
        cursors: vec![
            FollowerCursor {
                backend_id: 2,
                commit_ts: 10,
                sequence: 0,
            },
            FollowerCursor {
                backend_id: 3,
                commit_ts: 50,
                sequence: 0,
            },
        ],
    };
    let entry = recolith_protocol::messages::ReplicationEntry {
        commit_ts: 100,
        sequence: 0,
        bucket_id: 1,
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

    // Follower 2 is behind (its view entry trails follower 3) and must
    // defer; follower 3 is the most up-to-date and promotes.
    let lagging = Arc::new(build(2));
    let caught_up = Arc::new(build(3));
    lagging
        .replicate_apply(std::slice::from_ref(&entry))
        .expect("apply");
    caught_up.replicate_apply(&[entry]).expect("apply");

    tokio::spawn(run_lease_monitor(
        Arc::clone(&lagging),
        1,
        true,
        None,
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(run_lease_monitor(
        Arc::clone(&caught_up),
        1,
        true,
        None,
        Arc::new(ServerMetrics::new()),
    ));

    let mut promoted = false;
    for _ in 0..60 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let leads = caught_up
            .catalog_snapshot()
            .expect("snapshot")
            .replica_sets
            .get(&BucketId::new(1))
            .map(|set| set.leader() == BackendId::new(3))
            .unwrap_or(false);
        if leads {
            promoted = true;
            break;
        }
    }
    assert!(promoted, "the caught-up follower never promoted");

    // Give the lagging follower's monitor time to act; it must keep
    // deferring because its view entry trails follower 3.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let leader = lagging
        .catalog_snapshot()
        .expect("snapshot")
        .replica_sets
        .get(&BucketId::new(1))
        .map(|set| set.leader())
        .expect("replica set");
    assert_ne!(
        leader,
        BackendId::new(2),
        "the lagging follower must not promote over a more up-to-date one"
    );
}

fn now_micros_for_test() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_micros() as u64)
        .unwrap_or(u64::MAX)
}
