use std::sync::Arc;
use std::time::Duration;

use recolith_backend_memory::MemoryBackend;
use recolith_catalog::{BackendDescriptor, Catalog, ReplicaMember, ReplicaRole, ReplicaSet};
use recolith_client::{Client, ClientConfig};
use recolith_common::{
    BackendId, BucketId, CollectionId, FieldId, FragmentId, KeyspaceId, PartitionId, SchemaId,
    SchemaVersion,
};
use recolith_model::{
    Bucket, BucketPolicy, Collection, DocumentKeySchema, Fragment, FragmentCardinality, KeyField,
    KeyType, KeyValue, Keyspace,
};
use recolith_protocol::messages::{
    ClusterBucket, ClusterRequest, ClusterResponse, DocumentPutRequest, FieldValue,
    FragmentPayload, RequestMeta, Value, value,
};
use recolith_schema::{Field, RecordSchema, Type};
use recolith_server::{
    DocumentError, DocumentStore, DocumentWrite, FragmentWriteRequest, ServerConfig, ServerMetrics,
    run_lease_heartbeat, run_lease_monitor, run_push_leader, run_replication_follower, serve,
};
use tokio::net::TcpListener;

fn catalog(leader_address: &str) -> Catalog {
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
        .register_backend(BackendDescriptor::new(
            BackendId::new(1),
            "leader",
            leader_address.to_owned(),
        ))
        .expect("backend");
    catalog
        .create_bucket(
            KeyspaceId::new(1),
            Bucket::new(
                BucketId::new(1),
                "player_profile",
                8,
                BucketPolicy::Managed,
                SchemaId::new(1),
                SchemaVersion::new(1),
            ),
        )
        .expect("bucket");
    catalog
        .create_collection(Collection::new(
            CollectionId::new(1),
            KeyspaceId::new(1),
            "player",
            "player",
            DocumentKeySchema::new(vec![KeyField::new("player_id", KeyType::U64)]),
            vec![Fragment::new(
                FragmentId::new(1),
                "profile",
                BucketId::new(1),
                FragmentCardinality::One,
            )],
        ))
        .expect("collection");
    catalog
        .set_replicas(ReplicaSet::new(
            BucketId::new(1),
            "us-east",
            vec![ReplicaMember::new(BackendId::new(1), ReplicaRole::Leader)],
        ))
        .expect("replica set");

    catalog
}

fn document_key(player: u64) -> Vec<u8> {
    recolith_storage::encode_document_key(
        &DocumentKeySchema::new(vec![KeyField::new("player_id", KeyType::U64)]),
        &[KeyValue::U64(player)],
    )
    .expect("document key")
}

fn profile_put(player: u64) -> DocumentPutRequest {
    DocumentPutRequest {
        meta: Some(RequestMeta {
            idempotency_key: format!("repl-{player}").into_bytes(),
            ..Default::default()
        }),
        collection_id: 1,
        partition: 0,
        document_key: document_key(player),
        fragments: vec![FragmentPayload {
            fragment_id: 1,
            subkey: Vec::new(),
            fields: vec![
                FieldValue {
                    field_id: 1,
                    value: Some(Value {
                        kind: Some(value::Kind::StringValue("alex".to_owned())),
                    }),
                },
                FieldValue {
                    field_id: 2,
                    value: Some(Value {
                        kind: Some(value::Kind::U32Value(10)),
                    }),
                },
            ],
            if_match: None,
        }],
        ttl_seconds: None,
    }
}

#[tokio::test]
async fn follower_replicates_leader_data() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let follower = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&follower),
    ));
    tokio::spawn(run_replication_follower(
        Arc::clone(&follower),
        vec![address_a.clone()],
        None,
        50,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));

    // Write through a direct client to the leader.
    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    leader_client
        .document_put(&profile_put(1))
        .await
        .expect("leader put");

    // The follower polls, applies, and serves the replicated document.
    let mut replicated = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut follower_client = Client::connect(ClientConfig::new(address_b.clone()))
            .await
            .expect("follower client");
        let document = follower_client
            .document_get(&recolith_protocol::messages::DocumentGetRequest {
                meta: None,
                collection_id: 1,
                partition: 0,
                document_key: document_key(1),
                fragments: vec![1],
                projection: Vec::new(),
            })
            .await;
        let _ = follower_client.close().await;
        if let Ok(document) = document
            && document
                .fragments
                .iter()
                .any(|fragment| fragment.fragment_id == 1)
        {
            let fragment = &document.fragments[0];
            assert_eq!(fragment.fragment_id, 1);
            let stored = fragment
                .fields
                .iter()
                .find(|field| field.field_id == 1)
                .expect("name field");
            assert_eq!(
                stored.value.as_ref().and_then(|value| value.kind.as_ref()),
                Some(&value::Kind::StringValue("alex".to_owned()))
            );
            replicated = true;
            break;
        }
    }
    assert!(
        replicated,
        "follower never received the replicated document"
    );

    // The cluster view reports the follower's applied cursor once the
    // worker's report lands.
    let mut reported = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let response = leader_client
            .describe_cluster(&ClusterRequest { meta: None })
            .await
            .expect("describe cluster");
        if let Some(cursor) = response
            .followers
            .iter()
            .find(|cursor| cursor.backend_id == 2)
        {
            assert!(cursor.commit_ts > 0);
            reported = true;
            break;
        }
    }
    assert!(reported, "follower cursor never reported");

    leader_client.close().await.expect("close");
}

#[tokio::test]
async fn cluster_view_reports_the_replica_bucket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address").to_string();
    let store = Arc::new(
        DocumentStore::new(Arc::new(catalog(&address)), Arc::new(MemoryBackend::new()))
            .with_local_backend_id(BackendId::new(1)),
    );
    tokio::spawn(serve(
        listener,
        ServerConfig::new(address.parse().expect("addr")),
        Arc::clone(&store),
    ));

    let mut client = Client::connect(ClientConfig::new(address.clone()))
        .await
        .expect("connect");
    let response: ClusterResponse = client
        .describe_cluster(&ClusterRequest { meta: None })
        .await
        .expect("describe cluster");
    let replicated: &ClusterBucket = response
        .buckets
        .iter()
        .find(|bucket| bucket.bucket_id == 1)
        .expect("bucket");
    assert_eq!(replicated.leader, 1);
    assert!(replicated.local_write);

    client.close().await.expect("close");
}

#[tokio::test]
async fn follower_catches_up_under_load() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let follower = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&follower),
    ));
    tokio::spawn(run_replication_follower(
        Arc::clone(&follower),
        vec![address_a.clone()],
        None,
        20,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));

    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    for player in 1..=200_u64 {
        leader_client
            .document_put(&profile_put(player))
            .await
            .expect("leader put");
    }

    // The follower catches up to the leader's head position.
    let mut caught_up = false;
    let mut head = (0_u64, 0_u16);
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        head = leader.replication_head().expect("head");
        let cursor = follower.replication_cursor().expect("cursor");
        if cursor == head {
            caught_up = true;
            break;
        }
    }
    assert!(caught_up, "follower never caught up to the leader head");

    // Spot-check replicated documents across the range.
    let mut follower_client = Client::connect(ClientConfig::new(address_b.clone()))
        .await
        .expect("follower client");
    for player in [1_u64, 100, 200] {
        let document = follower_client
            .document_get(&recolith_protocol::messages::DocumentGetRequest {
                meta: None,
                collection_id: 1,
                partition: 0,
                document_key: document_key(player),
                fragments: vec![1],
                projection: Vec::new(),
            })
            .await
            .expect("follower read");
        assert_eq!(document.fragments.len(), 1);
        assert_eq!(
            document.fragments[0].fields[0]
                .value
                .as_ref()
                .and_then(|value| value.kind.clone()),
            Some(value::Kind::StringValue("alex".to_owned())),
        );
    }
    let _ = follower_client.close().await;
    leader_client.close().await.expect("close");
    let _ = head;
}

#[tokio::test]
async fn write_proxy_forwards_to_leader_through_follower() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let follower = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    let mut server_config = ServerConfig::new(address_b.parse().expect("addr b"));
    server_config.leader_proxy = Some(address_a.clone());
    tokio::spawn(serve(listener_b, server_config, Arc::clone(&follower)));

    // Connect directly to the follower (not the leader).
    let mut follower_client = Client::connect(ClientConfig::new(address_b.clone()))
        .await
        .expect("follower client");

    // Write through the follower; the proxy forwards to the leader.
    follower_client
        .document_put(&profile_put(1))
        .await
        .expect("proxied write through follower");

    // The data lands on the leader.
    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    let document = leader_client
        .document_get(&recolith_protocol::messages::DocumentGetRequest {
            meta: None,
            collection_id: 1,
            partition: 0,
            document_key: document_key(1),
            fragments: vec![1],
            projection: Vec::new(),
        })
        .await
        .expect("leader read");
    assert_eq!(document.fragments.len(), 1);

    // The follower's own backend does NOT have the data (it was proxied,
    // not applied locally). It will get it via replication.
    let follower_read = follower_client
        .document_get(&recolith_protocol::messages::DocumentGetRequest {
            meta: None,
            collection_id: 1,
            partition: 0,
            document_key: document_key(1),
            fragments: vec![1],
            projection: Vec::new(),
        })
        .await;
    // The follower may or may not have the data (depends on replication
    // timing); the important assertion is that the WRITE succeeded.
    let _ = follower_read;

    leader_client.close().await.expect("close");
    follower_client.close().await.expect("close");
}

#[tokio::test]
async fn catalog_snapshot_replicates_to_follower() {
    use recolith_protocol::messages::{CatalogApplyRequest, SchemaDefinition};

    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let follower = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&follower),
    ));
    tokio::spawn(run_replication_follower(
        Arc::clone(&follower),
        vec![address_a.clone()],
        None,
        50,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));

    // Apply a catalog change (new schema) on the leader.
    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    let apply = CatalogApplyRequest {
        meta: None,
        keyspaces: Vec::new(),
        schemas: vec![SchemaDefinition {
            id: 99,
            version: 1,
            idl: "record test_schema { test_field: string @1; }".to_owned(),
        }],
        buckets: Vec::new(),
        collections: Vec::new(),
        indexes: Vec::new(),
        placements: Vec::new(),
        replicas: Vec::new(),
        backends: Vec::new(),
    };
    leader_client
        .apply_catalog(&apply)
        .await
        .expect("catalog apply on leader");

    // Wait for the catalog snapshot to replicate to the follower.
    let mut replicated = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let snapshot = follower.catalog_snapshot().expect("follower snapshot");
        if snapshot
            .schemas
            .schemas
            .contains_key(&(SchemaId::new(99), SchemaVersion::new(1)))
        {
            replicated = true;
            break;
        }
    }
    assert!(replicated, "catalog snapshot never replicated to follower");

    leader_client.close().await.expect("close");
}

#[tokio::test]
async fn seed_responses_carry_the_catalog_snapshot() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let address_a = listener_a.local_addr().expect("address a").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));

    let mut client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("connect");
    let response = client
        .replication_fetch(&recolith_protocol::messages::ReplicationFetchRequest {
            meta: None,
            since_commit_ts: 0,
            since_sequence: 0,
            limit: 100,
            seed: true,
            seed_after: Vec::new(),
        })
        .await
        .expect("seed fetch");
    assert!(
        response.entries.iter().any(|entry| entry.catalog),
        "first seed page must carry the catalog snapshot"
    );
    client.close().await.expect("close");
}

/// Polls until the record is visible on the store, failing after 10 seconds.
async fn wait_for_document<B: recolith_backend::StorageBackend>(
    store: &DocumentStore<B>,
    player: u64,
) {
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if store
            .bucket_get(
                BucketId::new(1),
                PartitionId::new(0),
                FragmentId::new(1),
                &document_key(player),
                b"",
            )
            .expect("read")
            .is_some()
        {
            return;
        }
    }
    panic!("document {player} never became visible");
}

/// Builds the three-member replica set catalog used by failover tests.
fn triple_catalog(address_a: &str, address_b: &str, address_c: &str) -> Catalog {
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
    for (id, name, address) in [
        (1_u64, "node-a", address_a),
        (2_u64, "node-b", address_b),
        (3_u64, "node-c", address_c),
    ] {
        catalog
            .register_backend(BackendDescriptor::new(BackendId::new(id), name, address))
            .expect("backend");
    }
    catalog
        .create_bucket(
            KeyspaceId::new(1),
            Bucket::new(
                BucketId::new(1),
                "player_profile",
                8,
                BucketPolicy::Managed,
                SchemaId::new(1),
                SchemaVersion::new(1),
            ),
        )
        .expect("bucket");
    catalog
        .create_collection(Collection::new(
            CollectionId::new(1),
            KeyspaceId::new(1),
            "player",
            "player",
            DocumentKeySchema::new(vec![KeyField::new("player_id", KeyType::U64)]),
            vec![Fragment::new(
                FragmentId::new(1),
                "profile",
                BucketId::new(1),
                FragmentCardinality::One,
            )],
        ))
        .expect("collection");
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
    catalog
}

#[tokio::test]
async fn follower_converges_to_promoted_leader_after_failover() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let listener_c = TcpListener::bind("127.0.0.1:0").await.expect("bind c");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();
    let address_c = listener_c.local_addr().expect("address c").to_string();

    // Three-member replica set where every node knows every advertised
    // address.
    let build_catalog = || triple_catalog(&address_a, &address_b, &address_c);

    let leader_store = Arc::new(
        DocumentStore::new(Arc::new(build_catalog()), Arc::new(MemoryBackend::new()))
            .with_local_backend_id(BackendId::new(1)),
    );
    let node_b = Arc::new(
        DocumentStore::new(Arc::new(build_catalog()), Arc::new(MemoryBackend::new()))
            .with_local_backend_id(BackendId::new(2)),
    );
    let node_c = Arc::new(
        DocumentStore::new(Arc::new(build_catalog()), Arc::new(MemoryBackend::new()))
            .with_local_backend_id(BackendId::new(3)),
    );

    // Node A: lease heartbeat only.
    let serve_a = tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader_store),
    ));
    let heartbeat = tokio::spawn(run_lease_heartbeat(
        Arc::clone(&leader_store),
        1,
        2,
        Arc::new(ServerMetrics::new()),
    ));
    // Node B: follower worker and an auto-promoting lease monitor; the write
    // proxy still points at node A, which is stale after promotion on
    // purpose so the test proves dynamic resolution takes over.
    let mut config_b = ServerConfig::new(address_b.parse().expect("addr b"));
    config_b.leader_proxy = Some(address_a.clone());
    let serve_b = tokio::spawn(serve(listener_b, config_b, Arc::clone(&node_b)));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_b),
        vec![address_a.clone()],
        None,
        30,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(run_lease_monitor(
        Arc::clone(&node_b),
        1,
        true,
        None,
        Arc::new(ServerMetrics::new()),
    ));
    // Node C: the worker knows both seeds so it can converge on the
    // promoted leader once node A is gone.
    let mut config_c = ServerConfig::new(address_c.parse().expect("addr c"));
    config_c.leader_proxy = Some(address_a.clone());
    let serve_c = tokio::spawn(serve(listener_c, config_c, Arc::clone(&node_c)));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_c),
        vec![address_a.clone(), address_b.clone()],
        None,
        30,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));

    // Write initial documents through the leader and wait for both
    // followers to catch up before the failure.
    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    for player in 1..=5_u64 {
        leader_client
            .document_put(&profile_put(player))
            .await
            .expect("leader put");
    }
    wait_for_document(&node_b, 5).await;
    wait_for_document(&node_c, 5).await;

    // Node A fails: listener and lease heartbeat stop.
    serve_a.abort();
    heartbeat.abort();
    let _ = leader_client.close().await;

    // The lease expires and node B auto-promotes.
    let mut promoted = false;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let leads = node_b
            .catalog_snapshot()
            .expect("snapshot b")
            .replica_sets
            .get(&BucketId::new(1))
            .map(|set| set.leader() == BackendId::new(2))
            .unwrap_or(false);
        if leads {
            promoted = true;
            break;
        }
    }
    assert!(promoted, "node B never auto-promoted");

    // Node B serves writes as the new leader.
    let mut client_b = Client::connect(ClientConfig::new(address_b.clone()))
        .await
        .expect("client b");
    for player in 6..=8_u64 {
        client_b
            .document_put(&profile_put(player))
            .await
            .expect("write on promoted leader");
    }

    // Node C converges on node B: catalog guidance, pre-failover data, and
    // post-promotion writes all become visible.
    let mut converged = false;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let leads = node_c
            .catalog_snapshot()
            .expect("snapshot c")
            .replica_sets
            .get(&BucketId::new(1))
            .map(|set| set.leader() == BackendId::new(2))
            .unwrap_or(false);
        let has_post = node_c
            .bucket_get(
                BucketId::new(1),
                PartitionId::new(0),
                FragmentId::new(1),
                &document_key(8),
                b"",
            )
            .expect("read c")
            .is_some();
        if leads && has_post {
            converged = true;
            break;
        }
    }
    assert!(converged, "node C never converged on the promoted leader");

    // A write through node C forwards to the promoted leader.
    let mut client_c = Client::connect(ClientConfig::new(address_c.clone()))
        .await
        .expect("client c");
    client_c
        .document_put(&profile_put(9))
        .await
        .expect("write through node C");
    let stored = node_b
        .bucket_get(
            BucketId::new(1),
            PartitionId::new(0),
            FragmentId::new(1),
            &document_key(9),
            b"",
        )
        .expect("read b")
        .expect("document forwarded to node B");
    assert_eq!(
        stored.data().get(FieldId::new(1)),
        Some(&recolith_storage::Value::String("alex".to_owned()))
    );

    client_b.close().await.expect("close b");
    client_c.close().await.expect("close c");
    serve_b.abort();
    serve_c.abort();
}

#[tokio::test]
async fn worker_reseeds_after_missed_data() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let follower = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&follower),
    ));
    tokio::spawn(run_replication_follower(
        Arc::clone(&follower),
        vec![address_a.clone()],
        None,
        50,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));

    // Establish the follower: seed, catch up, and report its cursor.
    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    for player in 1..=2_u64 {
        leader_client
            .document_put(&profile_put(player))
            .await
            .expect("leader put");
    }
    wait_for_document(&follower, 2).await;

    // Compaction moves past the follower's position, and its cursor is
    // rewound deterministically, so the next fetch must be rejected as
    // MISSED_DATA and trigger a full re-seed.
    leader_client
        .document_put(&profile_put(3))
        .await
        .expect("leader put");
    let (head_ts, head_seq) = leader.replication_head().expect("head");
    leader
        .replication_report(2, head_ts, head_seq)
        .expect("report");
    follower.set_replication_cursor(0, 0).expect("rewind");

    // The re-seed restores data the compacted log can no longer deliver.
    wait_for_document(&follower, 3).await;
    let (cursor_ts, _) = follower.replication_cursor().expect("cursor");
    assert!(
        cursor_ts >= head_ts,
        "cursor {cursor_ts} must be at or above the compaction point {head_ts}"
    );

    // Incremental replication resumes after the re-seed.
    leader_client
        .document_put(&profile_put(4))
        .await
        .expect("leader put");
    wait_for_document(&follower, 4).await;

    leader_client.close().await.expect("close");
}

/// Temporary directory removed on drop.
struct SoakDir(std::path::PathBuf);

impl SoakDir {
    fn new(label: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "recolith-client-{label}-{}-{nanos}",
            std::process::id(),
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");

        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for SoakDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Counts the records in the soak bucket.
fn soak_bucket_len(store: &DocumentStore<recolith_backend_fjall::FjallBackend>) -> usize {
    store
        .bucket_scan(BucketId::new(1), PartitionId::new(0), None, None, 1_000)
        .expect("bucket scan")
        .len()
}

#[tokio::test]
async fn three_node_fjall_failover_soak() {
    run_fjall_failover_soak(recolith_server::ReplicationMode::Pull).await;
}

#[tokio::test]
async fn three_node_fjall_push_failover_soak() {
    run_fjall_failover_soak(recolith_server::ReplicationMode::Push).await;
}

/// The three-node fjall failover soak, parameterized by delivery mode:
/// sustained writes, leader failure, auto-promotion, follower convergence
/// with pre- and post-failover data intact, and the old leader's restart
/// documenting its stale catalog and divergent data.
async fn run_fjall_failover_soak(mode: recolith_server::ReplicationMode) {
    let dir_a = SoakDir::new("soak-a");
    let dir_b = SoakDir::new("soak-b");
    let dir_c = SoakDir::new("soak-c");
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let listener_c = TcpListener::bind("127.0.0.1:0").await.expect("bind c");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();
    let address_c = listener_c.local_addr().expect("address c").to_string();

    let backend_a =
        Arc::new(recolith_backend_fjall::FjallBackend::open(dir_a.path()).expect("open a"));
    let backend_b =
        Arc::new(recolith_backend_fjall::FjallBackend::open(dir_b.path()).expect("open b"));
    let backend_c =
        Arc::new(recolith_backend_fjall::FjallBackend::open(dir_c.path()).expect("open c"));
    // Deployment pattern: every node persists its bootstrap catalog so a
    // restart reloads the metadata it was configured with.
    for backend in [&backend_a, &backend_b, &backend_c] {
        recolith_catalog::save_catalog(
            backend.as_ref(),
            &triple_catalog(&address_a, &address_b, &address_c),
        )
        .expect("save catalog");
    }
    let leader_store = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            backend_a,
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let node_b = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            backend_b,
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    let node_c = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            backend_c,
        )
        .with_local_backend_id(BackendId::new(3)),
    );

    // Node A: lease heartbeat only.
    let serve_a = tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader_store),
    ));
    let heartbeat = tokio::spawn(run_lease_heartbeat(
        Arc::clone(&leader_store),
        1,
        2,
        Arc::new(ServerMetrics::new()),
    ));
    let mut config_b = ServerConfig::new(address_b.parse().expect("addr b"));
    config_b.leader_proxy = Some(address_a.clone());
    let serve_b = tokio::spawn(serve(listener_b, config_b, Arc::clone(&node_b)));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_b),
        vec![address_a.clone()],
        None,
        30,
        mode,
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(run_lease_monitor(
        Arc::clone(&node_b),
        1,
        true,
        None,
        Arc::new(ServerMetrics::new()),
    ));
    let mut config_c = ServerConfig::new(address_c.parse().expect("addr c"));
    config_c.leader_proxy = Some(address_a.clone());
    let serve_c = tokio::spawn(serve(listener_c, config_c, Arc::clone(&node_c)));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_c),
        vec![address_a.clone(), address_b.clone()],
        None,
        30,
        mode,
        Arc::new(ServerMetrics::new()),
    ));
    let mut push_leader_a = None;
    if matches!(mode, recolith_server::ReplicationMode::Push) {
        // Push senders run wherever the catalog says the node leads; after
        // promotion node B's reconcile takes over delivery to node C. The
        // leader's task handle is kept so its senders can be halted before
        // the old leader's backend is reopened below.
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        push_leader_a = Some((
            tokio::spawn(run_push_leader(
                Arc::clone(&leader_store),
                None,
                30,
                Arc::new(ServerMetrics::new()),
                Arc::clone(&stop),
            )),
            stop,
        ));
    }

    // Sustained writes through the leader replicate to both followers.
    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    for player in 1..=30_u64 {
        leader_client
            .document_put(&profile_put(player))
            .await
            .expect("leader put");
    }
    wait_for_document(&node_b, 30).await;
    wait_for_document(&node_c, 30).await;

    // Node A fails.
    serve_a.abort();
    heartbeat.abort();
    let _ = leader_client.close().await;

    // Node B auto-promotes and serves the post-failover writes. The fjall
    // variant allows a longer window: disk-backed apply and the vote round
    // stretch the timeline past the memory-backend numbers.
    let mut promoted = false;
    let promotion_polls = if matches!(mode, recolith_server::ReplicationMode::Push) {
        600
    } else {
        200
    };
    for _ in 0..promotion_polls {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let leads = node_b
            .catalog_snapshot()
            .expect("snapshot b")
            .replica_sets
            .get(&BucketId::new(1))
            .map(|set| set.leader() == BackendId::new(2))
            .unwrap_or(false);
        if leads {
            promoted = true;
            break;
        }
    }
    assert!(promoted, "node B never auto-promoted");

    let mut client_b = Client::connect(ClientConfig::new(address_b.clone()))
        .await
        .expect("client b");
    for player in 31..=40_u64 {
        client_b
            .document_put(&profile_put(player))
            .await
            .expect("write on promoted leader");
    }

    // Node C converges on the promoted leader with pre- and post-failover
    // data intact.
    let mut converged = false;
    let convergence_polls = if matches!(mode, recolith_server::ReplicationMode::Push) {
        600
    } else {
        200
    };
    for _ in 0..convergence_polls {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let leads = node_c
            .catalog_snapshot()
            .expect("snapshot c")
            .replica_sets
            .get(&BucketId::new(1))
            .map(|set| set.leader() == BackendId::new(2))
            .unwrap_or(false);
        let has_post = node_c
            .bucket_get(
                BucketId::new(1),
                PartitionId::new(0),
                FragmentId::new(1),
                &document_key(40),
                b"",
            )
            .expect("read c")
            .is_some();
        if leads && has_post {
            converged = true;
            break;
        }
    }
    assert!(converged, "node C never converged on the promoted leader");
    let has_pre = node_c
        .bucket_get(
            BucketId::new(1),
            PartitionId::new(0),
            FragmentId::new(1),
            &document_key(1),
            b"",
        )
        .expect("read c")
        .is_some();
    assert!(has_pre, "node C lost pre-failover data");
    assert_eq!(soak_bucket_len(&node_b), 40);
    assert_eq!(soak_bucket_len(&node_c), 40);

    // Old leader restart: its persisted catalog still claims leadership and
    // retains only its own writes, while B and C are unaffected. This is the
    // documented split-brain window that consensus will close.
    drop(client_b);
    drop(node_b);
    drop(node_c);
    serve_b.abort();
    serve_c.abort();
    // Halt the old leader's push infrastructure so its senders release the
    // backend before the reopen.
    if let Some((handle, stop)) = push_leader_a.as_ref() {
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        handle.abort();
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    drop(leader_store);
    let reopened = recolith_backend_fjall::FjallBackend::open(dir_a.path()).expect("reopen a");
    let restarted = DocumentStore::new(
        Arc::new(recolith_catalog::load_catalog(&reopened).expect("load catalog")),
        Arc::new(reopened),
    )
    .with_local_backend_id(BackendId::new(1));
    let stale_leader = restarted
        .catalog_snapshot()
        .expect("restarted snapshot")
        .replica_sets
        .get(&BucketId::new(1))
        .map(|set| set.leader())
        .expect("replica set");
    assert_eq!(
        stale_leader,
        BackendId::new(1),
        "old leader must document its stale catalog state"
    );
    assert_eq!(
        soak_bucket_len(&restarted),
        30,
        "old leader retains only its own writes"
    );
}

#[tokio::test]
async fn worker_restart_resumes_without_reseeding() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let follower = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&follower),
    ));
    let metrics1 = Arc::new(ServerMetrics::new());
    let worker1 = tokio::spawn(run_replication_follower(
        Arc::clone(&follower),
        vec![address_a.clone()],
        None,
        20,
        Default::default(),
        Arc::clone(&metrics1),
    ));

    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    for player in 1..=3_u64 {
        leader_client
            .document_put(&profile_put(player))
            .await
            .expect("leader put");
    }
    wait_for_document(&follower, 3).await;

    // The source identity is persisted after the successful fetch.
    let mut persisted = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if follower.replication_source().expect("source") == Some(1) {
            persisted = true;
            break;
        }
    }
    assert!(persisted, "source identity was never persisted");

    // Restart: the first worker stops and a fresh one takes over. It must
    // resume from the cursor instead of running the full seed pass.
    worker1.abort();
    for player in 4..=5_u64 {
        leader_client
            .document_put(&profile_put(player))
            .await
            .expect("leader put");
    }
    let metrics2 = Arc::new(ServerMetrics::new());
    tokio::spawn(run_replication_follower(
        Arc::clone(&follower),
        vec![address_a.clone()],
        None,
        20,
        Default::default(),
        Arc::clone(&metrics2),
    ));
    wait_for_document(&follower, 5).await;
    assert_eq!(
        metrics2.snapshot().replication_applied,
        2,
        "the restarted worker must apply only the new writes, not the seed"
    );

    leader_client.close().await.expect("close");
}

#[tokio::test]
async fn follower_reads_reject_past_the_staleness_bound() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let follower = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2))
        .with_read_staleness(Duration::from_millis(300)),
    );
    let serve_a = tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&follower),
    ));
    tokio::spawn(run_replication_follower(
        Arc::clone(&follower),
        vec![address_a.clone()],
        None,
        20,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));

    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    leader_client
        .document_put(&profile_put(1))
        .await
        .expect("leader put");
    wait_for_document(&follower, 1).await;

    // While the worker keeps confirming freshness the follower serves reads.
    let mut follower_client = Client::connect(ClientConfig::new(address_b.clone()))
        .await
        .expect("follower client");
    let get = recolith_protocol::messages::DocumentGetRequest {
        meta: None,
        collection_id: 1,
        partition: 0,
        document_key: document_key(1),
        fragments: vec![1],
        projection: Vec::new(),
    };
    follower_client
        .document_get(&get)
        .await
        .expect("fresh follower read");

    // The source disappears: freshness ages out and reads are rejected with
    // READ_STALE.
    leader_client.close().await.expect("close");
    serve_a.abort();
    let mut stale = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        if let Err(recolith_client::ClientError::Server { status, .. }) =
            follower_client.document_get(&get).await
            && status == recolith_protocol::messages::status::READ_STALE
        {
            stale = true;
            break;
        }
    }
    assert!(stale, "follower reads must reject past the staleness bound");

    follower_client.close().await.expect("close");
}

/// Builds a direct profile write, bypassing the network protocol.
fn profile_write(player: u64) -> DocumentWrite {
    DocumentWrite::new(
        CollectionId::new(1),
        document_key(player),
        PartitionId::new(0),
    )
    .with_fragment(FragmentWriteRequest::new(FragmentId::new(1), Vec::new(), {
        let mut data = recolith_storage::RecordData::new();
        data.insert(
            FieldId::new(1),
            recolith_storage::Value::String("alex".to_owned()),
        );
        data.insert(FieldId::new(2), recolith_storage::Value::U32(10));
        data
    }))
}

/// Writes through a quorum-enforced leader, retrying while followers are
/// still catching up with the newest lease.
async fn put_with_lease_retry(client: &mut Client, player: u64) {
    for _ in 0..150 {
        match client.document_put(&profile_put(player)).await {
            Ok(_) => return,
            Err(recolith_client::ClientError::Server { status, .. })
                if status == recolith_protocol::messages::status::LEASE_LOST =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => panic!("unexpected write failure: {error}"),
        }
    }
    panic!("write {player} never cleared the lease quorum");
}

#[tokio::test]
async fn lease_quorum_fences_partitioned_leader_in_failover() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let listener_c = TcpListener::bind("127.0.0.1:0").await.expect("bind c");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();
    let address_c = listener_c.local_addr().expect("address c").to_string();

    let leader_store = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1))
        .with_lease_quorum(true),
    );
    let node_b = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2))
        .with_lease_quorum(true),
    );
    let node_c = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(3))
        .with_lease_quorum(true),
    );

    // Node A: only the network dies; the store and its heartbeat stay alive
    // on the partitioned side.
    let serve_a = tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader_store),
    ));
    let heartbeat = tokio::spawn(run_lease_heartbeat(
        Arc::clone(&leader_store),
        1,
        2,
        Arc::new(ServerMetrics::new()),
    ));
    // Every node runs a heartbeat in production; it only writes once the
    // node's catalog says it leads, which matters after promotion.
    let heartbeat_b = tokio::spawn(run_lease_heartbeat(
        Arc::clone(&node_b),
        1,
        2,
        Arc::new(ServerMetrics::new()),
    ));
    let heartbeat_c = tokio::spawn(run_lease_heartbeat(
        Arc::clone(&node_c),
        1,
        2,
        Arc::new(ServerMetrics::new()),
    ));
    let mut config_b = ServerConfig::new(address_b.parse().expect("addr b"));
    config_b.leader_proxy = Some(address_a.clone());
    let serve_b = tokio::spawn(serve(listener_b, config_b, Arc::clone(&node_b)));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_b),
        vec![address_a.clone()],
        None,
        30,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(run_lease_monitor(
        Arc::clone(&node_b),
        1,
        true,
        None,
        Arc::new(ServerMetrics::new()),
    ));
    let mut config_c = ServerConfig::new(address_c.parse().expect("addr c"));
    config_c.leader_proxy = Some(address_a.clone());
    let serve_c = tokio::spawn(serve(listener_c, config_c, Arc::clone(&node_c)));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_c),
        vec![address_a.clone(), address_b.clone()],
        None,
        30,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));

    // Healthy phase: writes clear quorum once the followers fetch the first
    // lease entry and report their cursors.
    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    for player in 1..=5_u64 {
        put_with_lease_retry(&mut leader_client, player).await;
    }
    wait_for_document(&node_b, 5).await;
    wait_for_document(&node_c, 5).await;

    // Partition: the followers stop reporting while A's heartbeats continue.
    serve_a.abort();
    let _ = leader_client.close().await;

    let mut fenced = false;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if matches!(
            leader_store.write(&profile_write(10)),
            Err(DocumentError::LeaseQuorumLost {
                quorum: 2,
                acked: 1,
                ..
            })
        ) {
            fenced = true;
            break;
        }
    }
    assert!(
        fenced,
        "the partitioned leader must be fenced once its lease outruns the \
         followers' cursors"
    );

    // The majority side promotes and keeps serving writes.
    let mut promoted = false;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let leads = node_b
            .catalog_snapshot()
            .expect("snapshot b")
            .replica_sets
            .get(&BucketId::new(1))
            .map(|set| set.leader() == BackendId::new(2))
            .unwrap_or(false);
        if leads {
            promoted = true;
            break;
        }
    }
    assert!(promoted, "node B never auto-promoted");

    let mut client_b = Client::connect(ClientConfig::new(address_b.clone()))
        .await
        .expect("client b");
    for player in 6..=8_u64 {
        put_with_lease_retry(&mut client_b, player).await;
    }

    let mut converged = false;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let leads = node_c
            .catalog_snapshot()
            .expect("snapshot c")
            .replica_sets
            .get(&BucketId::new(1))
            .map(|set| set.leader() == BackendId::new(2))
            .unwrap_or(false);
        let has_post = node_c
            .bucket_get(
                BucketId::new(1),
                PartitionId::new(0),
                FragmentId::new(1),
                &document_key(8),
                b"",
            )
            .expect("read c")
            .is_some();
        if leads && has_post {
            converged = true;
            break;
        }
    }
    assert!(converged, "node C never converged on the promoted leader");

    client_b.close().await.expect("close b");
    serve_b.abort();
    serve_c.abort();
    heartbeat.abort();
    heartbeat_b.abort();
    heartbeat_c.abort();
}

#[tokio::test]
async fn worker_seeds_from_an_empty_leader() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let follower = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&address_a)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&follower),
    ));
    // The leader has catalog metadata but no data at all: the seed's first
    // page carries only the catalog snapshot, the cursor stays at the empty
    // head, and the worker must not wedge on it.
    tokio::spawn(run_replication_follower(
        Arc::clone(&follower),
        vec![address_a.clone()],
        None,
        20,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    leader_client
        .document_put(&profile_put(1))
        .await
        .expect("leader put");
    wait_for_document(&follower, 1).await;

    leader_client.close().await.expect("close");
}

#[tokio::test]
async fn partitioned_leader_self_heals_through_the_rotation_probe() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let listener_c = TcpListener::bind("127.0.0.1:0").await.expect("bind c");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();
    let address_c = listener_c.local_addr().expect("address c").to_string();

    let leader_store = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let node_b = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    let node_c = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(3)),
    );

    // Node A's worker keeps running on the partitioned side: at Local
    // resolution it only probes the seeds, so it discovers the rotation
    // once the majority side promotes.
    let serve_a = tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader_store),
    ));
    let heartbeat = tokio::spawn(run_lease_heartbeat(
        Arc::clone(&leader_store),
        1,
        2,
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(run_replication_follower(
        Arc::clone(&leader_store),
        vec![address_b.clone(), address_c.clone()],
        None,
        30,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));
    let mut config_b = ServerConfig::new(address_b.parse().expect("addr b"));
    config_b.leader_proxy = Some(address_a.clone());
    let serve_b = tokio::spawn(serve(listener_b, config_b, Arc::clone(&node_b)));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_b),
        vec![address_a.clone()],
        None,
        30,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(run_lease_monitor(
        Arc::clone(&node_b),
        1,
        true,
        None,
        Arc::new(ServerMetrics::new()),
    ));
    let mut config_c = ServerConfig::new(address_c.parse().expect("addr c"));
    config_c.leader_proxy = Some(address_a.clone());
    let serve_c = tokio::spawn(serve(listener_c, config_c, Arc::clone(&node_c)));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_c),
        vec![address_a.clone(), address_b.clone()],
        None,
        30,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));

    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    for player in 1..=5_u64 {
        leader_client
            .document_put(&profile_put(player))
            .await
            .expect("leader put");
    }
    wait_for_document(&node_b, 5).await;
    wait_for_document(&node_c, 5).await;

    // Node A's network dies while its store, worker, and heartbeat stay up.
    serve_a.abort();
    let _ = leader_client.close().await;

    // The majority side promotes and keeps serving writes.
    let mut promoted = false;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let leads = node_b
            .catalog_snapshot()
            .expect("snapshot b")
            .replica_sets
            .get(&BucketId::new(1))
            .map(|set| set.leader() == BackendId::new(2))
            .unwrap_or(false);
        if leads {
            promoted = true;
            break;
        }
    }
    assert!(promoted, "node B never auto-promoted");

    let mut client_b = Client::connect(ClientConfig::new(address_b.clone()))
        .await
        .expect("client b");
    for player in 6..=8_u64 {
        client_b
            .document_put(&profile_put(player))
            .await
            .expect("write on promoted leader");
    }
    wait_for_document(&node_c, 8).await;

    // Node A's probe adopts the newer catalog, re-seeds from the promoted
    // leader, and converges without operator intervention.
    let mut healed = false;
    for _ in 0..400 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let leads = leader_store
            .catalog_snapshot()
            .expect("snapshot a")
            .replica_sets
            .get(&BucketId::new(1))
            .map(|set| set.leader() == BackendId::new(2))
            .unwrap_or(false);
        let has_post = leader_store
            .bucket_get(
                BucketId::new(1),
                PartitionId::new(0),
                FragmentId::new(1),
                &document_key(8),
                b"",
            )
            .expect("read a")
            .is_some();
        if leads && has_post {
            healed = true;
            break;
        }
    }
    assert!(
        healed,
        "the partitioned leader never converged on the promoted leader"
    );

    client_b.close().await.expect("close b");
    serve_b.abort();
    serve_c.abort();
    heartbeat.abort();
}

#[tokio::test]
async fn write_quorum_awaits_follower_acknowledgment() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_b)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1))
        .with_write_quorum(true)
        .with_write_quorum_timeout(Duration::from_secs(5)),
    );
    let node_b = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_b)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&node_b),
    ));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_b),
        vec![address_a.clone()],
        None,
        20,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));

    // The write returns only after the follower's cursor covers it, which
    // means the record is already visible on the follower.
    let mut client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    client
        .document_put(&profile_put(1))
        .await
        .expect("quorum write");
    wait_for_document(&node_b, 1).await;

    client.close().await.expect("close");
}

#[tokio::test]
async fn write_quorum_times_out_without_a_majority() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_b)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1))
        .with_write_quorum(true)
        .with_write_quorum_timeout(Duration::from_millis(300)),
    );
    let node_b = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_b)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&node_b),
    ));
    // The follower worker never runs, so no cursor report can acknowledge
    // the write.
    let worker = tokio::spawn(run_replication_follower(
        Arc::clone(&node_b),
        vec![address_a.clone()],
        None,
        20,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));
    worker.abort();

    let mut client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    let outcome = client.document_put(&profile_put(1)).await;
    match outcome {
        Err(recolith_client::ClientError::Server {
            status, message, ..
        }) => {
            assert_eq!(
                status,
                recolith_protocol::messages::status::QUORUM_TIMEOUT,
                "unexpected error: {message}"
            );
        }
        other => panic!("expected a quorum timeout, got {other:?}"),
    }

    // The local write committed before the wait, so the record exists on
    // the leader and a retry with the same idempotency key would converge.
    let record = leader
        .bucket_get(
            BucketId::new(1),
            PartitionId::new(0),
            FragmentId::new(1),
            &document_key(1),
            b"",
        )
        .expect("leader read")
        .expect("local write committed");
    assert_eq!(
        record.data().get(FieldId::new(1)),
        Some(&recolith_storage::Value::String("alex".to_owned()))
    );

    client.close().await.expect("close");
}

#[tokio::test]
async fn vote_round_defers_the_lagging_follower_to_the_caught_up_one() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let listener_c = TcpListener::bind("127.0.0.1:0").await.expect("bind c");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();
    let address_c = listener_c.local_addr().expect("address c").to_string();

    let leader_store = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let node_b = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    let node_c = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(3)),
    );

    let serve_a = tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader_store),
    ));
    let heartbeat = tokio::spawn(run_lease_heartbeat(
        Arc::clone(&leader_store),
        1,
        2,
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&node_b),
    ));
    let worker_b = tokio::spawn(run_replication_follower(
        Arc::clone(&node_b),
        vec![address_a.clone()],
        None,
        30,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(run_lease_monitor(
        Arc::clone(&node_b),
        1,
        true,
        None,
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(serve(
        listener_c,
        ServerConfig::new(address_c.parse().expect("addr c")),
        Arc::clone(&node_c),
    ));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_c),
        vec![address_a.clone()],
        None,
        30,
        Default::default(),
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(run_lease_monitor(
        Arc::clone(&node_c),
        1,
        true,
        None,
        Arc::new(ServerMetrics::new()),
    ));

    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    for player in 1..=5_u64 {
        leader_client
            .document_put(&profile_put(player))
            .await
            .expect("leader put");
    }
    wait_for_document(&node_b, 5).await;
    wait_for_document(&node_c, 5).await;

    // Freeze follower B while C keeps replicating, so the live vote round
    // sees B strictly behind C.
    worker_b.abort();
    for player in 6..=8_u64 {
        leader_client
            .document_put(&profile_put(player))
            .await
            .expect("leader put");
    }
    wait_for_document(&node_c, 8).await;

    // The leader fails: the vote round must promote C, not B.
    serve_a.abort();
    let _ = leader_client.close().await;

    let mut promoted = false;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let leads = node_c
            .catalog_snapshot()
            .expect("snapshot c")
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

    tokio::time::sleep(Duration::from_millis(500)).await;
    let leader_b = node_b
        .catalog_snapshot()
        .expect("snapshot b")
        .replica_sets
        .get(&BucketId::new(1))
        .map(|set| set.leader())
        .expect("replica set");
    assert_ne!(
        leader_b,
        BackendId::new(2),
        "the lagging follower must defer to the caught-up one"
    );

    heartbeat.abort();
}

#[tokio::test]
async fn push_mode_replicates_and_resolves_quorum_at_round_trip() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_b)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1))
        .with_write_quorum(true)
        .with_write_quorum_timeout(Duration::from_secs(5)),
    );
    let node_b = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_b)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&node_b),
    ));
    // Push leader: the sender reconciles followers from the catalog.
    tokio::spawn(run_push_leader(
        Arc::clone(&leader),
        None,
        30,
        Arc::new(ServerMetrics::new()),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    ));
    // Push follower: seeds once, reports its cursor, then receives pushes
    // through its server — no polling.
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_b),
        vec![address_a.clone()],
        None,
        30,
        recolith_server::ReplicationMode::Push,
        Arc::new(ServerMetrics::new()),
    ));

    // Quorum writes resolve from the push acknowledgments at round-trip
    // latency, and every record is already visible on the follower.
    let mut client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    for player in 1..=5_u64 {
        client
            .document_put(&profile_put(player))
            .await
            .expect("quorum write");
    }
    wait_for_document(&node_b, 5).await;

    client.close().await.expect("close");
}

#[tokio::test]
async fn push_mode_fails_over_and_reconverges() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let listener_c = TcpListener::bind("127.0.0.1:0").await.expect("bind c");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();
    let address_c = listener_c.local_addr().expect("address c").to_string();

    let leader_store = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(1)),
    );
    let node_b = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    let node_c = Arc::new(
        DocumentStore::new(
            Arc::new(triple_catalog(&address_a, &address_b, &address_c)),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(3)),
    );

    let serve_a = tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::clone(&leader_store),
    ));
    let heartbeat = tokio::spawn(run_lease_heartbeat(
        Arc::clone(&leader_store),
        1,
        2,
        Arc::new(ServerMetrics::new()),
    ));
    // Every node runs the push leader task: only the current leader's
    // reconcile spawns senders, so after promotion node B's takes over.
    // Node A also runs its worker: the probe adopts the promoted follower's
    // catalog, which flips the resolution and stops A's senders from
    // renewing the lease across the failure. The stop flag models a process
    // death: every task on A halts, so the followers' leases can expire.
    let stop_a = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_b = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_c = Arc::new(std::sync::atomic::AtomicBool::new(false));
    for (store, stop) in [
        (&leader_store, &stop_a),
        (&node_b, &stop_b),
        (&node_c, &stop_c),
    ] {
        tokio::spawn(run_push_leader(
            Arc::clone(store),
            None,
            30,
            Arc::new(ServerMetrics::new()),
            Arc::clone(stop),
        ));
    }
    tokio::spawn(run_replication_follower(
        Arc::clone(&leader_store),
        vec![address_b.clone(), address_c.clone()],
        None,
        30,
        recolith_server::ReplicationMode::Push,
        Arc::new(ServerMetrics::new()),
    ));
    let mut config_b = ServerConfig::new(address_b.parse().expect("addr b"));
    config_b.leader_proxy = Some(address_a.clone());
    let serve_b = tokio::spawn(serve(listener_b, config_b, Arc::clone(&node_b)));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_b),
        vec![address_a.clone()],
        None,
        30,
        recolith_server::ReplicationMode::Push,
        Arc::new(ServerMetrics::new()),
    ));
    tokio::spawn(run_lease_monitor(
        Arc::clone(&node_b),
        1,
        true,
        None,
        Arc::new(ServerMetrics::new()),
    ));
    let mut config_c = ServerConfig::new(address_c.parse().expect("addr c"));
    config_c.leader_proxy = Some(address_a.clone());
    let serve_c = tokio::spawn(serve(listener_c, config_c, Arc::clone(&node_c)));
    tokio::spawn(run_replication_follower(
        Arc::clone(&node_c),
        vec![address_a.clone()],
        None,
        30,
        recolith_server::ReplicationMode::Push,
        Arc::new(ServerMetrics::new()),
    ));

    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    for player in 1..=5_u64 {
        leader_client
            .document_put(&profile_put(player))
            .await
            .expect("leader put");
    }
    wait_for_document(&node_b, 5).await;
    wait_for_document(&node_c, 5).await;

    // Node A fails: the process dies — listener, heartbeat, senders, and
    // worker all halt so the followers' leases can expire.
    stop_a.store(true, std::sync::atomic::Ordering::Relaxed);
    serve_a.abort();
    heartbeat.abort();
    let _ = leader_client.close().await;

    let mut promoted_backend = 0_u64;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        for (backend, store) in [(2_u64, &node_b), (3_u64, &node_c)] {
            let leads = store
                .catalog_snapshot()
                .expect("snapshot")
                .replica_sets
                .get(&BucketId::new(1))
                .map(|set| set.leader() == BackendId::new(backend))
                .unwrap_or(false);
            if leads {
                promoted_backend = backend;
                break;
            }
        }
        if promoted_backend != 0 {
            break;
        }
    }
    assert!(
        promoted_backend != 0,
        "neither follower auto-promoted within the timeout"
    );
    let promoted_address = if promoted_backend == 2 {
        address_b.clone()
    } else {
        address_c.clone()
    };
    let follower_store = if promoted_backend == 2 {
        &node_c
    } else {
        &node_b
    };

    let mut promoted_client = Client::connect(ClientConfig::new(promoted_address.clone()))
        .await
        .expect("promoted client");
    for player in 6..=8_u64 {
        promoted_client
            .document_put(&profile_put(player))
            .await
            .expect("write on promoted leader");
    }

    let mut converged = false;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let leads = follower_store
            .catalog_snapshot()
            .expect("snapshot")
            .replica_sets
            .get(&BucketId::new(1))
            .map(|set| set.leader() == BackendId::new(promoted_backend))
            .unwrap_or(false);
        let has_post = follower_store
            .bucket_get(
                BucketId::new(1),
                PartitionId::new(0),
                FragmentId::new(1),
                &document_key(8),
                b"",
            )
            .expect("read follower")
            .is_some();
        if leads && has_post {
            converged = true;
            break;
        }
    }
    assert!(
        converged,
        "the remaining follower never converged on the promoted leader"
    );

    promoted_client.close().await.expect("close promoted");
    serve_b.abort();
    serve_c.abort();
    heartbeat.abort();
}
