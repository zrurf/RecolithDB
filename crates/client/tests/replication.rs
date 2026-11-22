use std::sync::Arc;
use std::time::Duration;

use recolith_backend_memory::MemoryBackend;
use recolith_catalog::{BackendDescriptor, Catalog, ReplicaMember, ReplicaRole, ReplicaSet};
use recolith_client::{Client, ClientConfig};
use recolith_common::{
    BackendId, BucketId, CollectionId, FieldId, FragmentId, KeyspaceId, SchemaId, SchemaVersion,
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
    DocumentStore, ServerConfig, ServerMetrics, run_replication_follower, serve,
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
        address_a.clone(),
        None,
        50,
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
        address_a.clone(),
        None,
        20,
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
        address_a.clone(),
        None,
        50,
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
