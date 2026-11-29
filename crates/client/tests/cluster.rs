use std::sync::Arc;

use recolith_backend_memory::MemoryBackend;
use recolith_catalog::{
    BackendDescriptor, BucketPlacement, Catalog, ReplicaMember, ReplicaRole, ReplicaSet,
};
use recolith_client::{Client, ClientConfig, ClusterClient};
use recolith_common::{
    BackendId, BucketId, CollectionId, FieldId, FragmentId, KeyspaceId, SchemaId, SchemaVersion,
};
use recolith_model::{
    Bucket, BucketPolicy, Collection, DocumentKeySchema, Fragment, FragmentCardinality, KeyField,
    KeyType, KeyValue, Keyspace,
};
use recolith_protocol::messages::{
    BucketGetRequest, BucketPutRequest, BucketRecordId, DocumentGetRequest, DocumentPutRequest,
    FieldValue, FragmentPayload, RequestMeta, Value, value,
};
use recolith_schema::{Field, RecordSchema, Type};
use recolith_server::{DocumentStore, ServerConfig, serve};
use tokio::net::TcpListener;

fn catalog(backends: &[(u64, String)]) -> Catalog {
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
    for (backend_id, address) in backends {
        catalog
            .register_backend(BackendDescriptor::new(
                BackendId::new(*backend_id),
                format!("node-{backend_id}"),
                address.clone(),
            ))
            .expect("backend");
    }
    catalog
        .create_bucket(
            KeyspaceId::new(1),
            Bucket::new(
                BucketId::new(1),
                "replicated",
                8,
                BucketPolicy::Managed,
                SchemaId::new(1),
                SchemaVersion::new(1),
            ),
        )
        .expect("replicated bucket");
    catalog
        .create_bucket(
            KeyspaceId::new(1),
            Bucket::new(
                BucketId::new(2),
                "placed",
                8,
                BucketPolicy::Managed,
                SchemaId::new(1),
                SchemaVersion::new(1),
            ),
        )
        .expect("placed bucket");
    catalog
        .create_bucket(
            KeyspaceId::new(1),
            Bucket::new(
                BucketId::new(3),
                "free",
                8,
                BucketPolicy::Raw,
                SchemaId::new(1),
                SchemaVersion::new(1),
            ),
        )
        .expect("raw bucket");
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
        .place_bucket(BucketPlacement::new(
            BucketId::new(2),
            BackendId::new(2),
            "us-west",
            8,
        ))
        .expect("placement");
    catalog
        .create_collection(Collection::new(
            CollectionId::new(1),
            KeyspaceId::new(1),
            "single",
            "single",
            DocumentKeySchema::new(vec![KeyField::new("player_id", KeyType::U64)]),
            vec![Fragment::new(
                FragmentId::new(1),
                "profile",
                BucketId::new(1),
                FragmentCardinality::One,
            )],
        ))
        .expect("single collection");
    catalog
        .create_collection(Collection::new(
            CollectionId::new(2),
            KeyspaceId::new(1),
            "mixed",
            "mixed",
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
        .expect("mixed collection");

    catalog
}

fn document_key(player: u64) -> Vec<u8> {
    recolith_storage::encode_document_key(
        &DocumentKeySchema::new(vec![KeyField::new("player_id", KeyType::U64)]),
        &[KeyValue::U64(player)],
    )
    .expect("document key")
}

fn profile_put(player: u64, collection_id: u64, name: &str) -> DocumentPutRequest {
    let fields = vec![
        FieldValue {
            field_id: 1,
            value: Some(Value {
                kind: Some(value::Kind::StringValue(name.to_owned())),
            }),
        },
        FieldValue {
            field_id: 2,
            value: Some(Value {
                kind: Some(value::Kind::U32Value(10)),
            }),
        },
    ];
    let mut request = DocumentPutRequest {
        meta: Some(RequestMeta {
            idempotency_key: format!("cluster-{player}-{collection_id}").into_bytes(),
            ..Default::default()
        }),
        collection_id,
        partition: 0,
        document_key: document_key(player),
        fragments: vec![FragmentPayload {
            fragment_id: 1,
            subkey: Vec::new(),
            fields,
            if_match: None,
        }],
        ttl_seconds: None,
    };
    if collection_id == 2 {
        let event = vec![FieldValue {
            field_id: 1,
            value: Some(Value {
                kind: Some(value::Kind::StringValue("click".to_owned())),
            }),
        }];
        request.fragments.push(FragmentPayload {
            fragment_id: 2,
            subkey: b"e1".to_vec(),
            fields: event,
            if_match: None,
        });
    }
    request
}

fn bucket_record(bucket_id: u64, fragment: u32, key: &[u8]) -> BucketRecordId {
    BucketRecordId {
        bucket_id,
        partition: 0,
        fragment_id: fragment,
        document_key: key.to_vec(),
        subkey: Vec::new(),
        keyspace: None,
        bucket_name: None,
    }
}

#[tokio::test]
async fn routes_operations_to_the_serving_backend() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader_backend = Arc::new(MemoryBackend::new());
    let follower_backend = Arc::new(MemoryBackend::new());
    let leader_store = DocumentStore::new(
        Arc::new(catalog(&[(1, address_a.clone()), (2, address_b.clone())])),
        leader_backend.clone(),
    )
    .with_local_backend_id(BackendId::new(1));
    let follower_store = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&[(1, address_a.clone()), (2, address_b.clone())])),
            follower_backend.clone(),
        )
        .with_local_backend_id(BackendId::new(2)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::new(leader_store),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&follower_store),
    ));
    tokio::spawn(recolith_server::run_replication_follower(
        Arc::clone(&follower_store),
        vec![address_a.clone()],
        None,
        50,
        Default::default(),
        Arc::new(recolith_server::ServerMetrics::new()),
    ));

    // Discovery runs through the follower seed; the leader connection is
    // established from the advertised descriptor address.
    let mut cluster =
        ClusterClient::connect(ClientConfig::new(address_b.clone()), address_b.clone())
            .await
            .expect("cluster connect");
    assert_eq!(cluster.local_backend_id(), 2);
    assert_eq!(cluster.topology().backends.len(), 2);

    let mut leader_client = Client::connect(ClientConfig::new(address_a.clone()))
        .await
        .expect("leader client");
    let mut follower_client = Client::connect(ClientConfig::new(address_b.clone()))
        .await
        .expect("follower client");

    // A bucket write by name routes to the replica-set leader on server A.
    let put = BucketPutRequest {
        meta: None,
        id: Some(BucketRecordId {
            bucket_id: 0,
            partition: 0,
            fragment_id: 1,
            document_key: b"k1".to_vec(),
            subkey: Vec::new(),
            keyspace: Some("game".to_owned()),
            bucket_name: Some("replicated".to_owned()),
        }),
        fields: vec![
            FieldValue {
                field_id: 1,
                value: Some(Value {
                    kind: Some(value::Kind::StringValue("hello".to_owned())),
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
    };
    cluster.bucket_put(&put).await.expect("routed bucket put");

    let get = BucketGetRequest {
        meta: None,
        id: Some(bucket_record(1, 1, b"k1")),
    };
    assert!(
        leader_client
            .bucket_get(&get)
            .await
            .expect("leader read")
            .record
            .is_some()
    );
    // Wait for the replication worker to deliver the record to server B —
    // an immediate read may already see it when the worker's poll lands
    // first, so only the eventual arrival is asserted.
    let mut replicated = false;
    for _ in 0..40 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        if follower_client
            .bucket_get(&get)
            .await
            .expect("follower read")
            .record
            .is_some()
        {
            replicated = true;
            break;
        }
    }
    assert!(replicated, "replication never reached the follower");

    // With follower reads allowed, the cluster client routes to server B and
    // observes the replicated data.
    cluster.set_read_preference(recolith_client::ReadPreference::FollowersAllowed);
    let routed = cluster
        .bucket_get(&BucketGetRequest {
            meta: None,
            id: Some(bucket_record(1, 1, b"k1")),
        })
        .await
        .expect("follower-routed read");
    assert!(routed.record.is_some());

    // A document on a single-fragment collection routes to the leader too.
    cluster
        .document_put(&profile_put(1, 1, "alex"))
        .await
        .expect("routed document put");
    let document = leader_client
        .document_get(&DocumentGetRequest {
            meta: None,
            collection_id: 1,
            partition: 0,
            document_key: document_key(1),
            fragments: vec![1],
            projection: Vec::new(),
        })
        .await
        .expect("leader document read");
    assert_eq!(document.fragments.len(), 1);
    // Follower-routed document reads may reach server B before it has
    // applied the write; wait for the replication to land first.
    for _ in 0..40 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let replicated_document = follower_client
            .document_get(&DocumentGetRequest {
                meta: None,
                collection_id: 1,
                partition: 0,
                document_key: document_key(1),
                fragments: vec![1],
                projection: Vec::new(),
            })
            .await
            .expect("follower document read");
        if replicated_document.fragments.len() == 1 {
            break;
        }
    }
    let routed_document = cluster
        .document_get(&DocumentGetRequest {
            meta: None,
            collection_id: 1,
            partition: 0,
            document_key: document_key(1),
            fragments: vec![1],
            projection: Vec::new(),
        })
        .await
        .expect("cluster document read");
    assert_eq!(routed_document.fragments.len(), 1);

    // A document spanning two constrained buckets cannot be routed.
    let spanning = cluster
        .document_put(&profile_put(2, 2, "bob"))
        .await
        .expect_err("spanning write must be rejected");
    assert!(
        spanning
            .to_string()
            .contains("spans multiple leader backends"),
        "unexpected error: {spanning}"
    );

    // An unplaced bucket routes to the local backend (server B).
    let free_put = BucketPutRequest {
        meta: None,
        id: Some(bucket_record(3, 9, b"f1")),
        fields: vec![FieldValue {
            field_id: 1,
            value: Some(Value {
                kind: Some(value::Kind::StringValue("free".to_owned())),
            }),
        }],
        if_match: None,
    };
    cluster.bucket_put(&free_put).await.expect("unplaced put");
    let free_get = follower_client
        .bucket_get(&BucketGetRequest {
            meta: None,
            id: Some(bucket_record(3, 9, b"f1")),
        })
        .await
        .expect("follower free read");
    assert!(free_get.record.is_some());
    assert!(
        leader_client
            .bucket_get(&BucketGetRequest {
                meta: None,
                id: Some(bucket_record(3, 9, b"f1")),
            })
            .await
            .expect("leader free read")
            .record
            .is_none()
    );

    cluster.close().await.expect("close cluster");
    leader_client.close().await.expect("close leader");
    follower_client.close().await.expect("close follower");
}

#[tokio::test]
async fn stale_follower_reads_fall_back_to_the_leader() {
    let listener_a = TcpListener::bind("127.0.0.1:0").await.expect("bind a");
    let listener_b = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let address_a = listener_a.local_addr().expect("address a").to_string();
    let address_b = listener_b.local_addr().expect("address b").to_string();

    let leader_store = DocumentStore::new(
        Arc::new(catalog(&[(1, address_a.clone()), (2, address_b.clone())])),
        Arc::new(MemoryBackend::new()),
    )
    .with_local_backend_id(BackendId::new(1));
    let follower_store = Arc::new(
        DocumentStore::new(
            Arc::new(catalog(&[(1, address_a.clone()), (2, address_b.clone())])),
            Arc::new(MemoryBackend::new()),
        )
        .with_local_backend_id(BackendId::new(2))
        .with_read_staleness(std::time::Duration::from_millis(300)),
    );
    tokio::spawn(serve(
        listener_a,
        ServerConfig::new(address_a.parse().expect("addr a")),
        Arc::new(leader_store),
    ));
    tokio::spawn(serve(
        listener_b,
        ServerConfig::new(address_b.parse().expect("addr b")),
        Arc::clone(&follower_store),
    ));
    let worker = tokio::spawn(recolith_server::run_replication_follower(
        Arc::clone(&follower_store),
        vec![address_a.clone()],
        None,
        20,
        Default::default(),
        Arc::new(recolith_server::ServerMetrics::new()),
    ));

    let mut cluster =
        ClusterClient::connect(ClientConfig::new(address_b.clone()), address_b.clone())
            .await
            .expect("cluster connect");
    cluster.set_read_preference(recolith_client::ReadPreference::FollowersAllowed);

    let put = BucketPutRequest {
        meta: None,
        id: Some(BucketRecordId {
            bucket_id: 0,
            partition: 0,
            fragment_id: 1,
            document_key: b"k1".to_vec(),
            subkey: Vec::new(),
            keyspace: Some("game".to_owned()),
            bucket_name: Some("replicated".to_owned()),
        }),
        fields: vec![
            FieldValue {
                field_id: 1,
                value: Some(Value {
                    kind: Some(value::Kind::StringValue("hello".to_owned())),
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
    };
    cluster.bucket_put(&put).await.expect("routed bucket put");

    // Wait for the follower to catch up, then confirm follower routing
    // serves the read.
    let get = BucketGetRequest {
        meta: None,
        id: Some(bucket_record(1, 1, b"k1")),
    };
    let mut replicated = false;
    for _ in 0..40 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        if follower_store
            .bucket_get(
                BucketId::new(1),
                recolith_common::PartitionId::new(0),
                FragmentId::new(1),
                b"k1",
                b"",
            )
            .expect("follower store read")
            .is_some()
        {
            replicated = true;
            break;
        }
    }
    assert!(replicated, "replication never reached the follower");
    assert!(
        cluster
            .bucket_get(&get)
            .await
            .expect("follower read")
            .record
            .is_some()
    );

    // Stop the worker: the follower's freshness ages out past the bound and
    // its reads start returning READ_STALE, which the cluster client falls
    // back to the leader on.
    worker.abort();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let response = cluster
        .bucket_get(&get)
        .await
        .expect("read falls back to the leader");
    assert!(
        response.record.is_some(),
        "the leader must serve the read after the follower went stale"
    );

    cluster.close().await.expect("close");
}
