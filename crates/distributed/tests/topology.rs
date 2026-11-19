use recolith_catalog::{
    BackendDescriptor, BucketPlacement, Catalog, ReplicaMember, ReplicaRole, ReplicaSet,
};
use recolith_common::{BackendId, BucketId, FieldId, KeyspaceId, SchemaId, SchemaVersion};
use recolith_distributed::{BucketServing, ClusterTopology};
use recolith_model::{Bucket, BucketPolicy, Keyspace};
use recolith_schema::{Field, RecordSchema, Type};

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
            vec![Field::new(FieldId::new(1), "name", Type::String, false)],
        ))
        .expect("schema");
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
                "unplaced",
                8,
                BucketPolicy::Raw,
                SchemaId::new(1),
                SchemaVersion::new(1),
            ),
        )
        .expect("unplaced bucket");
    for backend in 1..=4_u64 {
        catalog
            .register_backend(BackendDescriptor::new(
                BackendId::new(backend),
                format!("node-{backend}"),
                format!("10.0.0.{backend}:7420"),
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
    catalog
        .place_bucket(BucketPlacement::new(
            BucketId::new(2),
            BackendId::new(4),
            "us-west",
            8,
        ))
        .expect("placement");

    catalog
}

#[test]
fn derives_topology_from_catalog_snapshot() {
    let catalog = catalog();
    let snapshot = catalog.snapshot().expect("snapshot");
    let topology = ClusterTopology::from_snapshot(&snapshot);

    assert_eq!(topology.backends().len(), 4);
    assert_eq!(
        topology
            .backends()
            .get(&BackendId::new(1))
            .expect("backend")
            .name(),
        "node-1"
    );

    let replicated = topology
        .serving(BucketId::new(1))
        .expect("replicated bucket");
    assert_eq!(
        replicated,
        &BucketServing::Replicated {
            leader: BackendId::new(1),
            followers: vec![BackendId::new(2), BackendId::new(3)],
        }
    );
    assert_eq!(
        topology.serving(BucketId::new(2)),
        Some(&BucketServing::Placed {
            backend: BackendId::new(4)
        })
    );
    assert_eq!(
        topology.serving(BucketId::new(3)),
        Some(&BucketServing::Unplaced)
    );
}

#[test]
fn accepts_writes_follows_leader_rules() {
    let catalog = catalog();
    let topology = ClusterTopology::from_snapshot(&catalog.snapshot().expect("snapshot"));

    assert!(
        topology
            .serving(BucketId::new(1))
            .expect("replicated")
            .accepts_writes(BackendId::new(1))
    );
    assert!(
        !topology
            .serving(BucketId::new(1))
            .expect("replicated")
            .accepts_writes(BackendId::new(2))
    );
    assert!(
        topology
            .serving(BucketId::new(2))
            .expect("placed")
            .accepts_writes(BackendId::new(4))
    );
    assert!(
        topology
            .serving(BucketId::new(3))
            .expect("unplaced")
            .accepts_writes(BackendId::new(9))
    );
}
