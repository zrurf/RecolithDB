//! Additive catalog definition application.

use crate::backend::BackendDescriptor;
use crate::placement::{BucketPlacement, ReplicaSet};
use recolith_common::{BackendId, BucketId, KeyspaceId};
use recolith_model::{Bucket, Collection, IndexDefinition, Keyspace};
use recolith_schema::RecordSchema;

use crate::catalog::Catalog;
use crate::error::{CatalogError, Result};

/// Placement intent applied against an existing or newly created bucket.
///
/// The bucket's partition count is taken from the catalog, so a placement is
/// always fully covering.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementChange {
    /// Bucket to place.
    pub bucket_id: BucketId,
    /// Assigned backend.
    pub backend_id: BackendId,
    /// Affinity group label.
    pub affinity_group: String,
}

/// Additive catalog definitions applied as one validated batch.
///
/// Existing objects with identical definitions are accepted. The same
/// identifier with a different definition is rejected.
#[derive(Clone, Debug, Default)]
pub struct CatalogChanges {
    /// Schema versions to register.
    pub schemas: Vec<RecordSchema>,
    /// Keyspaces to create.
    pub keyspaces: Vec<Keyspace>,
    /// Buckets to create, paired with their owning keyspace.
    pub buckets: Vec<(KeyspaceId, Bucket)>,
    /// Collections to create.
    pub collections: Vec<Collection>,
    /// Indexes to create, paired with their bucket.
    pub indexes: Vec<(BucketId, IndexDefinition)>,
    /// Bucket placements to assign.
    pub placements: Vec<PlacementChange>,
    /// Replica sets to assign.
    pub replicas: Vec<ReplicaSet>,
    /// Backend descriptors to register.
    pub backends: Vec<BackendDescriptor>,
}

impl Catalog {
    /// Applies additive definitions and returns the updated catalog.
    ///
    /// Returns `None` when every definition already exists identically, so
    /// callers can skip persistence and generation changes.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError`] for conflicting definitions, missing references,
    /// invalid schemas, or invalid indexes.
    pub fn apply_changes(&self, changes: &CatalogChanges) -> Result<Option<Catalog>> {
        let snapshot = self.snapshot()?;
        let candidate = Self::restore(snapshot)?;
        let mut changed = false;
        let mut schemas = changes.schemas.clone();
        schemas.sort_by_key(|schema| (schema.id(), schema.version()));

        for schema in &schemas {
            let current = candidate.snapshot()?;
            if let Some(existing) = current
                .schemas
                .schemas
                .get(&(schema.id(), schema.version()))
            {
                if existing == schema {
                    continue;
                }
                return Err(conflict(format!(
                    "schema {} version {}",
                    schema.id(),
                    schema.version()
                )));
            }
            candidate.register_schema(schema.clone())?;
            changed = true;
        }

        for keyspace in &changes.keyspaces {
            let current = candidate.snapshot()?;
            if let Some(existing) = current.keyspaces.get(&keyspace.id()) {
                if existing == keyspace {
                    continue;
                }
                return Err(conflict(format!("keyspace {}", keyspace.id())));
            }
            candidate.create_keyspace(keyspace.clone())?;
            changed = true;
        }

        for (keyspace_id, bucket) in &changes.buckets {
            let current = candidate.snapshot()?;
            if let Some(existing) = current.buckets.get(&bucket.id()) {
                if existing == bucket
                    && current.bucket_keyspaces.get(&bucket.id()) == Some(keyspace_id)
                {
                    continue;
                }
                return Err(conflict(format!("bucket {}", bucket.id())));
            }
            candidate.create_bucket(*keyspace_id, bucket.clone())?;
            changed = true;
        }

        for collection in &changes.collections {
            let current = candidate.snapshot()?;
            if let Some(existing) = current.collections.get(&collection.id()) {
                if existing == collection {
                    continue;
                }
                return Err(conflict(format!("collection {}", collection.id())));
            }
            candidate.create_collection(collection.clone())?;
            changed = true;
        }

        for (bucket_id, index) in &changes.indexes {
            let current = candidate.snapshot()?;
            if let Some(existing) = current
                .indexes
                .get(bucket_id)
                .and_then(|indexes| indexes.get(&index.id()))
            {
                if existing == index {
                    continue;
                }
                return Err(conflict(format!("index {}", index.id())));
            }
            candidate.create_index(*bucket_id, index.clone())?;
            changed = true;
        }

        for descriptor in &changes.backends {
            let current = candidate.snapshot()?;
            if let Some(existing) = current.backends.get(&descriptor.backend_id()) {
                if *existing == *descriptor {
                    continue;
                }
                return Err(conflict(format!("backend {}", descriptor.backend_id())));
            }
            candidate.register_backend(descriptor.clone())?;
            changed = true;
        }

        for replica_set in &changes.replicas {
            let current = candidate.snapshot()?;
            if let Some(existing) = current.replica_sets.get(&replica_set.bucket_id()) {
                if *existing == *replica_set {
                    continue;
                }
                return Err(conflict(format!("replica set {}", replica_set.bucket_id())));
            }
            candidate.set_replicas(replica_set.clone())?;
            changed = true;
        }

        for placement in &changes.placements {
            let current = candidate.snapshot()?;
            let bucket = current
                .buckets
                .get(&placement.bucket_id)
                .ok_or(CatalogError::NotFound("bucket"))?;
            let full = BucketPlacement::new(
                placement.bucket_id,
                placement.backend_id,
                placement.affinity_group.clone(),
                bucket.partition_count(),
            );
            if let Some(existing) = current.placements.get(&placement.bucket_id) {
                if *existing == full {
                    continue;
                }
                return Err(conflict(format!("placement {}", placement.bucket_id)));
            }
            candidate.place_bucket(full)?;
            changed = true;
        }

        Ok(changed.then_some(candidate))
    }
}

fn conflict(object: String) -> CatalogError {
    CatalogError::Conflict(format!(
        "{object} already exists with a different definition"
    ))
}
