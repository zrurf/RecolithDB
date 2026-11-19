//! Cluster topology derived from catalog snapshots.
//!
//! The topology is an immutable view over one snapshot: it answers which
//! backends exist and which backend serves writes for a bucket. Routing and
//! replication execution build on it but are not part of this module.

use std::collections::BTreeMap;

use recolith_catalog::CatalogSnapshot;
use recolith_common::{BackendId, BucketId};

/// Serving view of one bucket.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BucketServing {
    /// Replica membership with one leader and zero or more followers.
    Replicated {
        /// Backend that accepts writes.
        leader: BackendId,
        /// Backends holding replicas.
        followers: Vec<BackendId>,
    },
    /// Legacy single-backend placement.
    Placed {
        /// Backend that accepts writes.
        backend: BackendId,
    },
    /// No placement or replica set; every backend may serve writes.
    Unplaced,
}

impl BucketServing {
    /// Returns the backend that accepts writes, or `None` when every backend
    /// may serve.
    #[must_use]
    pub fn leader(&self) -> Option<BackendId> {
        match self {
            Self::Replicated { leader, .. } | Self::Placed { backend: leader } => Some(*leader),
            Self::Unplaced => None,
        }
    }

    /// Returns whether the backend accepts writes for the bucket.
    #[must_use]
    pub fn accepts_writes(&self, backend_id: BackendId) -> bool {
        match self {
            Self::Replicated { leader, .. } | Self::Placed { backend: leader } => {
                *leader == backend_id
            }
            Self::Unplaced => true,
        }
    }
}

/// Cluster topology: registered backends and per-bucket serving views.
#[derive(Clone, Debug)]
pub struct ClusterTopology {
    backends: BTreeMap<BackendId, recolith_catalog::BackendDescriptor>,
    buckets: BTreeMap<BucketId, BucketServing>,
}

impl ClusterTopology {
    /// Derives the topology from one catalog snapshot.
    #[must_use]
    pub fn from_snapshot(snapshot: &CatalogSnapshot) -> Self {
        let buckets = snapshot
            .buckets
            .keys()
            .map(|bucket_id| {
                let serving = if let Some(replica_set) = snapshot.replica_sets.get(bucket_id) {
                    let mut leader = None;
                    let mut followers = Vec::new();
                    for member in replica_set.members() {
                        if member.role() == recolith_catalog::ReplicaRole::Leader {
                            leader = Some(member.backend_id());
                        } else {
                            followers.push(member.backend_id());
                        }
                    }
                    leader.map_or(BucketServing::Unplaced, |leader| {
                        BucketServing::Replicated { leader, followers }
                    })
                } else if let Some(placement) = snapshot.placements.get(bucket_id) {
                    BucketServing::Placed {
                        backend: placement.backend_id(),
                    }
                } else {
                    BucketServing::Unplaced
                };
                (*bucket_id, serving)
            })
            .collect();

        Self {
            backends: snapshot.backends.clone(),
            buckets,
        }
    }

    /// Returns the registered backend descriptors.
    #[must_use]
    pub fn backends(&self) -> &BTreeMap<BackendId, recolith_catalog::BackendDescriptor> {
        &self.backends
    }

    /// Returns the serving view of one bucket.
    #[must_use]
    pub fn serving(&self, bucket_id: BucketId) -> Option<&BucketServing> {
        self.buckets.get(&bucket_id)
    }

    /// Returns every bucket with its serving view.
    #[must_use]
    pub fn buckets(&self) -> &BTreeMap<BucketId, BucketServing> {
        &self.buckets
    }
}
