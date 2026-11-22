//! Topology-driven routing across cluster backends.
//!
//! [`ClusterClient`] discovers the cluster through one seed endpoint, keeps a
//! connection per registered backend, and routes operations to the backend
//! that accepts writes for the target bucket: replica-set buckets go to their
//! leader, placed buckets to the placed backend, and unplaced buckets to the
//! local backend. Document operations route when every fragment resolves to
//! one leader; otherwise the caller must use explicit workflows. Reads follow
//! the same rule and therefore only observe leader-side data until
//! replication exists.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use recolith_protocol::messages::{
    BucketDeleteRequest, BucketDeleteResponse, BucketGetRequest, BucketGetResponse,
    BucketPutRequest, BucketPutResponse, BucketRecordId, BucketScanRequest, BucketScanResponse,
    ClusterBucket, ClusterRequest, ClusterResponse, CollectionMetadata, DescribeCollectionRequest,
    DocumentDeleteRequest, DocumentDeleteResponse, DocumentGetRequest, DocumentGetResponse,
    DocumentPutRequest, DocumentPutResponse, describe_collection_request, status,
};

use crate::config::ClientConfig;
use crate::connection::Client;
use crate::error::ClientError;

/// How long a follower that answered `READ_STALE` is skipped when routing
/// follower reads, so hot reads do not pay the fallback round trip on every
/// request while the follower catches up.
const STALE_FOLLOWER_PENALTY: Duration = Duration::from_secs(1);

/// Where read operations are routed.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ReadPreference {
    /// Always read from the leader (default). Leader reads observe the most
    /// recent committed data.
    #[default]
    LeaderOnly,
    /// Read from a follower when one is connected; falls back to the leader
    /// when the follower rejects the read as too stale. Followers serve
    /// replicated data and may lag the leader.
    FollowersAllowed,
}

/// Seed configuration for cluster discovery.
#[derive(Clone, Debug)]
pub struct ClusterConfig {
    /// Connection template cloned for every backend connection.
    pub template: ClientConfig,
    /// Seed endpoint queried for the topology.
    pub seed: String,
}

/// Routing client over one connection per registered backend.
#[derive(Debug)]
pub struct ClusterClient {
    template: ClientConfig,
    connections: BTreeMap<u64, Client>,
    topology: ClusterResponse,
    collections: BTreeMap<u64, CollectionMetadata>,
    read_preference: ReadPreference,
    stale_followers: BTreeMap<u64, Instant>,
}

impl ClusterClient {
    /// Discovers the topology through the seed endpoint and connects to every
    /// registered backend.
    ///
    /// The seed connection must hold `admin` on `*/*` because discovery uses
    /// `DESCRIBE_CLUSTER`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when any connection or the topology exchange
    /// fails.
    pub async fn connect(template: ClientConfig, seed: String) -> Result<Self, ClientError> {
        let mut seed_client = Client::connect(with_endpoint(&template, &seed)).await?;
        let topology = seed_client
            .describe_cluster(&ClusterRequest { meta: None })
            .await?;

        let mut connections = BTreeMap::new();
        let mut seed_slot = Some(seed_client);
        for backend in &topology.backends {
            let client = if backend.address == seed {
                seed_slot.take().expect("seed connection taken once")
            } else {
                Client::connect(with_endpoint(&template, &backend.address)).await?
            };
            connections.insert(backend.backend_id, client);
        }
        if let Some(mut leftover) = seed_slot {
            leftover.close().await?;
        }

        Ok(Self {
            template,
            connections,
            topology,
            collections: BTreeMap::new(),
            read_preference: ReadPreference::default(),
            stale_followers: BTreeMap::new(),
        })
    }

    /// Returns the discovered topology.
    #[must_use]
    pub fn topology(&self) -> &ClusterResponse {
        &self.topology
    }

    /// Returns the local backend identifier reported by the cluster.
    #[must_use]
    pub const fn local_backend_id(&self) -> u64 {
        self.topology.local_backend_id
    }

    /// Sets where read operations route. Writes always go to the leader.
    pub fn set_read_preference(&mut self, preference: ReadPreference) {
        self.read_preference = preference;
    }

    /// Re-fetches the topology and updates the routed view. Existing backend
    /// connections are kept, vanished backends are closed, and new backends
    /// are connected.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the topology exchange or a new connection
    /// fails.
    pub async fn refresh_topology(&mut self) -> Result<(), ClientError> {
        let local = self.topology.local_backend_id;
        let client = self.connections.get_mut(&local).ok_or_else(|| {
            ClientError::UnexpectedResponse("local backend is not connected".to_owned())
        })?;
        self.topology = client
            .describe_cluster(&ClusterRequest { meta: None })
            .await?;

        let stale: Vec<u64> = self
            .connections
            .keys()
            .copied()
            .filter(|backend_id| {
                !self
                    .topology
                    .backends
                    .iter()
                    .any(|backend| backend.backend_id == *backend_id)
            })
            .collect();
        for backend_id in stale {
            if let Some(mut client) = self.connections.remove(&backend_id) {
                client.close().await?;
            }
        }
        for backend in &self.topology.backends {
            if !self.connections.contains_key(&backend.backend_id) {
                let client =
                    Client::connect(with_endpoint(&self.template, &backend.address)).await?;
                self.connections.insert(backend.backend_id, client);
            }
        }

        Ok(())
    }

    /// Closes every backend connection.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when a connection fails to close.
    pub async fn close(mut self) -> Result<(), ClientError> {
        for (_, mut client) in std::mem::take(&mut self.connections) {
            client.close().await?;
        }

        Ok(())
    }

    /// Reads one bucket record through the routing layer.
    ///
    /// Follower reads that the backend rejects with `READ_STALE` fall back
    /// to the leader and penalize the follower for a short routing window.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the exchange fails or the target backend
    /// is not connected.
    pub async fn bucket_get(
        &mut self,
        request: &BucketGetRequest,
    ) -> Result<BucketGetResponse, ClientError> {
        let (target, follower_read) = self.bucket_read_target(request.id.as_ref(), 0);
        match self.connection(target)?.bucket_get(request).await {
            Ok(response) => Ok(response),
            Err(ClientError::Server {
                status: status::READ_STALE,
                ..
            }) if follower_read => {
                self.penalize_follower(target);
                let leader = self.bucket_leader(request.id.as_ref(), 0);
                let client = self.connection(leader)?;
                client.bucket_get(request).await
            }
            Err(error) => Err(error),
        }
    }

    /// Writes one bucket record through the routing layer.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the exchange fails or the target backend
    /// is not connected.
    pub async fn bucket_put(
        &mut self,
        request: &BucketPutRequest,
    ) -> Result<BucketPutResponse, ClientError> {
        let target = self.bucket_leader(request.id.as_ref(), 0);
        let client = self.connection(target)?;
        client.bucket_put(request).await
    }

    /// Deletes one bucket record through the routing layer.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the exchange fails or the target backend
    /// is not connected.
    pub async fn bucket_delete(
        &mut self,
        request: &BucketDeleteRequest,
    ) -> Result<BucketDeleteResponse, ClientError> {
        let target = self.bucket_leader(request.id.as_ref(), 0);
        let client = self.connection(target)?;
        client.bucket_delete(request).await
    }

    /// Scans one bucket partition through the routing layer.
    ///
    /// Follower reads that the backend rejects with `READ_STALE` fall back
    /// to the leader and penalize the follower for a short routing window.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the exchange fails or the target backend
    /// is not connected.
    pub async fn bucket_scan(
        &mut self,
        request: &BucketScanRequest,
    ) -> Result<BucketScanResponse, ClientError> {
        let (target, follower_read) = self.bucket_read_target(None, request.bucket_id);
        match self.connection(target)?.bucket_scan(request).await {
            Ok(response) => Ok(response),
            Err(ClientError::Server {
                status: status::READ_STALE,
                ..
            }) if follower_read => {
                self.penalize_follower(target);
                let leader = self.bucket_leader(None, request.bucket_id);
                let client = self.connection(leader)?;
                client.bucket_scan(request).await
            }
            Err(error) => Err(error),
        }
    }

    /// Reads a document through the routing layer.
    ///
    /// With `FollowersAllowed` the read routes to a connected follower of
    /// the collection's serving bucket; a `READ_STALE` rejection falls back
    /// to the leader and penalizes the follower for a short routing window.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the exchange fails or the fragments span
    /// more than one leader.
    pub async fn document_get(
        &mut self,
        request: &DocumentGetRequest,
    ) -> Result<DocumentGetResponse, ClientError> {
        let (target, follower_read) = self.collection_read_target(request.collection_id).await?;
        match self.connection(target)?.document_get(request).await {
            Ok(response) => Ok(response),
            Err(ClientError::Server {
                status: status::READ_STALE,
                ..
            }) if follower_read => {
                self.penalize_follower(target);
                let leader = self.collection_leader(request.collection_id).await?;
                let client = self.connection(leader)?;
                client.document_get(request).await
            }
            Err(error) => Err(error),
        }
    }

    /// Writes a document through the routing layer.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the exchange fails or the fragments span
    /// more than one leader.
    pub async fn document_put(
        &mut self,
        request: &DocumentPutRequest,
    ) -> Result<DocumentPutResponse, ClientError> {
        let target = self.collection_leader(request.collection_id).await?;
        let client = self.connection(target)?;
        client.document_put(request).await
    }

    /// Deletes a document through the routing layer.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the exchange fails or the fragments span
    /// more than one leader.
    pub async fn document_delete(
        &mut self,
        request: &DocumentDeleteRequest,
    ) -> Result<DocumentDeleteResponse, ClientError> {
        let target = self.collection_leader(request.collection_id).await?;
        let client = self.connection(target)?;
        client.document_delete(request).await
    }

    fn connection(&mut self, target: u64) -> Result<&mut Client, ClientError> {
        self.connections.get_mut(&target).ok_or_else(|| {
            ClientError::UnexpectedResponse(format!("no connection to backend {target}"))
        })
    }

    /// Resolves the serving view for the bucket referenced by `id` (by
    /// identifier or keyspace-qualified name). Unknown and ambiguous names
    /// resolve to `None` so the server owns the not-found error.
    fn bucket_serving(
        &self,
        id: Option<&BucketRecordId>,
        bucket_id: u64,
    ) -> Option<&ClusterBucket> {
        let (bucket_id, keyspace, name) = match id {
            Some(id) if id.bucket_id != 0 => (id.bucket_id, None, None),
            Some(id) => (
                0,
                id.keyspace.as_deref(),
                Some(id.bucket_name.as_deref().unwrap_or_default()),
            ),
            None => (bucket_id, None, None),
        };
        if bucket_id != 0 {
            return self
                .topology
                .buckets
                .iter()
                .find(|bucket| bucket.bucket_id == bucket_id);
        }
        let name = name.filter(|name| !name.is_empty())?;
        let matches: Vec<&ClusterBucket> = self
            .topology
            .buckets
            .iter()
            .filter(|bucket| bucket.name == name)
            .filter(|bucket| {
                keyspace.is_none_or(|keyspace| keyspace.is_empty() || bucket.keyspace == keyspace)
            })
            .collect();
        if matches.len() == 1 {
            Some(matches[0])
        } else {
            None
        }
    }

    /// Resolves the backend that accepts writes for the bucket referenced by
    /// `id`. Unresolvable and unplaced buckets route to the local backend so
    /// the server owns the error.
    fn bucket_leader(&self, id: Option<&BucketRecordId>, bucket_id: u64) -> u64 {
        let local = self.topology.local_backend_id;
        let Some(serving) = self.bucket_serving(id, bucket_id) else {
            return local;
        };
        if serving.unplaced {
            local
        } else {
            serving.leader
        }
    }

    /// Resolves where a bucket read routes: a connected follower when
    /// follower reads are allowed, otherwise the leader. Followers that
    /// recently answered `READ_STALE` are skipped. Returns the target and
    /// whether it is a follower.
    fn bucket_read_target(&mut self, id: Option<&BucketRecordId>, bucket_id: u64) -> (u64, bool) {
        let local = self.topology.local_backend_id;
        let Some(serving) = self.bucket_serving(id, bucket_id) else {
            return (local, false);
        };
        let leader = serving.leader;
        let unplaced = serving.unplaced;
        let followers = serving.followers.clone();
        if unplaced {
            return (local, false);
        }
        if self.read_preference == ReadPreference::FollowersAllowed {
            let now = Instant::now();
            self.stale_followers.retain(|_, until| *until > now);
            if let Some(follower) = followers.iter().find(|follower| {
                self.connections.contains_key(follower)
                    && !self.stale_followers.contains_key(follower)
            }) {
                return (*follower, true);
            }
        }
        (leader, false)
    }

    /// Skips a follower for the routing penalty window after a `READ_STALE`
    /// rejection.
    fn penalize_follower(&mut self, backend: u64) {
        self.stale_followers
            .insert(backend, Instant::now() + STALE_FOLLOWER_PENALTY);
    }

    /// Resolves where a collection read routes: a connected follower of the
    /// collection's serving bucket when follower reads are allowed,
    /// otherwise the leader. Returns the target and whether it is a
    /// follower.
    async fn collection_read_target(
        &mut self,
        collection_id: u64,
    ) -> Result<(u64, bool), ClientError> {
        let leader = self.collection_leader(collection_id).await?;
        if self.read_preference != ReadPreference::FollowersAllowed {
            return Ok((leader, false));
        }
        // Replication streams every node's full data, so any follower of a
        // bucket served by this leader holds the whole collection.
        let Some(bucket) = self
            .topology
            .buckets
            .iter()
            .find(|bucket| bucket.leader == leader && !bucket.unplaced)
        else {
            return Ok((leader, false));
        };
        let followers = bucket.followers.clone();
        let now = Instant::now();
        self.stale_followers.retain(|_, until| *until > now);
        if let Some(follower) = followers.iter().find(|follower| {
            self.connections.contains_key(follower) && !self.stale_followers.contains_key(follower)
        }) {
            return Ok((*follower, true));
        }

        Ok((leader, false))
    }

    /// Resolves the leader for a collection by describing it once and caching
    /// the metadata; every fragment must resolve to the same leader, and
    /// unplaced fragments route to the local backend.
    async fn collection_leader(&mut self, collection_id: u64) -> Result<u64, ClientError> {
        let local = self.topology.local_backend_id;
        let metadata = match self.collections.get(&collection_id) {
            Some(metadata) => metadata.clone(),
            None => {
                let request = DescribeCollectionRequest {
                    meta: None,
                    keyspace: String::new(),
                    target: Some(describe_collection_request::Target::CollectionId(
                        collection_id,
                    )),
                };
                let client = self.connection(local)?;
                let response = client.describe_collection(&request).await?;
                let metadata = response.collection.ok_or_else(|| {
                    ClientError::UnexpectedResponse("collection was not found".to_owned())
                })?;
                self.collections.insert(collection_id, metadata.clone());
                metadata
            }
        };

        let mut constrained: BTreeMap<u64, ()> = BTreeMap::new();
        for fragment in metadata.fragments {
            let serving = self
                .topology
                .buckets
                .iter()
                .find(|bucket| bucket.bucket_id == fragment.bucket_id);
            if let Some(bucket) = serving
                && !bucket.unplaced
            {
                constrained.insert(bucket.leader, ());
            }
        }
        match constrained.len() {
            0 => Ok(local),
            1 => Ok(*constrained.keys().next().expect("one entry")),
            _ => Err(ClientError::UnexpectedResponse(
                "collection spans multiple leader backends; use an explicit workflow".to_owned(),
            )),
        }
    }
}

fn with_endpoint(template: &ClientConfig, endpoint: &str) -> ClientConfig {
    let mut config = template.clone();
    config.endpoint = endpoint.to_owned();
    config
}
