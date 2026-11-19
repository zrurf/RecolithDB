use recolith_common::BackendId;

/// Identity of one participating backend in the cluster.
///
/// Backend descriptors are cluster-level catalog objects; replica sets and
/// placements reference their identifiers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendDescriptor {
    backend_id: BackendId,
    name: String,
    address: String,
}

impl BackendDescriptor {
    /// Creates a backend descriptor.
    #[must_use]
    pub fn new(backend_id: BackendId, name: impl Into<String>, address: impl Into<String>) -> Self {
        Self {
            backend_id,
            name: name.into(),
            address: address.into(),
        }
    }

    /// Returns the backend identifier.
    #[must_use]
    pub const fn backend_id(&self) -> BackendId {
        self.backend_id
    }

    /// Returns the backend name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the advertised `host:port` address.
    #[must_use]
    pub fn address(&self) -> &str {
        &self.address
    }
}
