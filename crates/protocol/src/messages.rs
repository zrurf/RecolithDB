//! Protobuf message types and protocol constants.

include!(concat!(env!("OUT_DIR"), "/recolith.protocol.v1.rs"));

/// Frame opcodes.
pub mod opcode {
    /// Client handshake.
    pub const HELLO: u16 = 0x0001;
    /// Server handshake response.
    pub const WELCOME: u16 = 0x0002;
    /// Liveness request.
    pub const PING: u16 = 0x0003;
    /// Liveness response.
    pub const PONG: u16 = 0x0004;
    /// Document fragment read.
    pub const DOC_GET: u16 = 0x0010;
    /// Document fragment write.
    pub const DOC_PUT: u16 = 0x0011;
    /// Document deletion.
    pub const DOC_DELETE: u16 = 0x0012;
    /// RQL document query.
    pub const QUERY: u16 = 0x0020;
    /// Streaming RQL document query.
    pub const QUERY_STREAM: u16 = 0x0021;
    /// Streaming query result chunk.
    pub const QUERY_CHUNK: u16 = 0x0022;
    /// Query plan explanation.
    pub const EXPLAIN: u16 = 0x0023;
    /// Aggregate query.
    pub const AGGREGATE: u16 = 0x0024;
    /// Batched unary requests.
    pub const BATCH: u16 = 0x0030;
    /// Collection metadata lookup.
    pub const DESCRIBE_COLLECTION: u16 = 0x0050;
    /// Atomic catalog definition application.
    pub const CATALOG_APPLY: u16 = 0x0060;
    /// Catalog object removal.
    pub const CATALOG_DROP: u16 = 0x0061;
    /// Catalog object alteration.
    pub const CATALOG_ALTER: u16 = 0x0062;
    /// Online logical backup.
    pub const BACKUP: u16 = 0x0070;
    /// Start a workflow.
    pub const WF_START: u16 = 0x0080;
    /// Query workflow status.
    pub const WF_STATUS: u16 = 0x0081;
    /// Cancel a workflow.
    pub const WF_CANCEL: u16 = 0x0082;
    /// Resolve a failed workflow.
    pub const WF_RESOLVE: u16 = 0x0083;
    /// List workflows.
    pub const WF_LIST: u16 = 0x0084;
    /// Direct bucket record read.
    pub const BUCKET_GET: u16 = 0x0090;
    /// Direct bucket record write.
    pub const BUCKET_PUT: u16 = 0x0091;
    /// Direct bucket record delete.
    pub const BUCKET_DELETE: u16 = 0x0092;
    /// Direct bucket record scan.
    pub const BUCKET_SCAN: u16 = 0x0093;
    /// Cluster topology description.
    pub const DESCRIBE_CLUSTER: u16 = 0x0095;
    /// Replication log fetch.
    pub const REPLICATE_FETCH: u16 = 0x0096;
    /// Replication cursor report.
    pub const REPLICATE_REPORT: u16 = 0x0097;
    /// Live applied cursor of one follower bucket.
    pub const REPLICATE_CURSOR: u16 = 0x0098;
    /// Leader-initiated replication batch.
    pub const REPLICATE_PUSH: u16 = 0x0099;
    /// Structured error response.
    pub const ERROR: u16 = 0x0040;
    /// Session shutdown notice.
    pub const GOAWAY: u16 = 0x0041;
}

/// Frame status codes.
pub mod status {
    /// Success.
    pub const OK: u16 = 0;
    /// Malformed request.
    pub const INVALID_REQUEST: u16 = 1;
    /// Unknown opcode.
    pub const UNSUPPORTED_OPCODE: u16 = 2;
    /// Unsupported protocol version.
    pub const PROTOCOL_VERSION: u16 = 3;
    /// Required feature is unavailable.
    pub const UNSUPPORTED_FEATURE: u16 = 4;
    /// Authentication failed.
    pub const AUTH_FAILED: u16 = 5;
    /// Permission denied.
    pub const PERMISSION_DENIED: u16 = 6;
    /// Requested object does not exist.
    pub const NOT_FOUND: u16 = 7;
    /// Optimistic conflict.
    pub const CONFLICT: u16 = 8;
    /// Request deadline expired.
    pub const DEADLINE_EXCEEDED: u16 = 9;
    /// Resource limit reached.
    pub const RESOURCE_EXHAUSTED: u16 = 10;
    /// Record schema mismatch.
    pub const SCHEMA_MISMATCH: u16 = 11;
    /// Client catalog generation is stale.
    pub const STALE_CATALOG: u16 = 12;
    /// Frame checksum validation failed.
    pub const CHECKSUM_MISMATCH: u16 = 13;
    /// Frame exceeds the negotiated size.
    pub const FRAME_TOO_LARGE: u16 = 14;
    /// Internal server failure.
    pub const INTERNAL: u16 = 15;
    /// Server is shutting down.
    pub const SHUTTING_DOWN: u16 = 16;
    /// Payload encoding is not supported.
    pub const UNSUPPORTED_ENCODING: u16 = 17;
    /// Compression algorithm is not supported.
    pub const UNSUPPORTED_COMPRESSION: u16 = 18;
    /// Operation is not valid for the current resource state.
    pub const FAILED_PRECONDITION: u16 = 19;
    /// Replication data was compacted before the follower's cursor.
    pub const MISSED_DATA: u16 = 20;
    /// A replica leader lost the lease quorum required for writes.
    pub const LEASE_LOST: u16 = 21;
    /// A follower's data is older than the configured staleness bound.
    pub const READ_STALE: u16 = 22;
    /// A write timed out waiting for the replica-set majority.
    pub const QUORUM_TIMEOUT: u16 = 23;
}

/// Capability feature bits used by the handshake.
pub mod feature {
    /// Explicit batch frames are supported.
    pub const BATCH: u64 = 1 << 0;
    /// Document reads are supported.
    pub const DOCUMENT_READ: u64 = 1 << 1;
    /// Document writes are supported.
    pub const DOCUMENT_WRITE: u64 = 1 << 2;
    /// RQL queries are supported.
    pub const QUERY: u64 = 1 << 3;
    /// Server-side idempotency is supported.
    pub const IDEMPOTENCY: u64 = 1 << 4;
    /// Streaming result batches are supported.
    pub const STREAMING: u64 = 1 << 5;
    /// SBE payload encoding is supported.
    pub const SBE: u64 = 1 << 6;
    /// Collection metadata lookup is supported.
    pub const CATALOG_DESCRIBE: u64 = 1 << 7;
    /// Catalog definition changes are supported.
    pub const CATALOG_WRITE: u64 = 1 << 8;
    /// Query plan explanation is supported.
    pub const EXPLAIN: u64 = 1 << 9;
    /// Aggregate queries are supported.
    pub const AGGREGATE: u64 = 1 << 10;
    /// Online logical backups are supported.
    pub const BACKUP: u64 = 1 << 11;
    /// Document deletion is supported.
    pub const DOCUMENT_DELETE: u64 = 1 << 12;
    /// Document TTL expiry is supported.
    pub const TTL: u64 = 1 << 13;
    /// Cross-partition workflows are supported.
    pub const WORKFLOW: u64 = 1 << 14;
    /// Direct bucket record operations are supported.
    pub const BUCKET_OPS: u64 = 1 << 15;
    /// Cluster topology description is supported.
    pub const CLUSTER_TOPOLOGY: u64 = 1 << 16;
    /// Replication log fetch is supported.
    pub const REPLICATION: u64 = 1 << 17;
}

/// Compression algorithm bits used by the handshake.
pub mod compression_bit {
    /// Zstandard.
    pub const ZSTD: u32 = 1 << 0;
    /// LZ4 block format.
    pub const LZ4: u32 = 1 << 1;
}

/// Payload encoding bits used by the handshake.
pub mod encoding_bit {
    /// Protobuf.
    pub const PROTOBUF: u32 = 1 << 0;
    /// SBE (reserved).
    pub const SBE: u32 = 1 << 1;
}
