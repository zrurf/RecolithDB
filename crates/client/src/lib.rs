//! Client connection, handshake, typed document operations, and cluster
//! routing.
#![forbid(unsafe_code)]

mod batch;
mod cluster;
mod config;
mod connection;
mod error;
mod tls;

pub use batch::{BatchOperation, BatchResult};
pub use cluster::{ClusterClient, ClusterConfig, ReadPreference};
pub use config::{ClientConfig, TlsClientConfig};
pub use connection::Client;
pub use error::ClientError;
