//! Distributed placement, routing, replication, and migration.

#![forbid(unsafe_code)]

pub mod topology;

pub use topology::{BucketServing, ClusterTopology};
