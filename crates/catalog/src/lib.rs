//! Local catalog metadata, schema registry, and placement records.
#![forbid(unsafe_code)]

pub mod alter;
pub mod apply;
pub mod backend;
pub mod catalog;
pub mod definition;
pub mod drop;
pub mod error;
pub mod placement;
pub mod schema_registry;
pub mod store;

pub use alter::CatalogAlter;
pub use apply::CatalogChanges;
pub use backend::BackendDescriptor;
pub use catalog::{Catalog, CatalogSnapshot};
pub use definition::{CatalogDefinition, DefinitionError, SchemaDefinition};
pub use drop::CatalogDrop;
pub use error::{CatalogError, Result};
pub use placement::{BucketPlacement, ReplicaMember, ReplicaRole, ReplicaSet};
pub use schema_registry::{SchemaRegistry, SchemaSnapshot};
pub use store::{CatalogWrite, load_catalog, save_catalog};
pub use store::{decode_catalog_entries, encode_catalog_entries};
