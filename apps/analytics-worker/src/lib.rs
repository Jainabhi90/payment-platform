//! Read-only analytics over committed, tenant-scoped snapshot bytes.
//! Authentication, manifest publication and storage access belong to the caller.

pub mod export_pipeline;
pub mod intelligence;
pub mod intelligence_delivery;
mod parquet;
mod query;
mod schema;

pub use parquet::{
    EncodedPart, MAX_PART_BYTES, MAX_PART_ROWS, PartManifest, encode_part, visit_part,
};
pub use query::{
    Completeness, DatasetManifest, Limits, QueryMetadata, QueryResult, SnapshotManifest, query,
};
pub use schema::{Dataset, SCHEMA_VERSION, schema, validate_batch};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnalyticsError {
    Scope,
    Manifest,
    Schema,
    Data,
    Parquet,
    QueryRejected,
    QueryFailed,
    Timeout,
    MemoryLimit,
    InputLimit,
    RowLimit,
    ByteLimit,
}

impl std::fmt::Display for AnalyticsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "analytics request failed: {self:?}")
    }
}

impl std::error::Error for AnalyticsError {}
