//! Shared Lance integration. All services must install the same codecs.
mod catalog;
mod codec;
mod mutation;
mod provider;
mod scan;
mod storage;

pub use catalog::{validate_schema, LanceCatalog, WriteOptions, DATABASE, DEFAULT_SCHEMA};
pub use codec::{logical_codec, physical_codec};
pub use provider::LanceTable;
pub use scan::LanceScan;
pub use storage::storage_options;

use datafusion::common::{DataFusionError, Result};

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

fn invalid(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(message.into())
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Snapshot {
    pub uri: String,
    pub version: u64,
    pub schema: arrow_schema::Schema,
    pub fragments: Vec<u64>,
    #[serde(default)]
    pub mutation_id: String,
}

impl Snapshot {
    fn validate(&self) -> Result<()> {
        validate_uri(&self.uri)?;
        if self.version == 0 {
            return Err(invalid("Lance snapshot version must be positive"));
        }
        let unique: std::collections::HashSet<_> = self.fragments.iter().collect();
        if unique.len() != self.fragments.len() {
            return Err(invalid("Duplicate Lance fragment IDs"));
        }
        Ok(())
    }
}

fn validate_uri(uri: &str) -> Result<()> {
    if uri.is_empty() || uri.contains('?') || uri.contains('#') || uri.contains('@') {
        return Err(invalid(
            "Dataset URI must be nonempty and contain no credentials, query, or fragment",
        ));
    }
    if uri.contains("://") && !uri.starts_with("s3://") && !uri.starts_with("file://") {
        return Err(invalid("Only local files and s3:// datasets are supported"));
    }
    Ok(())
}
