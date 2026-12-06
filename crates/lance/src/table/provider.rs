use std::sync::Arc;

use async_trait::async_trait;
use datafusion::{
    catalog::{Session, TableProvider},
    common::Result,
    logical_expr::{dml::InsertOp, Expr, TableType},
    physical_plan::ExecutionPlan,
    prelude::lit,
};
use lance_sdk::dataset::builder::DatasetBuilder;

use crate::{
    external,
    mutation::{LanceMutation, MutationKind, ScopedDelete},
    storage_options, validate_uri, LanceScan, Snapshot,
};

/// A table pinned at registration time. Filters/limits stay in DataFusion, above
/// the distributed scan, so no fragment-local limit can discard global results.
#[derive(Debug, Clone)]
pub struct LanceTable {
    pub(crate) snapshot: Snapshot,
    pub(crate) scan_scope: Option<String>,
    pub(crate) scoped_delete: Option<ScopedDelete>,
}

impl LanceTable {
    pub async fn open(uri: &str, version: Option<u64>) -> Result<Self> {
        validate_uri(uri)?;
        let mut builder = DatasetBuilder::from_uri(uri).with_storage_options(storage_options());
        if let Some(version) = version {
            builder = builder.with_version(version);
        }
        let ds = builder.load().await.map_err(external)?;
        Self::from_dataset_uri(&ds, uri)
    }

    /// Snapshot a dataset opened by a trusted host with its own storage configuration.
    /// Only snapshot metadata is retained, not the dataset's credential provider.
    /// Attach a scan storage scope separately for use on a scoped worker.
    pub fn from_open_dataset(ds: &lance_sdk::Dataset) -> Result<Self> {
        Self::from_dataset_uri(ds, ds.uri())
    }

    fn from_dataset_uri(ds: &lance_sdk::Dataset, uri: &str) -> Result<Self> {
        let snapshot = Snapshot {
            uri: uri.to_owned(),
            version: ds.version_id(),
            schema: arrow_schema::Schema::from(ds.schema()),
            fragments: ds.fragments().iter().map(|f| f.id).collect(),
            mutation_id: uuid::Uuid::new_v4().to_string(),
            fixed_mutation_id: false,
            append_creation: None,
        };
        snapshot.validate()?;
        Ok(Self {
            snapshot,
            scan_scope: None,
            scoped_delete: None,
        })
    }

    /// Attach the trusted host's non-secret storage lookup key to worker scans,
    /// search reads and prepared mutations. Worker permissions are operation-specific.
    /// This does not scope `open`, so the host must authorize catalog access separately.
    pub fn with_scan_storage_scope(mut self, scope: impl Into<String>) -> Result<Self> {
        let scope = scope.into();
        crate::storage::validate_scan_scope(&scope)?;
        self.scan_scope = Some(scope);
        Ok(self)
    }

    pub fn version(&self) -> u64 {
        self.snapshot.version
    }

    pub fn fragment_count(&self) -> usize {
        self.snapshot.fragments.len()
    }
}

#[async_trait]
impl TableProvider for LanceTable {
    fn schema(&self) -> arrow_schema::SchemaRef {
        Arc::new(self.snapshot.schema.clone())
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if insert_op != InsertOp::Append || self.scoped_delete.is_some() {
            return Err(crate::invalid("Only append INSERT is supported"));
        }
        let mut snapshot = self.snapshot.clone();
        if !snapshot.fixed_mutation_id {
            snapshot.mutation_id = uuid::Uuid::new_v4().to_string();
        }
        Ok(Arc::new(
            LanceMutation::new(snapshot, MutationKind::Insert, Some(input))?
                .with_storage(self.scan_scope.clone(), None)?,
        ))
    }

    async fn delete_from(
        &self,
        _state: &dyn Session,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let kind = match &self.scoped_delete {
            Some(delete) => MutationKind::ScopedDelete(delete.clone()),
            None if self.scan_scope.is_some() => {
                return Err(crate::invalid(
                    "Scoped DELETE requires a prepared predicate",
                ));
            }
            None => MutationKind::Delete(
                filters
                    .into_iter()
                    .reduce(|a, b| a.and(b))
                    .unwrap_or_else(|| lit(true)),
            ),
        };
        let mut snapshot = self.snapshot.clone();
        if !snapshot.fixed_mutation_id {
            snapshot.mutation_id = uuid::Uuid::new_v4().to_string();
        }
        Ok(Arc::new(
            LanceMutation::new(snapshot, kind, None)?
                .with_storage(self.scan_scope.clone(), None)?,
        ))
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if self.scoped_delete.is_some() {
            return Err(crate::invalid(
                "Prepared DELETE target does not support scans",
            ));
        }
        Ok(Arc::new(LanceScan::new(
            self.snapshot.clone(),
            projection.cloned(),
            self.scan_scope.clone(),
        )?))
    }
}
