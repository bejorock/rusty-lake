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

use crate::{external, storage_options, validate_uri, LanceScan, Snapshot};

/// A table pinned at registration time. Filters/limits stay in DataFusion, above
/// the distributed scan, so no fragment-local limit can discard global results.
#[derive(Debug, Clone)]
pub struct LanceTable {
    pub(crate) snapshot: Snapshot,
}

impl LanceTable {
    pub async fn open(uri: &str, version: Option<u64>) -> Result<Self> {
        validate_uri(uri)?;
        let mut builder = DatasetBuilder::from_uri(uri).with_storage_options(storage_options());
        if let Some(version) = version {
            builder = builder.with_version(version);
        }
        let ds = builder.load().await.map_err(external)?;
        let snapshot = Snapshot {
            uri: uri.to_owned(),
            version: ds.version_id(),
            schema: arrow_schema::Schema::from(ds.schema()),
            fragments: ds.fragments().iter().map(|f| f.id).collect(),
            mutation_id: uuid::Uuid::new_v4().to_string(),
            fixed_mutation_id: false,
        };
        snapshot.validate()?;
        Ok(Self { snapshot })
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
        if insert_op != InsertOp::Append {
            return Err(crate::invalid("Only append INSERT is supported"));
        }
        let mut snapshot = self.snapshot.clone();
        if !snapshot.fixed_mutation_id {
            snapshot.mutation_id = uuid::Uuid::new_v4().to_string();
        }
        Ok(Arc::new(crate::mutation::LanceMutation::new(
            snapshot,
            crate::mutation::MutationKind::Insert,
            Some(input),
        )?))
    }

    async fn delete_from(
        &self,
        _state: &dyn Session,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let predicate = filters
            .into_iter()
            .reduce(|a, b| a.and(b))
            .unwrap_or_else(|| lit(true));
        let mut snapshot = self.snapshot.clone();
        if !snapshot.fixed_mutation_id {
            snapshot.mutation_id = uuid::Uuid::new_v4().to_string();
        }
        Ok(Arc::new(crate::mutation::LanceMutation::new(
            snapshot,
            crate::mutation::MutationKind::Delete(predicate),
            None,
        )?))
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(LanceScan::new(
            self.snapshot.clone(),
            projection.cloned(),
        )?))
    }
}
