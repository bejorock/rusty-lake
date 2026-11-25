//! Unified SQL-facing provider. Native scan/search algorithms remain specialized.
//! Existing descriptor providers are accepted as compatibility adapters by codecs.
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::{
    catalog::{Session, TableProvider},
    common::Result,
    logical_expr::{dml::InsertOp, Expr, TableType},
    physical_plan::ExecutionPlan,
};

use crate::{invalid, FtsTable, LanceTable, VectorTable};

#[derive(Debug, Clone)]
enum Source {
    Table(LanceTable),
    Fts(FtsTable),
    Vector(VectorTable),
}

/// A pinned normal table or read-only search relation.
///
/// Sharing a provider does not erase search/top-k boundaries. In particular,
/// outer filters and limits retain their current SQL semantics. Only normal
/// tables may be INSERT/DELETE targets. Index commands/metadata stay separate.
#[derive(Debug, Clone)]
pub struct LanceProvider {
    source: Source,
}

impl LanceProvider {
    pub fn table(table: LanceTable) -> Self {
        Self {
            source: Source::Table(table),
        }
    }

    pub fn vector(table: VectorTable) -> Self {
        Self {
            source: Source::Vector(table),
        }
    }

    pub fn fts(table: FtsTable) -> Result<Self> {
        if !table.is_search() {
            return Err(invalid("LanceProvider FTS mode requires a search relation"));
        }
        Ok(Self {
            source: Source::Fts(table),
        })
    }

    pub fn as_table(&self) -> Option<&LanceTable> {
        match &self.source {
            Source::Table(table) => Some(table),
            _ => None,
        }
    }

    pub fn as_vector(&self) -> Option<&VectorTable> {
        match &self.source {
            Source::Vector(table) => Some(table),
            _ => None,
        }
    }

    pub fn as_fts(&self) -> Option<&FtsTable> {
        match &self.source {
            Source::Fts(table) => Some(table),
            _ => None,
        }
    }

    fn delegate(&self) -> &dyn TableProvider {
        match &self.source {
            Source::Table(table) => table,
            Source::Fts(table) => table,
            Source::Vector(table) => table,
        }
    }
}

#[async_trait]
impl TableProvider for LanceProvider {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.delegate().schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.delegate()
            .scan(state, projection, filters, limit)
            .await
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.as_table()
            .ok_or_else(|| invalid("Search relations are read-only INSERT targets"))?
            .insert_into(state, input, insert_op)
            .await
    }

    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.as_table()
            .ok_or_else(|| invalid("Search relations are read-only DELETE targets"))?
            .delete_from(state, filters)
            .await
    }
}
