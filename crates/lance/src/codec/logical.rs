use std::sync::Arc;

use ballista_core::serde::BallistaLogicalExtensionCodec;
use datafusion::{
    catalog::TableProvider,
    common::{Result, TableReference},
    execution::TaskContext,
    logical_expr::{Extension, LogicalPlan},
};
use datafusion_proto::logical_plan::LogicalExtensionCodec;

use super::{decode, encode, validate_vector_tag, vector_payload, vector_tag, FTS_MAGIC, MAGIC};
use crate::{external, invalid, LanceTable, Snapshot};

#[derive(Debug, Default)]
pub(super) struct LogicalCodec {
    fallback: BallistaLogicalExtensionCodec,
}

impl LogicalExtensionCodec for LogicalCodec {
    fn try_encode_udf(
        &self,
        node: &datafusion::logical_expr::ScalarUDF,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        if rusty_lake_embedding::encode_udf(node, buf)? {
            Ok(())
        } else {
            self.fallback.try_encode_udf(node, buf)
        }
    }
    fn try_decode_udf(
        &self,
        name: &str,
        buf: &[u8],
    ) -> Result<Arc<datafusion::logical_expr::ScalarUDF>> {
        match rusty_lake_embedding::decode_udf(name, buf)? {
            Some(udf) => Ok(udf),
            None => self.fallback.try_decode_udf(name, buf),
        }
    }
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[LogicalPlan],
        ctx: &TaskContext,
    ) -> Result<Extension> {
        self.fallback.try_decode(buf, inputs, ctx)
    }
    fn try_encode(&self, node: &Extension, buf: &mut Vec<u8>) -> Result<()> {
        self.fallback.try_encode(node, buf)
    }
    fn try_decode_table_provider(
        &self,
        buf: &[u8],
        table_ref: &TableReference,
        schema: arrow_schema::SchemaRef,
        ctx: &TaskContext,
    ) -> Result<Arc<dyn TableProvider>> {
        if let Some(payload) = vector_payload(buf) {
            let table: crate::vector::VectorTable =
                serde_json::from_slice(payload).map_err(external)?;
            table.validate()?;
            validate_vector_tag(buf, &table)?;
            if table.schema() != schema {
                return Err(invalid("Vector provider schema mismatch"));
            }
            return Ok(Arc::new(crate::LanceProvider::vector(table)));
        }
        if let Some(payload) = buf.strip_prefix(FTS_MAGIC) {
            let table: crate::fts::FtsTable = serde_json::from_slice(payload).map_err(external)?;
            table.validate()?;
            if table.schema() != schema {
                return Err(invalid("FTS provider schema mismatch"));
            }
            return if table.is_search() {
                Ok(Arc::new(crate::LanceProvider::fts(table)?))
            } else {
                Ok(Arc::new(table))
            };
        }
        if !buf.starts_with(MAGIC) {
            return self
                .fallback
                .try_decode_table_provider(buf, table_ref, schema, ctx);
        }
        let snapshot: Snapshot = decode(buf)?;
        snapshot.validate()?;
        if snapshot.schema != *schema {
            return Err(invalid("Lance provider schema mismatch"));
        }
        Ok(Arc::new(crate::LanceProvider::table(LanceTable {
            snapshot,
        })))
    }
    fn try_encode_table_provider(
        &self,
        table_ref: &TableReference,
        node: Arc<dyn TableProvider>,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        if let Some(provider) = node.downcast_ref::<crate::LanceProvider>() {
            if let Some(table) = provider.as_vector() {
                buf.extend_from_slice(vector_tag(table));
                return serde_json::to_writer(buf, table).map_err(external);
            }
            if let Some(table) = provider.as_fts() {
                buf.extend_from_slice(FTS_MAGIC);
                return serde_json::to_writer(buf, table).map_err(external);
            }
            let table = provider
                .as_table()
                .ok_or_else(|| invalid("Unknown Lance provider mode"))?;
            return encode(&table.snapshot, buf);
        }
        if let Some(table) = node.downcast_ref::<crate::vector::VectorTable>() {
            buf.extend_from_slice(vector_tag(table));
            serde_json::to_writer(buf, table).map_err(external)
        } else if let Some(table) = node.downcast_ref::<crate::fts::FtsTable>() {
            buf.extend_from_slice(FTS_MAGIC);
            serde_json::to_writer(buf, table).map_err(external)
        } else if let Some(table) = node.downcast_ref::<LanceTable>() {
            encode(&table.snapshot, buf)
        } else {
            self.fallback
                .try_encode_table_provider(table_ref, node, buf)
        }
    }
    fn try_decode_file_format(
        &self,
        buf: &[u8],
        ctx: &TaskContext,
    ) -> Result<Arc<dyn datafusion::datasource::file_format::FileFormatFactory>> {
        self.fallback.try_decode_file_format(buf, ctx)
    }
    fn try_encode_file_format(
        &self,
        buf: &mut Vec<u8>,
        node: Arc<dyn datafusion::datasource::file_format::FileFormatFactory>,
    ) -> Result<()> {
        self.fallback.try_encode_file_format(buf, node)
    }
}
