use std::sync::Arc;

use ballista_core::serde::BallistaLogicalExtensionCodec;
use datafusion::{
    catalog::TableProvider,
    common::{Result, TableReference},
    execution::TaskContext,
    logical_expr::{Extension, LogicalPlan},
};
use datafusion_proto::logical_plan::LogicalExtensionCodec;

use super::{
    decode, encode, encode_vector, vector_payload, FTS_MAGIC, GUARDED_APPEND_MAGIC,
    GUARDED_DELETE_MAGIC, MAGIC, SCOPED_FTS_MAGIC, SCOPED_MAGIC,
};
use crate::{invalid, mutation::ScopedDelete, LanceTable, Snapshot};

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
            let (mut table, scope): (crate::VectorTable, _) = payload.decode()?;
            table.scan_scope = scope;
            table.validate()?;
            payload.validate_mode(&table)?;
            if table.schema() != schema {
                return Err(invalid("Vector provider schema mismatch"));
            }
            return Ok(Arc::new(crate::LanceProvider::vector(table)));
        }
        if buf.starts_with(FTS_MAGIC) || buf.starts_with(SCOPED_FTS_MAGIC) {
            let table: crate::FtsTable = if buf.starts_with(SCOPED_FTS_MAGIC) {
                let (table, scope): (crate::FtsTable, String) = decode(SCOPED_FTS_MAGIC, buf)?;
                table.with_scan_scope(Some(scope))?
            } else {
                decode(FTS_MAGIC, buf)?
            };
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
        let guarded = buf.starts_with(GUARDED_APPEND_MAGIC);
        let (snapshot, scan_scope, scoped_delete): (Snapshot, _, _) =
            if buf.starts_with(GUARDED_DELETE_MAGIC) {
                let (snapshot, scope, delete): (Snapshot, String, ScopedDelete) =
                    decode(GUARDED_DELETE_MAGIC, buf)?;
                delete.validate(&snapshot)?;
                (snapshot, Some(scope), Some(delete))
            } else if guarded || buf.starts_with(SCOPED_MAGIC) {
                let tag = if guarded {
                    GUARDED_APPEND_MAGIC
                } else {
                    SCOPED_MAGIC
                };
                let (snapshot, scope): (Snapshot, String) = decode(tag, buf)?;
                (snapshot, Some(scope), None)
            } else if buf.starts_with(MAGIC) {
                (decode(MAGIC, buf)?, None, None)
            } else {
                return self
                    .fallback
                    .try_decode_table_provider(buf, table_ref, schema, ctx);
            };
        if let Some(scope) = &scan_scope {
            crate::storage::validate_scan_scope(scope)?;
        }
        snapshot.validate()?;
        if snapshot.append_creation.is_some() != guarded {
            return Err(invalid("Invalid guarded append provider"));
        }
        if snapshot.schema != *schema {
            return Err(invalid("Lance provider schema mismatch"));
        }
        Ok(Arc::new(crate::LanceProvider::table(LanceTable {
            snapshot,
            scan_scope,
            scoped_delete,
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
                return encode_vector(table, table, buf);
            }
            if let Some(table) = provider.as_fts() {
                return encode_fts(table, buf);
            }
            let table = provider
                .as_table()
                .ok_or_else(|| invalid("Unknown Lance provider mode"))?;
            return encode_table(table, buf);
        }
        if let Some(table) = node.downcast_ref::<crate::VectorTable>() {
            encode_vector(table, table, buf)
        } else if let Some(table) = node.downcast_ref::<crate::fts::FtsTable>() {
            encode_fts(table, buf)
        } else if let Some(table) = node.downcast_ref::<LanceTable>() {
            encode_table(table, buf)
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

fn encode_fts(table: &crate::FtsTable, buf: &mut Vec<u8>) -> Result<()> {
    match &table.scan_scope {
        Some(scope) => encode(SCOPED_FTS_MAGIC, &(table, scope), buf),
        None => encode(FTS_MAGIC, table, buf),
    }
}

fn encode_table(table: &LanceTable, buf: &mut Vec<u8>) -> Result<()> {
    if let Some(delete) = &table.scoped_delete {
        delete.validate(&table.snapshot)?;
        let scope = table
            .scan_scope
            .as_ref()
            .ok_or_else(|| invalid("Guarded DELETE requires scoped storage"))?;
        return encode(GUARDED_DELETE_MAGIC, &(&table.snapshot, scope, delete), buf);
    }
    match (&table.scan_scope, &table.snapshot.append_creation) {
        (Some(scope), Some(_)) => encode(GUARDED_APPEND_MAGIC, &(&table.snapshot, scope), buf),
        (Some(scope), None) => encode(SCOPED_MAGIC, &(&table.snapshot, scope), buf),
        (None, None) => encode(MAGIC, &table.snapshot, buf),
        (None, Some(_)) => Err(invalid("Guarded append requires scoped storage")),
    }
}
