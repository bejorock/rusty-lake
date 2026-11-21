use std::sync::Arc;

use ballista_core::serde::{BallistaLogicalExtensionCodec, BallistaPhysicalExtensionCodec};
use datafusion::{
    catalog::TableProvider,
    common::{Result, TableReference},
    execution::TaskContext,
    logical_expr::{Extension, LogicalPlan},
    physical_plan::ExecutionPlan,
};
use datafusion_proto::{
    logical_plan::LogicalExtensionCodec, physical_plan::PhysicalExtensionCodec,
};
use serde::{Deserialize, Serialize};

use crate::{external, invalid, LanceScan, LanceTable, Snapshot};

const FTS_MAGIC: &[u8] = b"erica-lance-fts-v1\0";
const MAGIC: &[u8] = b"erica-lance-v1\0";
const MUTATION_MAGIC: &[u8] = b"erica-lance-mutation-v1\0";

pub fn logical_codec() -> Arc<dyn LogicalExtensionCodec> {
    Arc::new(LogicalCodec::default())
}
pub fn physical_codec() -> Arc<dyn PhysicalExtensionCodec> {
    Arc::new(PhysicalCodec::default())
}

fn encode<T: Serialize>(value: &T, buf: &mut Vec<u8>) -> Result<()> {
    buf.extend_from_slice(MAGIC);
    serde_json::to_writer(buf, value).map_err(external)
}
fn decode<T: serde::de::DeserializeOwned>(buf: &[u8]) -> Result<T> {
    let payload = buf
        .strip_prefix(MAGIC)
        .ok_or_else(|| invalid("Unsupported Lance codec version"))?;
    serde_json::from_slice(payload).map_err(external)
}

#[derive(Debug, Default)]
struct LogicalCodec {
    fallback: BallistaLogicalExtensionCodec,
}

impl LogicalExtensionCodec for LogicalCodec {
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
        if let Some(payload) = buf.strip_prefix(FTS_MAGIC) {
            let table: crate::fts::FtsTable = serde_json::from_slice(payload).map_err(external)?;
            table.validate()?;
            if table.schema() != schema {
                return Err(invalid("FTS provider schema mismatch"));
            }
            return Ok(Arc::new(table));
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
        Ok(Arc::new(LanceTable { snapshot }))
    }
    fn try_encode_table_provider(
        &self,
        table_ref: &TableReference,
        node: Arc<dyn TableProvider>,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        if let Some(table) = node.downcast_ref::<crate::fts::FtsTable>() {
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

#[derive(Debug, Serialize, Deserialize)]
struct ScanPayload {
    snapshot: Snapshot,
    projection: Option<Vec<usize>>,
}

#[derive(Serialize, Deserialize)]
struct MutationPayload {
    snapshot: Snapshot,
    predicate: Option<Vec<u8>>,
}

#[derive(Debug, Default)]
struct PhysicalCodec {
    fallback: BallistaPhysicalExtensionCodec,
}

impl PhysicalExtensionCodec for PhysicalCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(payload) = buf.strip_prefix(FTS_MAGIC) {
            if !inputs.is_empty() {
                return Err(invalid("FTS scan cannot have inputs"));
            }
            let (table, projection): (crate::fts::FtsTable, Option<Vec<usize>>) =
                serde_json::from_slice(payload).map_err(external)?;
            return Ok(Arc::new(crate::fts::FtsExec::new(table, projection)?));
        }
        if let Some(payload) = buf.strip_prefix(MUTATION_MAGIC) {
            use crate::mutation::{LanceMutation, MutationKind};
            use datafusion_proto::bytes::Serializeable;
            let payload: MutationPayload = serde_json::from_slice(payload).map_err(external)?;
            let kind = match payload.predicate {
                Some(bytes) => MutationKind::Delete(
                    datafusion::logical_expr::Expr::from_bytes_with_ctx(&bytes, ctx)?,
                ),
                None => MutationKind::Insert,
            };
            if inputs.len() != usize::from(matches!(kind, MutationKind::Insert)) {
                return Err(invalid("Invalid mutation codec inputs"));
            }
            return Ok(Arc::new(LanceMutation::new(
                payload.snapshot,
                kind,
                inputs.first().cloned(),
            )?));
        }
        if !buf.starts_with(MAGIC) {
            return self.fallback.try_decode(buf, inputs, ctx);
        }
        if !inputs.is_empty() {
            return Err(invalid("LanceScan cannot have inputs"));
        }
        let payload: ScanPayload = decode(buf)?;
        Ok(Arc::new(LanceScan::new(
            payload.snapshot,
            payload.projection,
        )?))
    }
    fn try_encode(&self, node: Arc<dyn ExecutionPlan>, buf: &mut Vec<u8>) -> Result<()> {
        if let Some(fts) = node.downcast_ref::<crate::fts::FtsExec>() {
            buf.extend_from_slice(FTS_MAGIC);
            serde_json::to_writer(buf, &(&fts.table, &fts.projection)).map_err(external)
        } else if let Some(mutation) = node.downcast_ref::<crate::mutation::LanceMutation>() {
            use datafusion_proto::bytes::Serializeable;
            let predicate = match &mutation.kind {
                crate::mutation::MutationKind::Insert => None,
                crate::mutation::MutationKind::Delete(expr) => Some(expr.to_bytes()?.to_vec()),
            };
            buf.extend_from_slice(MUTATION_MAGIC);
            serde_json::to_writer(
                buf,
                &MutationPayload {
                    snapshot: mutation.snapshot.clone(),
                    predicate,
                },
            )
            .map_err(external)
        } else if let Some(scan) = node.downcast_ref::<LanceScan>() {
            encode(
                &ScanPayload {
                    snapshot: scan.snapshot.clone(),
                    projection: scan.projection.clone(),
                },
                buf,
            )
        } else {
            self.fallback.try_encode(node, buf)
        }
    }
}
