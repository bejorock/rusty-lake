use std::sync::Arc;

use ballista_core::serde::BallistaPhysicalExtensionCodec;
use datafusion::{common::Result, execution::TaskContext, physical_plan::ExecutionPlan};
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use serde::{Deserialize, Serialize};

use super::{
    decode, encode, validate_vector_tag, vector_payload, vector_tag, FTS_MAGIC, MAGIC,
    MUTATION_MAGIC,
};
use crate::{external, invalid, LanceScan, Snapshot};

#[derive(Debug, Default)]
pub(super) struct PhysicalCodec {
    fallback: BallistaPhysicalExtensionCodec,
    embedding: Option<rusty_lake_embedding::EmbeddingRuntime>,
}

impl PhysicalCodec {
    pub(super) fn with_embedding(embedding: rusty_lake_embedding::EmbeddingRuntime) -> Self {
        Self {
            embedding: Some(embedding),
            ..Self::default()
        }
    }
}

impl PhysicalExtensionCodec for PhysicalCodec {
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
        match rusty_lake_embedding::decode_udf_with_runtime(name, buf, self.embedding.clone())? {
            Some(udf) => Ok(udf),
            None => self.fallback.try_decode_udf(name, buf),
        }
    }
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(payload) = vector_payload(buf) {
            if !inputs.is_empty() {
                return Err(invalid("Vector scan cannot have inputs"));
            }
            let (table, projection): (crate::vector::VectorTable, Option<Vec<usize>>) =
                serde_json::from_slice(payload).map_err(external)?;
            validate_vector_tag(buf, &table)?;
            return Ok(Arc::new(
                crate::vector::VectorExec::new(table, projection)?
                    .with_embedding(self.embedding.clone()),
            ));
        }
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
        if let Some(vector) = node.downcast_ref::<crate::vector::VectorExec>() {
            buf.extend_from_slice(vector_tag(&vector.table));
            serde_json::to_writer(buf, &(&vector.table, &vector.projection)).map_err(external)
        } else if let Some(fts) = node.downcast_ref::<crate::fts::FtsExec>() {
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

#[derive(Serialize, Deserialize)]
struct MutationPayload {
    snapshot: Snapshot,
    predicate: Option<Vec<u8>>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ScanPayload {
    snapshot: Snapshot,
    projection: Option<Vec<usize>>,
}
