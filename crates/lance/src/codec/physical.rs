use std::sync::Arc;

use ballista_core::serde::BallistaPhysicalExtensionCodec;
use datafusion::{common::Result, execution::TaskContext, physical_plan::ExecutionPlan};
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use serde::{Deserialize, Serialize};

use super::{
    bind_fts, decode, encode, encode_vector, fts_payload_tag, fts_tag, vector_payload, FTS_MAGIC,
    GUARDED_APPEND_MAGIC, GUARDED_DELETE_MAGIC, MAGIC, MUTATION_MAGIC, SCOPED_APPEND_MAGIC,
    SCOPED_MAGIC,
};
use crate::{
    external, invalid,
    mutation::{LanceMutation, MutationKind, ScopedDelete},
    storage::ScanStorageHook,
    LanceScan, Snapshot,
};

#[derive(Debug, Default)]
pub(super) struct PhysicalCodec {
    fallback: BallistaPhysicalExtensionCodec,
    embedding: Option<rusty_lake_embedding::EmbeddingRuntime>,
    scan_storage: Option<ScanStorageHook>,
}

impl PhysicalCodec {
    pub(super) fn new(
        embedding: Option<rusty_lake_embedding::EmbeddingRuntime>,
        scan_storage: Option<ScanStorageHook>,
    ) -> Self {
        Self {
            embedding,
            scan_storage,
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
            let ((mut table, projection), scope): ((crate::VectorTable, Option<Vec<usize>>), _) =
                payload.decode()?;
            table.scan_scope = scope;
            payload.validate_mode(&table)?;
            return Ok(Arc::new(
                crate::vector::VectorExec::new(table, projection)?
                    .with_embedding(self.embedding.clone())
                    .with_storage(self.scan_storage.clone()),
            ));
        }
        if let Some(tag) = fts_payload_tag(buf) {
            if !inputs.is_empty() {
                return Err(invalid("FTS scan cannot have inputs"));
            }
            let (table, projection, scope) = if tag == FTS_MAGIC {
                let (table, projection) = decode(tag, buf)?;
                (table, projection, None)
            } else {
                let (table, projection, scope) = decode(tag, buf)?;
                (table, projection, Some(scope))
            };
            let table = bind_fts(table, tag, scope)?;
            return Ok(Arc::new(
                crate::fts::FtsExec::new(table, projection)?
                    .with_storage(self.scan_storage.clone()),
            ));
        }
        if buf.starts_with(GUARDED_DELETE_MAGIC) {
            if !inputs.is_empty() {
                return Err(invalid("Scoped DELETE cannot have inputs"));
            }
            let (snapshot, scope, delete): (Snapshot, String, ScopedDelete) =
                decode(GUARDED_DELETE_MAGIC, buf)?;
            return Ok(Arc::new(
                LanceMutation::new(snapshot, MutationKind::ScopedDelete(delete), None)?
                    .with_storage(Some(scope), self.scan_storage.clone())?,
            ));
        }
        let guarded = buf.starts_with(GUARDED_APPEND_MAGIC);
        if guarded || buf.starts_with(SCOPED_APPEND_MAGIC) {
            let tag = if guarded {
                GUARDED_APPEND_MAGIC
            } else {
                SCOPED_APPEND_MAGIC
            };
            let (snapshot, scope): (Snapshot, String) = decode(tag, buf)?;
            if snapshot.append_creation.is_some() != guarded {
                return Err(invalid("Invalid guarded append payload"));
            }
            let [input] = inputs else {
                return Err(invalid("Invalid scoped append codec inputs"));
            };
            return Ok(Arc::new(
                LanceMutation::new(snapshot, MutationKind::Insert, Some(input.clone()))?
                    .with_storage(Some(scope), self.scan_storage.clone())?,
            ));
        }
        if let Some(payload) = buf.strip_prefix(MUTATION_MAGIC) {
            use datafusion_proto::bytes::Serializeable;
            let payload: MutationPayload = serde_json::from_slice(payload).map_err(external)?;
            if payload.snapshot.append_creation.is_some() {
                return Err(invalid("Guarded append requires scoped storage"));
            }
            let kind = match payload.predicate {
                Some(bytes) => MutationKind::Delete(
                    datafusion::logical_expr::Expr::from_bytes_with_ctx(&bytes, ctx)?,
                ),
                None => MutationKind::Insert,
            };
            if inputs.len() != usize::from(matches!(kind, MutationKind::Insert)) {
                return Err(invalid("Invalid mutation codec inputs"));
            }
            // Deny at execution so Ballista reports the error as a task failure.
            return Ok(Arc::new(
                LanceMutation::new(payload.snapshot, kind, inputs.first().cloned())?
                    .with_storage(None, self.scan_storage.clone())?,
            ));
        }
        let (payload, scope): (ScanPayload, Option<String>) = if buf.starts_with(SCOPED_MAGIC) {
            let (payload, scope): (ScanPayload, String) = decode(SCOPED_MAGIC, buf)?;
            (payload, Some(scope))
        } else if buf.starts_with(MAGIC) {
            (decode(MAGIC, buf)?, None)
        } else {
            return self.fallback.try_decode(buf, inputs, ctx);
        };
        if !inputs.is_empty() {
            return Err(invalid("LanceScan cannot have inputs"));
        }
        Ok(Arc::new(
            LanceScan::new(payload.snapshot, payload.projection, scope)?
                .with_storage(self.scan_storage.clone()),
        ))
    }
    fn try_encode(&self, node: Arc<dyn ExecutionPlan>, buf: &mut Vec<u8>) -> Result<()> {
        if let Some(vector) = node.downcast_ref::<crate::vector::VectorExec>() {
            encode_vector(&vector.table, &(&vector.table, &vector.projection), buf)
        } else if let Some(fts) = node.downcast_ref::<crate::fts::FtsExec>() {
            let tag = fts_tag(&fts.table)?;
            match &fts.table.scan_scope {
                Some(scope) => encode(tag, &(&fts.table, &fts.projection, scope), buf),
                None => encode(tag, &(&fts.table, &fts.projection), buf),
            }
        } else if let Some(mutation) = node.downcast_ref::<LanceMutation>() {
            use datafusion_proto::bytes::Serializeable;
            let predicate = match (&mutation.kind, &mutation.storage_scope) {
                (MutationKind::ScopedDelete(delete), Some(scope)) => {
                    return encode(
                        GUARDED_DELETE_MAGIC,
                        &(&mutation.snapshot, scope, delete),
                        buf,
                    );
                }
                (MutationKind::Insert, Some(scope)) => {
                    let tag = if mutation.snapshot.append_creation.is_some() {
                        GUARDED_APPEND_MAGIC
                    } else {
                        SCOPED_APPEND_MAGIC
                    };
                    return encode(tag, &(&mutation.snapshot, scope), buf);
                }
                (MutationKind::Insert, None) if mutation.snapshot.append_creation.is_none() => None,
                (MutationKind::Delete(expr), None) => Some(expr.to_bytes()?.to_vec()),
                _ => return Err(invalid("Mutation and storage binding do not match")),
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
            let payload = ScanPayload {
                snapshot: scan.snapshot.clone(),
                projection: scan.projection.clone(),
            };
            match &scan.scan_scope {
                Some(scope) => encode(SCOPED_MAGIC, &(payload, scope), buf),
                None => encode(MAGIC, &payload, buf),
            }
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
