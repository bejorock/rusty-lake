//! Versioned wire tags and codecs shared by every service. Payload bytes are
//! part of the contract, so tags and helper framing live here once.
mod logical;
mod physical;

use std::sync::Arc;

use datafusion::common::Result;
use datafusion_proto::{
    logical_plan::LogicalExtensionCodec, physical_plan::PhysicalExtensionCodec,
};
use serde::Serialize;

use crate::{external, invalid};

const VECTOR_MAGIC: &[u8] = b"erica-lance-vector-exact-v1\0";
const VECTOR_RELATION_MAGIC: &[u8] = b"erica-lance-vector-relation-v1\0";
const VECTOR_ANN_MAGIC: &[u8] = b"erica-lance-vector-bounded-ann-v1\0";
const FTS_MAGIC: &[u8] = b"erica-lance-fts-v1\0";
const MAGIC: &[u8] = b"erica-lance-v1\0";
const MUTATION_MAGIC: &[u8] = b"erica-lance-mutation-v1\0";

pub fn logical_codec() -> Arc<dyn LogicalExtensionCodec> {
    Arc::new(logical::LogicalCodec::default())
}
pub fn physical_codec() -> Arc<dyn PhysicalExtensionCodec> {
    Arc::new(physical::PhysicalCodec::default())
}

pub fn physical_codec_with_embedding(
    runtime: rusty_lake_embedding::EmbeddingRuntime,
) -> Arc<dyn PhysicalExtensionCodec> {
    Arc::new(physical::PhysicalCodec::with_embedding(runtime))
}

fn vector_tag(table: &crate::VectorTable) -> &'static [u8] {
    if table.is_sql_bounded_ann() {
        VECTOR_ANN_MAGIC
    } else if table.is_scored_relation() {
        VECTOR_RELATION_MAGIC
    } else {
        VECTOR_MAGIC
    }
}

fn vector_payload(buf: &[u8]) -> Option<&[u8]> {
    buf.strip_prefix(VECTOR_ANN_MAGIC)
        .or_else(|| buf.strip_prefix(VECTOR_RELATION_MAGIC))
        .or_else(|| buf.strip_prefix(VECTOR_MAGIC))
}

fn validate_vector_tag(buf: &[u8], table: &crate::VectorTable) -> Result<()> {
    if buf.starts_with(VECTOR_RELATION_MAGIC) != table.is_scored_relation()
        || buf.starts_with(VECTOR_ANN_MAGIC) != table.is_sql_bounded_ann()
    {
        return Err(invalid("Vector provider mode does not match wire tag"));
    }
    Ok(())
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
