use crate::{error, provider::EmbeddingProfile, udf::udf, EmbeddingRuntime};
use datafusion::{common::Result, logical_expr::ScalarUDF};
use std::sync::Arc;
pub(crate) const MAGIC: &[u8] = b"erica-embedding-v1\0";
/// Codec metadata is configuration only. Never initialize clients or call APIs here.
pub fn encode_udf(node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<bool> {
    if node.name() != "embed" {
        return Ok(false);
    }
    // AsyncScalarUDF keeps its implementation private in DataFusion 54. Use a
    // codec-only probe (no argument fields), never ordinary SQL field metadata,
    // to recover the bound profile. Real planning always supplies two fields.
    let literal = datafusion::common::ScalarValue::Utf8(Some("default".into()));
    let field = node.return_field_from_args(datafusion::logical_expr::ReturnFieldArgs {
        arg_fields: &[],
        scalar_arguments: &[Some(&literal), None],
    })?;
    let encoded = field
        .metadata()
        .get("erica.embedding.profile")
        .ok_or_else(|| error("missing embedding profile identity"))?;
    let profile: EmbeddingProfile =
        serde_json::from_str(encoded).map_err(|_| error("invalid embedding profile identity"))?;
    if *node != udf(profile.clone(), None).map_err(|_| error("invalid embedding profile"))? {
        return Err(error("embedding profile mismatch"));
    }
    buf.extend_from_slice(MAGIC);
    serde_json::to_writer(buf, &profile)
        .map_err(|_| error("could not encode embedding profile"))?;
    Ok(true)
}
pub fn decode_udf(name: &str, buf: &[u8]) -> Result<Option<Arc<ScalarUDF>>> {
    decode_udf_with_runtime(name, buf, None)
}

pub fn decode_udf_with_runtime(
    name: &str,
    buf: &[u8],
    runtime: Option<EmbeddingRuntime>,
) -> Result<Option<Arc<ScalarUDF>>> {
    if name != "embed" {
        return Ok(None);
    }
    let data = buf
        .strip_prefix(MAGIC)
        .ok_or_else(|| error("unsupported embedding codec"))?;
    let profile = serde_json::from_slice(data).map_err(|_| error("invalid embedding codec"))?;
    Ok(Some(Arc::new(
        udf(profile, runtime).map_err(|_| error("invalid embedding profile"))?,
    )))
}
/// Recover only the bound, non-secret configuration of our registered embed UDF.
pub fn bound_profile(node: &ScalarUDF) -> Result<EmbeddingProfile> {
    let mut bytes = Vec::new();
    if !encode_udf(node, &mut bytes)? {
        return Err(error("expected the registered embed function"));
    }
    serde_json::from_slice(&bytes[MAGIC.len()..])
        .map_err(|_| error("invalid embedding profile identity"))
}
