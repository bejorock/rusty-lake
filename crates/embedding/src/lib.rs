mod cache;
mod openai;
pub mod provider;
#[cfg(test)]
mod tests;

use arrow::{
    array::{Array, ArrayRef, FixedSizeListArray, StringArray},
    datatypes::{DataType, Field},
};
use async_trait::async_trait;
use datafusion::{
    common::{DataFusionError, Result},
    logical_expr::{
        async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl},
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    },
    prelude::SessionContext,
};
use provider::EmbeddingProfile;
use std::sync::{Arc, OnceLock};
const MAGIC: &[u8] = b"erica-embedding-v1\0";

fn error(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Execution(message.into())
}
fn load() -> anyhow::Result<()> {
    static LOADED: OnceLock<bool> = OnceLock::new();
    anyhow::ensure!(
        *LOADED.get_or_init(|| match dotenvy::dotenv() {
            Ok(_) => true,
            Err(e) => e.not_found(),
        }),
        "could not load embedding .env"
    );
    Ok(())
}
fn setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}
pub fn configured_profile() -> anyhow::Result<EmbeddingProfile> {
    load()?;
    let profile = EmbeddingProfile {
        provider: setting("EMBEDDING_PROVIDER", "openai"),
        model: setting("EMBEDDING_MODEL", "text-embedding-3-small"),
        dimensions: setting("EMBEDDING_DIMENSIONS", "1536").parse()?,
        version: setting("EMBEDDING_PROFILE_VERSION", "1"),
        mode: setting("EMBEDDING_MODE", "document"),
        scope: setting("EMBEDDING_CACHE_SCOPE", "development"),
    };
    profile.validate()?;
    Ok(profile)
}
pub fn register(ctx: &SessionContext) -> anyhow::Result<()> {
    ctx.register_udf(udf(configured_profile()?)?);
    Ok(())
}
fn udf(profile: EmbeddingProfile) -> anyhow::Result<ScalarUDF> {
    profile.validate()?;
    Ok(AsyncScalarUDF::new(Arc::new(Embed {
        profile,
        signature: Signature::exact(vec![DataType::Utf8, DataType::Utf8], Volatility::Volatile),
    }))
    .into_scalar_udf())
}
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
    if *node != udf(profile.clone()).map_err(|_| error("invalid embedding profile"))? {
        return Err(error("embedding profile mismatch"));
    }
    buf.extend_from_slice(MAGIC);
    serde_json::to_writer(buf, &profile)
        .map_err(|_| error("could not encode embedding profile"))?;
    Ok(true)
}
pub fn decode_udf(name: &str, buf: &[u8]) -> Result<Option<Arc<ScalarUDF>>> {
    if name != "embed" {
        return Ok(None);
    }
    let data = buf
        .strip_prefix(MAGIC)
        .ok_or_else(|| error("unsupported embedding codec"))?;
    let profile = serde_json::from_slice(data).map_err(|_| error("invalid embedding codec"))?;
    Ok(Some(Arc::new(
        udf(profile).map_err(|_| error("invalid embedding profile"))?,
    )))
}
fn output_type(profile: &EmbeddingProfile) -> DataType {
    DataType::FixedSizeList(
        Arc::new(Field::new("item", DataType::Float32, true)),
        profile.dimensions as i32,
    )
}
#[derive(Debug, PartialEq, Eq, Hash)]
struct Embed {
    profile: EmbeddingProfile,
    signature: Signature,
}
impl ScalarUDFImpl for Embed {
    fn name(&self) -> &str {
        "embed"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(output_type(&self.profile))
    }
    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<Arc<Field>> {
        if !matches!(args.scalar_arguments.first(), Some(Some(datafusion::common::ScalarValue::Utf8(Some(name)))) if name == "default")
        {
            return Err(error("embed requires the literal profile 'default'"));
        }
        let field = Field::new("embed", output_type(&self.profile), true);
        if args.arg_fields.is_empty() {
            // Private codec introspection only: no client/provider initialization.
            let metadata = std::collections::HashMap::from([(
                "erica.embedding.profile".into(),
                serde_json::to_string(&self.profile)
                    .map_err(|_| error("invalid embedding profile"))?,
            )]);
            return Ok(Arc::new(field.with_metadata(metadata)));
        }
        // AsyncMapper replaces this expression with a physical Column, dropping
        // top-level field metadata in DF54. Do not put transport identity on the
        // SQL result field: aggregates compare logical/physical fields exactly.
        Ok(Arc::new(field))
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Err(error("embed requires asynchronous execution"))
    }
}
#[async_trait]
impl AsyncScalarUDFImpl for Embed {
    fn ideal_batch_size(&self) -> Option<usize> {
        Some(64)
    }
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let local =
            configured_profile().map_err(|_| error("invalid executor embedding profile"))?;
        if local != self.profile {
            return Err(error(
                "executor embedding profile differs from planned profile",
            ));
        }
        let columns = args
            .args
            .into_iter()
            .map(|arg| arg.into_array(args.number_rows))
            .collect::<Result<Vec<_>>>()?;
        let profiles = columns[0]
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| error("embed profile must be UTF8"))?;
        let texts = columns[1]
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| error("embed text must be UTF8"))?;
        let mut inputs = Vec::new();
        for i in 0..texts.len() {
            if profiles.is_null(i) || profiles.value(i) != "default" {
                return Err(error("only the default embedding profile is configured"));
            }
            if !texts.is_null(i) {
                let text = texts.value(i);
                if text.trim().is_empty() || text.len() > 4096 {
                    return Err(error(
                        "embed text must be nonempty and at most 4096 UTF8 bytes",
                    ));
                }
                inputs.push(text.to_owned());
            }
        }
        let vectors = if inputs.is_empty() {
            vec![]
        } else {
            let provider = openai::OpenAi::from_env()
                .map_err(|_| error("embedding provider credentials are missing or invalid"))?;
            cache::embed(&self.profile, &inputs, &provider)
                .await
                .map_err(|e| error(e.to_string()))?
        };
        let mut vectors = vectors.into_iter();
        let values = (0..texts.len()).map(|i| {
            if texts.is_null(i) {
                None
            } else {
                Some(
                    vectors
                        .next()
                        .expect("validated output count")
                        .into_iter()
                        .map(Some),
                )
            }
        });
        let array = FixedSizeListArray::from_iter_primitive::<arrow::datatypes::Float32Type, _, _>(
            values,
            self.profile.dimensions as i32,
        );
        Ok(ColumnarValue::Array(Arc::new(array) as ArrayRef))
    }
}
