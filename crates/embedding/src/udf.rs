use crate::provider::EmbeddingProfile;
use crate::{configured_profile, embed_texts, error, validate_text, EmbeddingRuntime};
use arrow::{
    array::{Array, ArrayRef, FixedSizeListArray, StringArray},
    datatypes::{DataType, Field},
};
use async_trait::async_trait;
use datafusion::{
    common::Result,
    logical_expr::{
        async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl},
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    },
    prelude::SessionContext,
};
use std::{
    hash::{Hash, Hasher},
    sync::Arc,
};
pub fn register(ctx: &SessionContext) -> anyhow::Result<()> {
    register_profile(ctx, configured_profile()?)
}

pub fn register_profile(ctx: &SessionContext, profile: EmbeddingProfile) -> anyhow::Result<()> {
    ctx.register_udf(udf(profile, None)?);
    Ok(())
}

pub(crate) fn udf(
    profile: EmbeddingProfile,
    runtime: Option<EmbeddingRuntime>,
) -> anyhow::Result<ScalarUDF> {
    profile.validate()?;
    Ok(AsyncScalarUDF::new(Arc::new(Embed {
        profile,
        runtime,
        signature: Signature::exact(vec![DataType::Utf8, DataType::Utf8], Volatility::Volatile),
    }))
    .into_scalar_udf())
}
pub(crate) fn output_type(profile: &EmbeddingProfile) -> DataType {
    DataType::FixedSizeList(
        Arc::new(Field::new("item", DataType::Float32, true)),
        profile.dimensions as i32,
    )
}
#[derive(Debug)]
struct Embed {
    profile: EmbeddingProfile,
    signature: Signature,
    runtime: Option<EmbeddingRuntime>,
}
// The runtime is process-local. DataFusion and the codec identify the SQL
// function by the full profile, independent of which process executes it.
impl PartialEq for Embed {
    fn eq(&self, other: &Self) -> bool {
        self.profile == other.profile && self.signature == other.signature
    }
}
impl Eq for Embed {}
impl Hash for Embed {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.profile.hash(state);
        self.signature.hash(state);
    }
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
                validate_text(text)?;
                inputs.push(text.to_owned());
            }
        }
        let vectors = match &self.runtime {
            Some(runtime) => runtime.embed(&self.profile, &inputs).await?,
            None => embed_texts(&self.profile, &inputs).await?,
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
