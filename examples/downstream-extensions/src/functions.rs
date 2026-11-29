use std::sync::Arc;

use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::{Array, Int64Array},
        datatypes::DataType,
    },
    common::{exec_err, Result},
    logical_expr::{
        async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl},
        create_udf, ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        Volatility,
    },
};

fn add(args: &[ColumnarValue], rows: usize, offset: i64) -> Result<ColumnarValue> {
    let input = args[0].clone().into_array(rows)?;
    let Some(input) = input.as_any().downcast_ref::<Int64Array>() else {
        return exec_err!("Expected a BIGINT");
    };
    let result = input
        .iter()
        .map(|value| value.and_then(|n| n.checked_add(offset)));
    Ok(ColumnarValue::Array(Arc::new(Int64Array::from_iter(
        result,
    ))))
}

pub fn scalar() -> ScalarUDF {
    create_udf(
        "partner_plus_one",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(|args| {
            add(
                args,
                args.iter()
                    .find_map(|value| match value {
                        ColumnarValue::Array(array) => Some(array.len()),
                        _ => None,
                    })
                    .unwrap_or(1),
                1,
            )
        }),
    )
}

pub fn asynchronous() -> ScalarUDF {
    AsyncScalarUDF::new(Arc::new(PartnerAsync(Signature::exact(
        vec![DataType::Int64],
        Volatility::Volatile,
    ))))
    .into_scalar_udf()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct PartnerAsync(Signature);

impl ScalarUDFImpl for PartnerAsync {
    fn name(&self) -> &str {
        "partner_async"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("Expected async execution")
    }
}

#[async_trait]
impl AsyncScalarUDFImpl for PartnerAsync {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        tokio::task::yield_now().await;
        eprintln!("DEMO_ASYNC pid={}", std::process::id());
        add(&args.args, args.number_rows, 10)
    }
}
