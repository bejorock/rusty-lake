//! Fixture only: count increases over the previous non-NULL value in each
//! ordered partition. Like LAG, this function does not use the frame bounds.
use std::sync::Arc;

use datafusion::{
    arrow::{
        array::{ArrayRef, Int64Array},
        datatypes::DataType,
    },
    common::{cast::as_int64_array, Result},
    logical_expr::{create_udwf, PartitionEvaluator, Volatility, WindowUDF},
};

pub fn rising_count() -> WindowUDF {
    create_udwf(
        "partner_rising_count",
        DataType::Int64,
        Arc::new(DataType::Int64),
        Volatility::Immutable,
        Arc::new(|| Ok(Box::new(RisingCount))),
    )
    .with_aliases(["partner_rises"])
}

#[derive(Debug)]
struct RisingCount;

impl PartitionEvaluator for RisingCount {
    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> Result<ArrayRef> {
        let input = as_int64_array(&values[0])?;
        let mut previous = None;
        let mut count = 0_i64;
        let output = Int64Array::from_iter_values(input.iter().map(|current| {
            if let Some(current) = current {
                count += i64::from(previous.is_some_and(|value| current > value));
                previous = Some(current);
            }
            count
        }));
        if num_rows > 0 {
            eprintln!(
                "DEMO_WINDOW evaluate pid={} rows={num_rows}",
                std::process::id()
            );
        }
        Ok(Arc::new(output))
    }
}
