//! Fixture only: a weighted mean whose partial states must be merged (not
//! averaged). The OSS runtime knows nothing about this implementation.
use std::{mem::size_of_val, sync::Arc};

use datafusion::{
    arrow::{array::ArrayRef, datatypes::DataType},
    common::{cast::as_float64_array, plan_err, Result, ScalarValue},
    logical_expr::{create_udaf, Accumulator, AggregateUDF, Volatility},
};

pub fn weighted_avg() -> AggregateUDF {
    create_udaf(
        "partner_weighted_avg",
        vec![DataType::Float64, DataType::Float64],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        Arc::new(|args| {
            if args.is_distinct || !args.order_bys.is_empty() {
                return plan_err!("Fixture weighted average does not support DISTINCT or ORDER BY");
            }
            Ok(Box::<WeightedAverage>::default())
        }),
        Arc::new(vec![DataType::Float64, DataType::Float64]),
    )
    .with_aliases(["partner_wavg"])
}

#[derive(Debug, Default)]
struct WeightedAverage {
    weighted_sum: f64,
    weight: f64,
}

impl Accumulator for WeightedAverage {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let prices = as_float64_array(&values[0])?;
        let weights = as_float64_array(&values[1])?;
        let mut rows = 0;
        for (price, weight) in prices.iter().zip(weights.iter()) {
            if let (Some(price), Some(weight)) = (price, weight) {
                self.weighted_sum += price * weight;
                self.weight += weight;
                rows += 1;
            }
        }
        if rows > 0 {
            eprintln!(
                "DEMO_AGGREGATE update pid={} rows={rows}",
                std::process::id()
            );
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let sums = as_float64_array(&states[0])?;
        let weights = as_float64_array(&states[1])?;
        for (sum, weight) in sums.iter().zip(weights.iter()) {
            if let (Some(sum), Some(weight)) = (sum, weight) {
                self.weighted_sum += sum;
                self.weight += weight;
            }
        }
        if !sums.is_empty() {
            eprintln!(
                "DEMO_AGGREGATE merge pid={} states={}",
                std::process::id(),
                sums.len()
            );
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.weighted_sum.into(), self.weight.into()])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64(
            (self.weight != 0.0).then(|| self.weighted_sum / self.weight),
        ))
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }
}
