use std::sync::Arc;

use datafusion::{
    arrow::datatypes::DataType,
    logical_expr::{
        create_udaf, create_udf, create_udwf, AggregateUDF, ScalarUDF, Volatility, WindowUDF,
    },
};
use query_runtime::ExecutionExtensions;

fn scalar(name: &str) -> ScalarUDF {
    create_udf(
        name,
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|args| Ok(args[0].clone())),
    )
}

fn aggregate(name: &str) -> AggregateUDF {
    create_udaf(
        name,
        vec![DataType::Int64],
        Arc::new(DataType::Int64),
        Volatility::Immutable,
        Arc::new(|_| unreachable!("registration must not construct an accumulator")),
        Arc::new(vec![DataType::Int64]),
    )
}

fn window(name: &str) -> WindowUDF {
    create_udwf(
        name,
        DataType::Int64,
        Arc::new(DataType::Int64),
        Volatility::Immutable,
        Arc::new(|| unreachable!("registration must not construct an evaluator")),
    )
}

#[test]
fn registers_a_window_without_a_connector_codec() {
    let extensions = ExecutionExtensions::new()
        .with_window_udf(window("fixture_rise").with_aliases(["fixture_rises"]))
        .unwrap();
    let udwf = extensions.window_functions().next().unwrap();
    assert_eq!(udwf.name(), "fixture_rise");
    assert_eq!(udwf.aliases(), &["fixture_rises"]);
    assert_eq!(extensions.window_functions().count(), 1);
    assert_eq!(ExecutionExtensions::new().window_functions().count(), 0);
}

#[test]
fn windows_cannot_shadow_builtins_or_other_extensions() {
    for name in ["row_number", "sum", "embed", "FixtureUppercase"] {
        assert!(ExecutionExtensions::new()
            .with_window_udf(window(name))
            .is_err());
    }
    assert!(ExecutionExtensions::new()
        .with_window_udf(window("fixture_rise").with_aliases(["lag"]))
        .is_err());
    assert!(ExecutionExtensions::new()
        .with_window_udf(window("fixture_rise").with_aliases(["fixture_rise"]))
        .is_err());
    let extensions = ExecutionExtensions::new()
        .with_scalar_udf(scalar("fixture_scalar"))
        .unwrap()
        .with_aggregate_udf(aggregate("fixture_total"))
        .unwrap()
        .with_window_udf(window("fixture_rise").with_aliases(["fixture_rises"]))
        .unwrap();
    assert!(extensions
        .clone()
        .with_window_udf(window("fixture_scalar"))
        .is_err());
    assert!(extensions
        .clone()
        .with_window_udf(window("fixture_total"))
        .is_err());
    assert!(extensions
        .clone()
        .with_aggregate_udf(aggregate("fixture_rises"))
        .is_err());
    assert!(extensions
        .clone()
        .with_scalar_udf(scalar("fixture_rises"))
        .is_err());
    assert!(extensions.with_window_udf(window("fixture_rise")).is_err());
}

#[test]
fn registers_an_aggregate_without_a_connector_codec() {
    let extensions = ExecutionExtensions::new()
        .with_aggregate_udf(aggregate("fixture_weighted_avg").with_aliases(["fixture_wavg"]))
        .unwrap();
    let udaf = extensions.aggregate_functions().next().unwrap();
    assert_eq!(udaf.name(), "fixture_weighted_avg");
    assert_eq!(udaf.aliases(), &["fixture_wavg"]);
    assert_eq!(extensions.aggregate_functions().count(), 1);
    assert_eq!(extensions.scalar_functions().count(), 0);
    assert_eq!(ExecutionExtensions::new().aggregate_functions().count(), 0);
}

#[test]
fn aggregates_cannot_shadow_builtins_or_other_extensions() {
    for name in ["sum", "row_number", "embed", "FixtureUppercase"] {
        assert!(
            ExecutionExtensions::new()
                .with_aggregate_udf(aggregate(name))
                .is_err(),
            "accepted {name}"
        );
    }
    assert!(ExecutionExtensions::new()
        .with_aggregate_udf(aggregate("fixture_a").with_aliases(["sum"]))
        .is_err());
    assert!(ExecutionExtensions::new()
        .with_aggregate_udf(aggregate("fixture_a").with_aliases(["fixture_a"]))
        .is_err());
    let extensions = ExecutionExtensions::new()
        .with_scalar_udf(scalar("fixture_scalar"))
        .unwrap()
        .with_aggregate_udf(aggregate("fixture_a").with_aliases(["fixture_alias"]))
        .unwrap();
    assert!(extensions
        .clone()
        .with_scalar_udf(scalar("fixture_alias"))
        .is_err());
    assert!(extensions
        .clone()
        .with_aggregate_udf(aggregate("fixture_scalar"))
        .is_err());
    assert!(extensions
        .with_aggregate_udf(aggregate("fixture_b").with_aliases(["fixture_a"]))
        .is_err());
}
