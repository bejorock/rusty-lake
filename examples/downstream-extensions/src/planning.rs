//! Test-only logical optimization installed by the downstream frontend.
use datafusion::{
    common::{tree_node::Transformed, Result},
    datasource::source_as_provider,
    logical_expr::{lit, Expr, Filter, LogicalPlan, Operator},
    optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule},
    scalar::ScalarValue,
};

use crate::source::PartnerTable;

#[derive(Debug)]
pub struct PartnerFilter;

impl OptimizerRule for PartnerFilter {
    fn name(&self) -> &str {
        "partner_integer_filter"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Filter(filter) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
            return Ok(Transformed::no(plan));
        };
        if !source_as_provider(&scan.source).is_ok_and(|source| source.is::<PartnerTable>()) {
            return Ok(Transformed::no(plan));
        }
        let Expr::BinaryExpr(comparison) = &filter.predicate else {
            return Ok(Transformed::no(plan));
        };
        let Expr::BinaryExpr(division) = comparison.left.as_ref() else {
            return Ok(Transformed::no(plan));
        };
        if comparison.op != Operator::Eq
            || !matches!(
                comparison.right.as_ref(),
                Expr::Literal(ScalarValue::Int64(Some(1)), _)
            )
            || division.op != Operator::Divide
            || !matches!(
                division.right.as_ref(),
                Expr::Literal(ScalarValue::Int64(Some(2)), _)
            )
            || !matches!(division.left.as_ref(), Expr::Column(col) if col.name == "id")
        {
            return Ok(Transformed::no(plan));
        }
        // Signed integer division truncates toward zero. A quotient of 1 for
        // divisor 2 means [2, 3], including correct handling of negative IDs.
        let id = division.left.as_ref().clone();
        let predicate = id.clone().gt_eq(lit(2i64)).and(id.lt_eq(lit(3i64)));
        Ok(Transformed::yes(LogicalPlan::Filter(Filter::try_new(
            predicate,
            filter.input.clone(),
        )?)))
    }
}
