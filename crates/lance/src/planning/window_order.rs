//! Preserve window partition ordering across Ballista's shuffle boundary.
use std::sync::Arc;

use datafusion::{
    common::{
        config::ConfigOptions,
        tree_node::{Transformed, TreeNode},
        Result,
    },
    physical_expr::{AcrossPartitions, LexOrdering, PhysicalSortExpr},
    physical_optimizer::PhysicalOptimizerRule,
    physical_plan::{
        sorts::sort::SortExec,
        windows::{BoundedWindowAggExec, WindowAggExec},
        ExecutionPlan, ExecutionPlanProperties, InputOrderMode,
    },
};

#[derive(Debug)]
pub(super) struct SerializableWindowOrdering;

impl PhysicalOptimizerRule for SerializableWindowOrdering {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let (input, partition_by) = if let Some(window) = plan.downcast_ref::<WindowAggExec>() {
                (window.input(), window.window_expr()[0].partition_by())
            } else if let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() {
                if !matches!(window.input_order_mode, InputOrderMode::Sorted) {
                    return Ok(Transformed::no(plan));
                }
                (window.input(), window.window_expr()[0].partition_by())
            } else {
                return Ok(Transformed::no(plan));
            };

            // DataFusion may omit a key like `g` under `WHERE g = 1` because
            // its equivalence properties know `g` is constant. A shuffle
            // reader does not carry that proof. Spell the constant prefix out
            // in a real SortExec so window decoding needs no hidden facts.
            let sort = input
                .downcast_ref::<SortExec>()
                .filter(|s| s.fetch().is_none());
            let ordering = match sort {
                Some(sort) => Some(sort.expr().clone()),
                None => input.equivalence_properties().output_ordering(),
            };
            let missing_constants = partition_by.iter().filter(|key| {
                matches!(
                    input.equivalence_properties().is_expr_constant(key),
                    Some(AcrossPartitions::Uniform(_))
                ) && !ordering.iter().flatten().any(|s| s.expr.eq(key))
            });
            let prefix: Vec<_> = missing_constants
                .map(|key| PhysicalSortExpr::new_default(Arc::clone(key)))
                .collect();
            if prefix.is_empty() {
                return Ok(Transformed::no(plan));
            }
            let ordering =
                LexOrdering::new(prefix.into_iter().chain(ordering.into_iter().flatten()))
                    .expect("the window partition prefix is nonempty");
            // Replace a plain sort in place; otherwise leave the existing
            // child intact, including any TopK fetch and dynamic filter.
            let (child, preserve) = sort.map_or_else(
                || (Arc::clone(input), true),
                |sort| (Arc::clone(sort.input()), sort.preserve_partitioning()),
            );
            let sorted =
                Arc::new(SortExec::new(ordering, child).with_preserve_partitioning(preserve));
            Ok(Transformed::yes(plan.with_new_children(vec![sorted])?))
        })
        .map(|result| result.data)
    }

    fn name(&self) -> &str {
        "serializable_window_ordering"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
