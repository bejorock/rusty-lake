//! Preserve SQL NOT IN semantics before DF54's sort-merge planner drops
//! Join::null_aware. Use ordinary distributable operators, not shared in-process
//! hash-join state. The RHS is evaluated twice; reject volatile/outer references.
use datafusion::{
    common::{
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
        JoinType, Result,
    },
    datasource::{source_as_provider, MemTable},
    functions_aggregate::expr_fn::count,
    logical_expr::{lit, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder},
    optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule},
};

#[derive(Debug)]
pub struct NullAwareAntiJoin;

impl OptimizerRule for NullAwareAntiJoin {
    fn name(&self) -> &str {
        "distributable_null_aware_anti_join"
    }
    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }
    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(join) = &plan else {
            return Ok(Transformed::no(plan));
        };
        if !join.null_aware {
            return Ok(Transformed::no(plan));
        }
        if join.join_type != JoinType::LeftAnti || join.on.len() != 1 || join.filter.is_some() {
            return Err(crate::invalid(
                "Unsupported null-aware anti join shape; refusing incorrect NOT IN results",
            ));
        }
        let mut safe = true;
        join.right.apply(|node| {
            // Two executions of an unordered/partial input can choose different
            // rows. Do not trade a silent wrong answer for broader SQL support.
            if matches!(node, LogicalPlan::Limit(_) | LogicalPlan::Extension(_))
                || matches!(node, LogicalPlan::Sort(sort) if sort.fetch.is_some())
                || matches!(node, LogicalPlan::TableScan(scan) if scan.fetch.is_some())
            {
                safe = false;
            }
            if let LogicalPlan::TableScan(scan) = node {
                let provider = source_as_provider(&scan.source)?;
                // Ordinary lakehouse tables pin a Lance version. Search sources
                // can choose tied/approximate candidates independently per scan;
                // arbitrary third-party providers may not have snapshot reads.
                safe &= provider.downcast_ref::<MemTable>().is_some()
                    || provider
                        .downcast_ref::<crate::LanceProvider>()
                        .is_some_and(|p| p.as_table().is_some())
                    || provider.downcast_ref::<crate::LanceTable>().is_some();
            }
            node.apply_expressions(|expr| {
                if expr.is_volatile()
                    || expr.contains_outer()
                    || expr.exists(|part| {
                        Ok(matches!(
                            part,
                            Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)
                        ))
                    })?
                {
                    safe = false;
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        let (left_key, right_key) = &join.on[0];
        if !safe || left_key.is_volatile() || right_key.is_volatile() {
            return Err(crate::invalid(
                "Volatile, correlated or bounded NOT IN input cannot be safely evaluated twice",
            ));
        }
        // The null tests must use the same key types as the equality join.
        // Standard SQL analysis normally inserts these casts before this rule.
        if left_key.get_type(join.left.schema())? != right_key.get_type(join.right.schema())? {
            return Err(crate::invalid(
                "NOT IN join keys require explicit matching types",
            ));
        }
        let total = config.alias_generator().next("__not_in_total");
        let non_null = config.alias_generator().next("__not_in_non_null");
        let alias = config.alias_generator().next("__not_in_stats");
        let stats = LogicalPlanBuilder::from(join.right.as_ref().clone())
            .aggregate(
                Vec::<Expr>::new(),
                vec![
                    count(lit(1i64)).alias(&total),
                    count(right_key.clone()).alias(&non_null),
                ],
            )?
            .alias(alias)?
            .build()?;
        let total_expr = Expr::Column(stats.schema().columns()[0].clone());
        let non_null_expr = Expr::Column(stats.schema().columns()[1].clone());
        let mut anti = join.clone();
        anti.null_aware = false;
        let columns = join
            .schema
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        let rewritten = LogicalPlanBuilder::from(LogicalPlan::Join(anti))
            .cross_join(stats)?
            .filter(
                total_expr.clone().eq(lit(0i64)).or(left_key
                    .clone()
                    .is_not_null()
                    .and(total_expr.eq(non_null_expr))),
            )?
            .project(columns)?
            .build()?;
        Ok(Transformed::yes(rewritten))
    }
}
