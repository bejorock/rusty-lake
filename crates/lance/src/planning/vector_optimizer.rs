//! Optional native top-k for the full exact relation. Unknown shapes keep the
//! correct scored-stream baseline; legacy bounded sources are never rewritten.
use crate::{vector::validate_filter, LanceProvider};
use datafusion::{
    common::{
        tree_node::{Transformed, TreeNode},
        Result,
    },
    datasource::{provider_as_source, source_as_provider},
    logical_expr::{Expr, LogicalPlan},
    optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule},
};
use std::sync::Arc;

#[derive(Debug)]
pub struct ExactVectorTopK;

// Resolve a direct column through a plain projection. Computed expressions,
// aliases of expressions and ambiguity are intentionally left to the baseline.
pub(crate) use crate::ann_planner::SearchBoundaryAnalyzer;

pub(crate) fn through_projection(
    expr: Expr,
    p: &datafusion::logical_expr::Projection,
) -> Result<Expr> {
    expr.transform_up(|expr| {
        if let Expr::Column(column) = &expr {
            let index = p.schema.index_of_column(column)?;
            let selected = p.expr[index].clone().unalias();
            if !matches!(selected, Expr::Column(_)) {
                return Err(crate::invalid(
                    "Computed vector projection is not eligible for top-k fusion",
                ));
            }
            return Ok(Transformed::yes(selected));
        }
        Ok(Transformed::no(expr))
    })
    .map(|t| t.data)
}

impl OptimizerRule for ExactVectorTopK {
    fn name(&self) -> &str {
        "lance_exact_vector_top_k"
    }
    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Sort(sort) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let Some(k) = sort.fetch.filter(|k| (1..=10_000).contains(k)) else {
            return Ok(Transformed::no(plan));
        };
        if sort.expr.len() != 1 || !sort.expr[0].asc || sort.expr[0].nulls_first {
            return Ok(Transformed::no(plan));
        }
        let mut ordering = sort.expr[0].expr.clone();
        let mut filters: Vec<Expr> = vec![];
        let mut input = sort.input.as_ref();
        loop {
            match input {
                LogicalPlan::Projection(p) => {
                    // Do not move truncation ahead of computed/volatile/erroring
                    // output expressions, even if the sort itself is a column.
                    if p.expr
                        .iter()
                        .any(|expr| !matches!(expr.clone().unalias(), Expr::Column(_)))
                    {
                        return Ok(Transformed::no(plan));
                    }
                    let Ok(mapped) = through_projection(ordering.clone(), p) else {
                        return Ok(Transformed::no(plan));
                    };
                    ordering = mapped;
                    let mapped = filters
                        .iter()
                        .cloned()
                        .map(|e| through_projection(e, p))
                        .collect::<Result<Vec<_>>>();
                    let Ok(mapped) = mapped else {
                        return Ok(Transformed::no(plan));
                    };
                    filters = mapped;
                    input = p.input.as_ref();
                }
                LogicalPlan::Filter(filter) => {
                    filters.push(filter.predicate.clone());
                    input = filter.input.as_ref();
                }
                LogicalPlan::TableScan(scan) => {
                    let Ok(provider) = source_as_provider(&scan.source) else {
                        return Ok(Transformed::no(plan));
                    };
                    let Some(table) = provider
                        .downcast_ref::<LanceProvider>()
                        .and_then(LanceProvider::as_vector)
                    else {
                        return Ok(Transformed::no(plan));
                    };
                    if !table.is_scored_relation() || table.has_native_top_k() {
                        return Ok(Transformed::no(plan));
                    }
                    let Expr::Column(column) = &ordering else {
                        return Ok(Transformed::no(plan));
                    };
                    if column.name != "_distance"
                        || scan.projected_schema.index_of_column(column).is_err()
                    {
                        return Ok(Transformed::no(plan));
                    }
                    filters.extend(scan.filters.iter().cloned());
                    // Strip qualifiers only after verifying every referenced column
                    // against this source. No joins/subqueries are traversed.
                    let predicate = filters
                        .into_iter()
                        .reduce(Expr::and)
                        .map(|expr| {
                            expr.transform_up(|expr| {
                                if let Expr::Column(mut c) = expr {
                                    scan.projected_schema.index_of_column(&c)?;
                                    c.relation = None;
                                    Ok(Transformed::yes(Expr::Column(c)))
                                } else {
                                    Ok(Transformed::no(expr))
                                }
                            })
                            .map(|t| t.data)
                        })
                        .transpose();
                    let Ok(predicate) = predicate else {
                        return Ok(Transformed::no(plan));
                    };
                    if predicate
                        .as_ref()
                        .is_some_and(|p| validate_filter(p, table.source_schema()).is_err())
                    {
                        return Ok(Transformed::no(plan));
                    }
                    let Ok(fused) = table.fuse_native_top_k(k, predicate) else {
                        return Ok(Transformed::no(plan));
                    };
                    let source = provider_as_source(Arc::new(LanceProvider::vector(fused)));
                    // Keep final SQL operators (including OFFSET and residual
                    // filter) and the projected schema exactly as planned.
                    let input = sort
                        .input
                        .as_ref()
                        .clone()
                        .transform_up(|node| {
                            if let LogicalPlan::TableScan(mut s) = node {
                                s.source = source.clone();
                                Ok(Transformed::yes(LogicalPlan::TableScan(s)))
                            } else {
                                Ok(Transformed::no(node))
                            }
                        })?
                        .data;
                    let mut sort = sort.clone();
                    sort.input = Arc::new(input);
                    return Ok(Transformed::yes(LogicalPlan::Sort(sort)));
                }
                _ => return Ok(Transformed::no(plan)),
            }
        }
    }
}
