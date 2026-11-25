//! SQL-bounded ANN is an explicit approximate contract, not an enumerable table.
//! Bind once before optimizer rules can discard/rearrange the required query shape.
//!
//! The bound is scoped to the subtree that actually contains the ANN scan: each
//! `ORDER BY _distance ASC LIMIT n` boundary is validated and fused independently.
//! Joins, unions, aggregates and subquery aliases are transparent containers for
//! the search for *other* boundaries, but a bound is never inferred across one of
//! them. A bare SQL-bounded ANN scan (one without its own local boundary) is an
//! error, including when its enclosing `LIMIT` sits above a join or alias.
use crate::{invalid, vector::validate_filter, LanceProvider};
use datafusion::{
    common::{config::ConfigOptions, tree_node::TreeNode, Result},
    datasource::{provider_as_source, source_as_provider},
    logical_expr::{Expr, FetchType, LogicalPlan, SkipType},
    optimizer::analyzer::AnalyzerRule,
};
use std::sync::Arc;

/// Validate and bind explicit ANN sources within their own query subtrees.
#[derive(Debug)]
pub struct SearchBoundaryAnalyzer;

const MAX_BOUND: usize = 10_000;

fn fail() -> datafusion::error::DataFusionError {
    invalid("SQL-bounded ANN requires a local subtree with direct column projections, supported WHERE, ORDER BY _distance ASC NULLS LAST and literal LIMIT (OFFSET+LIMIT <=10000); one bound cannot be inferred through joins, aggregates, unions, secondary sorts, source aliases or nested boundaries")
}

fn ann_table(plan: &LogicalPlan) -> Option<crate::VectorTable> {
    let LogicalPlan::TableScan(scan) = plan else {
        return None;
    };
    source_as_provider(&scan.source)
        .ok()?
        .downcast_ref::<LanceProvider>()?
        .as_vector()
        .filter(|t| t.is_sql_bounded_ann())
        .cloned()
}

/// Rebuild the linear spine collected above a rewritten leaf. Each spine node has
/// exactly one input, so `with_new_exprs` preserves the plan while swapping in
/// the fused scan.
fn rebuild_spine(spine: &[&LogicalPlan], leaf: LogicalPlan) -> Result<LogicalPlan> {
    let mut rebuilt = leaf;
    for node in spine.iter().rev() {
        rebuilt = node.with_new_exprs(node.expressions(), vec![rebuilt])?;
    }
    Ok(rebuilt)
}

// Compare validated predicates after the same deterministic DataFusion folding
// used between frontend analysis and scheduler analysis. Never weaken the filter.
fn canonical(
    predicate: Option<Expr>,
    schema: &arrow_schema::Schema,
    config: &ConfigOptions,
) -> Result<Option<Expr>> {
    use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
    let schema = Arc::new(datafusion::common::DFSchema::try_from(schema.clone())?);
    let context = SimplifyContext::builder()
        .with_schema(schema)
        .with_config_options(Arc::new(config.clone()))
        .build();
    predicate
        .map(|p| ExprSimplifier::new(context).simplify(p))
        .transpose()
}

/// Analyze one query scope. A scope is a linear spine of projections/filters/
/// limits/sorts ending either at a table scan or at a container plan (join,
/// union, aggregate, subquery alias, ...). Container inputs are separate scopes:
/// their own boundaries are validated recursively and a limit above the
/// container is never used as a bound for a scan inside it.
fn analyze_scope(plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
    let mut spine: Vec<&LogicalPlan> = Vec::new();
    let mut node = &plan;
    // Index in `spine` of the first node that supplies a row bound. The first
    // boundary encountered from the root is the tightest we need to honor; any
    // additional limits below it only narrow the result further.
    let mut boundary: Option<usize> = None;
    let mut k = Some(0usize);
    let mut boundary_invalid = false;
    let mut sort_count = 0usize;
    let mut sort_index = None;
    let mut bad_sort = false;
    let mut computed_projection = false;
    // Only filters below the boundary may become an ANN prefilter. Filters above
    // it are post-filters and must keep their position in the plan.
    let mut filters: Vec<(usize, Expr)> = Vec::new();
    loop {
        match node {
            LogicalPlan::Projection(p) => {
                if p.expr
                    .iter()
                    .any(|e| !matches!(e.clone().unalias(), Expr::Column(_)))
                {
                    computed_projection = true;
                }
                spine.push(node);
                node = p.input.as_ref();
            }
            LogicalPlan::Filter(f) => {
                if boundary.is_some() {
                    filters.push((spine.len(), f.predicate.clone()));
                }
                spine.push(node);
                node = f.input.as_ref();
            }
            LogicalPlan::Limit(limit) => {
                if boundary.is_some() {
                    return Err(fail());
                }
                if boundary.is_none() {
                    boundary = Some(spine.len());
                    match (limit.get_skip_type(), limit.get_fetch_type()) {
                        (Ok(SkipType::Literal(skip)), Ok(FetchType::Literal(Some(fetch)))) => {
                            k = skip
                                .checked_add(fetch)
                                .filter(|n| *n <= MAX_BOUND)
                                .map(|n| n.max(1));
                        }
                        _ => boundary_invalid = true,
                    }
                }
                spine.push(node);
                node = limit.input.as_ref();
            }
            LogicalPlan::Sort(sort) => {
                if sort.expr.len() != 1 || !sort.expr[0].asc || sort.expr[0].nulls_first {
                    bad_sort = true;
                }
                if sort.fetch.is_some() && boundary.is_none() {
                    boundary = Some(spine.len());
                    k = sort.fetch.filter(|n| *n <= MAX_BOUND).map(|n| n.max(1));
                }
                if sort_index.is_none() {
                    sort_index = Some(spine.len());
                }
                sort_count += 1;
                spine.push(node);
                node = sort.input.as_ref();
            }
            LogicalPlan::TableScan(scan) => {
                let Some(table) = ann_table(node) else {
                    // An ordinary scan inside this scope: nothing to validate or
                    // rewrite. No container was crossed, so the plan is untouched.
                    return Ok(plan);
                };
                spine.push(node);
                if boundary_invalid {
                    return Err(fail());
                }
                let (Some(_), Some(k)) = (boundary, k) else {
                    return Err(fail());
                };
                if sort_count != 1 || bad_sort || computed_projection {
                    return Err(fail());
                }
                // A bound is expressed by LIMIT/Sort.fetch, never pushed into the
                // table scan itself. Treat a scan-level fetch as tampering.
                if scan.fetch.is_some() {
                    return Err(fail());
                }
                let Some(sort_index) = sort_index else {
                    return Err(fail());
                };
                if sort_index < boundary.unwrap() {
                    return Err(fail());
                }
                let LogicalPlan::Sort(sort) = spine[sort_index] else {
                    return Err(fail());
                };
                let mut order = sort.expr[0].expr.clone();
                // Order and prefilter expressions are evaluated below the sort;
                // resolve them through column-only projections down to the scan.
                for below in &spine[sort_index + 1..] {
                    if let LogicalPlan::Projection(p) = below {
                        order = super::vector_optimizer::through_projection(order, p)?;
                    }
                }
                let mut mapped = Vec::with_capacity(filters.len());
                for (index, predicate) in filters {
                    let mut predicate = predicate;
                    for below in &spine[index + 1..] {
                        if let LogicalPlan::Projection(p) = below {
                            predicate = super::vector_optimizer::through_projection(predicate, p)?;
                        }
                    }
                    mapped.push(predicate);
                }
                mapped.extend(scan.filters.iter().cloned());
                let Expr::Column(column) = &order else {
                    return Err(fail());
                };
                if column.name != "_distance"
                    || scan.projected_schema.index_of_column(column).is_err()
                {
                    return Err(fail());
                }
                let predicate = mapped
                    .into_iter()
                    .reduce(Expr::and)
                    .map(|e| {
                        e.transform_up(|e| {
                            if let Expr::Column(mut c) = e {
                                scan.projected_schema.index_of_column(&c)?;
                                c.relation = None;
                                Ok(datafusion::common::tree_node::Transformed::yes(
                                    Expr::Column(c),
                                ))
                            } else {
                                Ok(datafusion::common::tree_node::Transformed::no(e))
                            }
                        })
                        .map(|t| t.data)
                    })
                    .transpose()?;
                if let Some(p) = &predicate {
                    validate_filter(p, table.source_schema())?;
                }
                if let Some(bound_k) = table.native_bound() {
                    // Preserve the already-pinned candidate source, but never
                    // let a wire plan claim a larger SQL bound or change the
                    // predicate that was fused into it.
                    if k > bound_k
                        || canonical(predicate.clone(), table.source_schema(), config)?
                            != canonical(table.filter_expr()?, table.source_schema(), config)?
                    {
                        return Err(fail());
                    }
                    return Ok(plan);
                }
                let bound = table.fuse_native_top_k(k, predicate)?;
                let source = provider_as_source(Arc::new(LanceProvider::vector(bound)));
                let mut scan = scan.clone();
                scan.source = source;
                return rebuild_spine(&spine[..spine.len() - 1], LogicalPlan::TableScan(scan));
            }
            other => {
                // A container ends this scope: recurse into each input as its own
                // scope, then keep the outer linear nodes exactly as planned.
                let inputs = other
                    .inputs()
                    .into_iter()
                    .cloned()
                    .map(|p| analyze_scope(p, config))
                    .collect::<Result<Vec<_>>>()?;
                let rebuilt = other.with_new_exprs(other.expressions(), inputs)?;
                return rebuild_spine(&spine, rebuilt);
            }
        }
    }
}

impl AnalyzerRule for SearchBoundaryAnalyzer {
    fn name(&self) -> &str {
        "lance_sql_bounded_ann"
    }
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        analyze_scope(plan, config)
    }
}
