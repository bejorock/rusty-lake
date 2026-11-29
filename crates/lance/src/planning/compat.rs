//! Compatibility for DataFusion-proto 54's ambiguous empty memory projection.
//!
//! Its repeated `projection` field encodes both None and Some([]) as empty. A
//! scheduler-side final optimizer rule makes the latter unambiguous by storing
//! zero-column batches with explicit row counts and no projection instead.
use std::sync::Arc;

use datafusion::{
    arrow::record_batch::{RecordBatch, RecordBatchOptions},
    common::{
        config::ConfigOptions,
        tree_node::{Transformed, TreeNode},
        Result,
    },
    physical_optimizer::PhysicalOptimizerRule,
    physical_plan::ExecutionPlan,
};
use datafusion_datasource::{
    memory::MemorySourceConfig,
    source::{DataSource, DataSourceExec},
};

#[derive(Debug)]
pub struct SerializableMemoryProjection;

impl PhysicalOptimizerRule for SerializableMemoryProjection {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(exec) = plan.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(source) = exec.data_source().downcast_ref::<MemorySourceConfig>() else {
                return Ok(Transformed::no(plan));
            };
            if source.projection().as_deref() != Some(&[]) {
                return Ok(Transformed::no(plan));
            }
            let schema = plan.schema();
            let partitions = source
                .partitions()
                .iter()
                .map(|partition| {
                    partition
                        .iter()
                        .map(|batch| {
                            RecordBatch::try_new_with_options(
                                Arc::clone(&schema),
                                vec![],
                                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
                            )
                        })
                        .collect::<std::result::Result<Vec<_>, _>>()
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let replacement = MemorySourceConfig::try_new(&partitions, schema, None)?
                .with_limit(source.fetch())
                .with_show_sizes(source.show_sizes())
                .try_with_sort_information(source.sort_information().to_vec())?;
            Ok(Transformed::yes(
                Arc::new(exec.clone().with_data_source(Arc::new(replacement)))
                    as Arc<dyn ExecutionPlan>,
            ))
        })
        .map(|result| result.data)
    }

    fn name(&self) -> &str {
        "serializable_memory_projection"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

/// Keep Ballista's default functions/runtime, appending compatibility after its
/// normal physical rules, before the scheduler serializes distributed stages.
pub fn scheduler_session_state(
    config: datafusion::prelude::SessionConfig,
) -> Result<datafusion::execution::SessionState> {
    let state = ballista_core::utils::default_session_builder(config)?;
    Ok(datafusion::execution::SessionStateBuilder::from(state)
        .with_optimizer_rule(Arc::new(super::not_in::NullAwareAntiJoin))
        .with_optimizer_rule(Arc::new(crate::ExactVectorTopK))
        .with_analyzer_rule(Arc::new(crate::ann_planner::SearchBoundaryAnalyzer))
        .with_physical_optimizer_rule(Arc::new(SerializableMemoryProjection))
        .with_physical_optimizer_rule(Arc::new(super::window_order::SerializableWindowOrdering))
        .build())
}
