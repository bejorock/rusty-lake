use std::sync::Arc;

use datafusion::{
    arrow::{
        array::Int32Array,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    common::config::ConfigOptions,
    physical_optimizer::PhysicalOptimizerRule,
    physical_plan::{collect, ExecutionPlan},
    prelude::SessionContext,
};
use datafusion_datasource::{memory::MemorySourceConfig, source::DataSourceExec};

#[tokio::test]
async fn empty_memory_projection_preserves_partitions_batches_and_fetch() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = |values: Vec<i32>| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(values))],
        )
        .unwrap()
    };
    let partitions = vec![
        vec![batch(vec![1, 2]), batch(vec![]), batch(vec![3, 4])],
        vec![batch(vec![5, 6, 7])],
        vec![],
    ];
    let ctx = SessionContext::new();
    for fetch in [None, Some(0), Some(1), Some(3)] {
        let source = MemorySourceConfig::try_new(&partitions, Arc::clone(&schema), Some(vec![]))
            .unwrap()
            .with_limit(fetch)
            .with_show_sizes(false);
        let original: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(source);
        let expected = collect(Arc::clone(&original), ctx.task_ctx())
            .await
            .unwrap();
        let normalized = lance::SerializableMemoryProjection
            .optimize(Arc::clone(&original), &ConfigOptions::default())
            .unwrap();
        assert_eq!(original.schema(), normalized.schema());
        assert_eq!(normalized.properties().partitioning.partition_count(), 3);
        let exec = normalized.downcast_ref::<DataSourceExec>().unwrap();
        let memory = exec
            .data_source()
            .downcast_ref::<MemorySourceConfig>()
            .unwrap();
        assert_eq!(memory.projection(), &None);
        assert!(!memory.show_sizes());
        assert_eq!(
            memory.partitions().iter().map(Vec::len).collect::<Vec<_>>(),
            vec![3, 1, 0]
        );
        let bytes = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
            normalized,
            lance::physical_codec().as_ref(),
        )
        .unwrap();
        let decoded = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
            &bytes,
            &ctx.task_ctx(),
            lance::physical_codec().as_ref(),
        )
        .unwrap();
        let actual = collect(decoded, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            actual.iter().map(|b| b.num_rows()).sum::<usize>(),
            expected.iter().map(|b| b.num_rows()).sum::<usize>()
        );
        assert!(actual.iter().all(|b| b.num_columns() == 0));
    }
}

#[test]
fn nonempty_memory_projection_is_not_rewritten() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .unwrap();
    for projection in [None, Some(vec![0])] {
        let original: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
            MemorySourceConfig::try_new(&[vec![batch.clone()]], Arc::clone(&schema), projection)
                .unwrap(),
        );
        let result = lance::SerializableMemoryProjection
            .optimize(Arc::clone(&original), &ConfigOptions::default())
            .unwrap();
        assert!(Arc::ptr_eq(&result, &original));
    }
}
