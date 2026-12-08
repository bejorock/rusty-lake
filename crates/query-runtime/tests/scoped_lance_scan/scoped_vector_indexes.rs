use super::*;

#[tokio::test]
async fn scoped_vector_indexes_are_pinned_and_require_worker_read_binding() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("points");
    let uri = path.to_str().unwrap();
    let batch = vector_batch([1, 2]);
    let reader = || RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
    let mut indexed = lance_sdk::Dataset::write(reader(), uri, None)
        .await
        .unwrap();
    indexed
        .create_index_builder(
            &["v"],
            IndexType::Vector,
            &VectorIndexParams::ivf_flat(1, "l2".try_into().unwrap()),
        )
        .name("v_idx".into())
        .await
        .unwrap();
    let latest = lance_sdk::Dataset::write(
        reader(),
        uri,
        Some(WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let ctx = SessionContext::new();
    let unbound = Arc::new(lance::LanceTable::from_open_dataset(&indexed).unwrap());
    lance::register_scoped_vector_indexes(&ctx, vec![("erica.public.points".into(), unbound)]);
    assert!(ctx
        .sql("SELECT * FROM vector_indexes('points')")
        .await
        .is_err());
    let task = ctx.task_ctx();
    let scoped = lance::physical_codec_for_executor(
        None,
        Some(Arc::new(FixtureScopes([
            ("allowed".into(), uri.into()),
            (
                "other".into(),
                root.path().join("other").to_str().unwrap().into(),
            ),
        ]))),
    );
    let stock = lance::physical_codec();
    for (dataset, scope, expected) in [
        (&indexed, "allowed", [indexed.version_id(), 2, 0, 1, 0]),
        (&latest, "allowed", [latest.version_id(), 2, 2, 1, 1]),
        (&latest, "other", [0; 5]),
    ] {
        let table = lance::LanceTable::from_open_dataset(dataset)
            .unwrap()
            .with_scan_storage_scope(scope)
            .unwrap();
        lance::register_scoped_vector_indexes(
            &ctx,
            vec![("erica.public.points".into(), Arc::new(table))],
        );
        let plan = ctx.sql("SELECT table_version,indexed_rows,unindexed_rows,indexed_fragments,unindexed_fragments FROM vector_indexes('points')").await.unwrap().create_physical_plan().await.unwrap();
        let bytes = physical_plan_to_bytes_with_extension_codec(plan, stock.as_ref()).unwrap();
        for codec in [&stock, &scoped] {
            let decoded =
                physical_plan_from_bytes_with_extension_codec(&bytes, &task, codec.as_ref())
                    .unwrap();
            let result = collect(decoded, task.clone()).await;
            if Arc::ptr_eq(codec, &stock) || scope == "other" {
                let error =
                    result.expect_err("scoped inspection must not fall back to ambient storage");
                assert!(
                    error.to_string().contains("Lance scan storage denied"),
                    "{error}"
                );
            } else {
                let batches = result.unwrap();
                let batch = batches.iter().find(|batch| batch.num_rows() == 1).unwrap();
                assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
                for (column, expected) in batch.columns().iter().zip(expected) {
                    assert_eq!(
                        column
                            .as_any()
                            .downcast_ref::<UInt64Array>()
                            .unwrap()
                            .value(0),
                        expected
                    );
                }
            }
        }
    }
}
