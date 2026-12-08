//! Actual native index operations raced at manifest publication, with codec replay.
use super::*;
use crate::{fencing_tests::Boundary, recovery::fence_with_handler, WriteIntent, WriteResolution};
use datafusion::{datasource::source_as_provider, logical_expr::LogicalPlan};
use lance_table::io::commit::RenameCommitHandler;

#[path = "scoped_maintenance_tests.rs"]
mod scoped_maintenance_tests;

async fn fixture(action: &str) -> (tempfile::TempDir, FtsTable, WriteIntent) {
    let dir = tempfile::tempdir().unwrap();
    let (table, intent) = fixture_at(action, dir.path().join("docs.lance").to_str().unwrap()).await;
    (dir, table, intent)
}
async fn fixture_at(action: &str, uri: &str) -> (FtsTable, WriteIntent) {
    use datafusion::arrow::{array::StringArray, record_batch::RecordBatchIterator};
    let vector = action.starts_with("vector_");
    let action = action.strip_prefix("vector_").unwrap_or(action);
    let schema = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec![
            "rust search",
            "lance search",
        ]))],
    )
    .unwrap();
    let mut ds = lance_sdk::Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema),
        uri,
        Some(lance_sdk::dataset::WriteParams {
            store_params: Some(lance_sdk::io::ObjectStoreParams {
                storage_options_accessor: Some(Arc::new(
                    lance_sdk::io::StorageOptionsAccessor::with_static_options(
                        crate::storage_options(),
                    ),
                )),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    if vector {
        use datafusion::arrow::array::{ArrayRef, FixedSizeListArray};
        let s = Arc::new(Schema::new(vec![Field::new(
            "v",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
            true,
        )]));
        let values = Arc::new(FixedSizeListArray::from_iter_primitive::<
            datafusion::arrow::datatypes::Float32Type,
            _,
            _,
        >(
            [
                Some(vec![Some(1.0), Some(0.0)]),
                Some(vec![Some(0.0), Some(1.0)]),
            ],
            2,
        )) as ArrayRef;
        let batch = RecordBatch::try_new(s.clone(), vec![values]).unwrap();
        ds = lance_sdk::Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)].into_iter(), s),
            uri,
            Some(lance_sdk::dataset::WriteParams {
                mode: lance_sdk::dataset::WriteMode::Overwrite,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    }
    if action != "create" && vector {
        ds.create_index(
            &["v"],
            IndexType::Vector,
            Some("idx".into()),
            &lance_sdk::index::vector::VectorIndexParams::ivf_flat(1, "l2".try_into().unwrap()),
            false,
        )
        .await
        .unwrap();
    }
    if !matches!(action, "create" | "compact" | "compact_noop" | "rewrite") && !vector {
        ds.create_index(
            &["body"],
            IndexType::Inverted,
            Some("idx".into()),
            &InvertedIndexParams::default().with_position(true),
            false,
        )
        .await
        .unwrap();
    }
    if action == "optimize" {
        let schema = Arc::new(Schema::from(ds.schema()));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![if vector {
                Arc::new(
                    datafusion::arrow::array::FixedSizeListArray::from_iter_primitive::<
                        datafusion::arrow::datatypes::Float32Type,
                        _,
                        _,
                    >([Some(vec![Some(2.0), Some(0.0)])], 2),
                ) as Arc<dyn datafusion::arrow::array::Array>
            } else {
                Arc::new(StringArray::from(vec!["rust appended"]))
            }],
        )
        .unwrap();
        ds.append(
            RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema),
            None,
        )
        .await
        .unwrap();
    }
    if action == "compact" {
        let schema = Arc::new(Schema::from(ds.schema()));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["deleted"]))],
        )
        .unwrap();
        ds.append(RecordBatchIterator::new(vec![Ok(batch)], schema), None)
            .await
            .unwrap();
        ds.delete("body = 'deleted'").await.unwrap();
    }
    let provider = LanceTable::open(uri, None).await.unwrap();
    let table = match action {
        "compact" | "compact_noop" => FtsTable::compact(&provider, 1_000_000),
        "rewrite" => FtsTable::rewrite(&provider, "body".into(), 1_000_000),
        "create" if vector => {
            FtsTable::create_vector(&provider, "v".into(), "idx".into(), 1, "l2".into())
        }
        "create" => FtsTable::create(&provider, "body".into(), "idx".into()),
        "drop" if vector => FtsTable::drop_vector_index(&provider, "idx".into()),
        "drop" => FtsTable::drop_index(&provider, "idx".into()),
        _ if vector => FtsTable::optimize_vector_index(&provider, "idx".into()),
        _ => FtsTable::optimize(&provider, "idx".into()),
    }
    .unwrap();
    let ctx = SessionContext::new();
    let plan = ctx
        .read_table(Arc::new(table))
        .unwrap()
        .into_unoptimized_plan();
    let (plan, intent) = crate::prepare_write(plan).await.unwrap();
    let LogicalPlan::TableScan(scan) = plan else {
        panic!("scan")
    };
    let provider = source_as_provider(&scan.source).unwrap();
    // Exercise the exact custom logical and physical payloads sent through Ballista.
    let mut bytes = vec![];
    crate::logical_codec()
        .try_encode_table_provider(&scan.table_name, provider.clone(), &mut bytes)
        .unwrap();
    let provider = crate::logical_codec()
        .try_decode_table_provider(
            &bytes,
            &scan.table_name,
            provider.schema(),
            &TaskContext::default(),
        )
        .unwrap();
    let table = provider.downcast_ref::<FtsTable>().unwrap().clone();
    let physical = Arc::new(FtsExec::new(table, None).unwrap());
    bytes.clear();
    crate::physical_codec()
        .try_encode(physical, &mut bytes)
        .unwrap();
    let physical = crate::physical_codec()
        .try_decode(&bytes, &[], &TaskContext::default())
        .unwrap();
    let table = physical.downcast_ref::<FtsExec>().unwrap().table.clone();
    let intent = intent.unwrap();
    assert_eq!(table.snapshot.mutation_id, intent.mutation_id);
    assert!(table.snapshot.fixed_mutation_id);
    (table, intent)
}
async fn run(table: FtsTable, boundary: Option<Arc<Boundary>>) -> Result<()> {
    use futures::TryStreamExt;
    let stream = FtsExec::new(table, None)?.execute_with_handler(
        0,
        Arc::new(TaskContext::default()),
        boundary.map(|b| b as Arc<dyn lance_table::io::commit::CommitHandler>),
    )?;
    let batches: Vec<RecordBatch> = stream.try_collect().await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    Ok(())
}
fn new_boundary(lost: bool) -> Arc<Boundary> {
    Boundary::with_inner(lost, Arc::new(RenameCommitHandler))
}
async fn arrived(boundary: &Boundary) {
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        boundary.arrived.acquire(),
    )
    .await
    .unwrap()
    .unwrap()
    .forget();
}
async fn assert_effect(intent: &WriteIntent, action: &str, committed: bool) {
    let action = action.strip_prefix("vector_").unwrap_or(action);
    let ds = DatasetBuilder::from_uri(&intent.uri)
        .with_storage_options(crate::storage_options())
        .load()
        .await
        .unwrap();
    assert_eq!(ds.version_id(), intent.read_version + 1);
    assert_eq!(
        ds.count_rows(None).await.unwrap(),
        if action == "optimize" { 3 } else { 2 }
    );
    if matches!(action, "compact" | "compact_noop" | "rewrite") && committed {
        let mut wrong = intent.clone();
        wrong.kind = crate::WriteKind::Index;
        assert_eq!(
            crate::resolve_write(&wrong).await.unwrap(),
            WriteResolution::Unresolved
        );
    }
    if action == "compact" && committed {
        assert_eq!(ds.fragments().len(), 1);
        assert!(ds.fragments().iter().all(|f| f.deletion_file.is_none()));
    }
    let indices = ds.load_indices().await.unwrap();
    if action == "create" {
        assert_eq!(!indices.is_empty(), committed);
    }
    if action == "drop" {
        assert_eq!(indices.is_empty(), committed);
    }
    if action == "optimize" && committed {
        let covered = indices
            .iter()
            .flat_map(|i| i.fragment_bitmap.as_ref().unwrap().iter())
            .collect::<BTreeSet<_>>();
        assert_eq!(covered.len(), ds.fragments().len());
    }
}
#[tokio::test]
async fn index_fence_wins_after_worker_passes_guard_and_stale_codec_replay_cannot_commit() {
    for action in [
        "compact",
        "compact_noop",
        "rewrite",
        "create",
        "drop",
        "optimize",
        "noop",
        "vector_create",
        "vector_drop",
        "vector_optimize",
        "vector_noop",
    ] {
        let (_dir, table, intent) = fixture(action).await;
        let boundary = new_boundary(false);
        let worker = tokio::spawn(run(table.clone(), Some(boundary.clone())));
        arrived(&boundary).await;
        assert_eq!(
            crate::fence_write(&intent).await.unwrap(),
            WriteResolution::Fenced
        );
        boundary.release.add_permits(1);
        assert!(worker.await.unwrap().is_err());
        assert!(run(table, None).await.is_err());
        assert_effect(&intent, action, false).await;
        assert_eq!(
            crate::fence_write(&intent).await.unwrap(),
            WriteResolution::Fenced
        );
    }
}
#[tokio::test]
async fn index_worker_wins_while_fence_waits_and_replay_returns_zero_without_new_commit() {
    for action in [
        "compact",
        "compact_noop",
        "rewrite",
        "create",
        "drop",
        "optimize",
        "noop",
        "vector_create",
        "vector_drop",
        "vector_optimize",
        "vector_noop",
    ] {
        let (_dir, table, intent) = fixture(action).await;
        let boundary = new_boundary(false);
        let recovery = {
            let intent = intent.clone();
            let boundary = boundary.clone();
            tokio::spawn(async move { fence_with_handler(&intent, Some(boundary)).await })
        };
        arrived(&boundary).await;
        run(table.clone(), None).await.unwrap();
        boundary.release.add_permits(1);
        assert_eq!(
            recovery.await.unwrap().unwrap(),
            WriteResolution::Committed(0)
        );
        run(table, None).await.unwrap();
        assert_effect(&intent, action, true).await;
    }
}
#[tokio::test]
async fn lost_index_or_fence_reply_is_resolved_from_transaction_properties() {
    for action in [
        "compact",
        "compact_noop",
        "rewrite",
        "create",
        "drop",
        "optimize",
        "noop",
        "vector_create",
        "vector_drop",
        "vector_optimize",
        "vector_noop",
    ] {
        let (_dir, table, intent) = fixture(action).await;
        let boundary = new_boundary(true);
        boundary.release.add_permits(1);
        let _ = run(table.clone(), Some(boundary)).await; // Wrapper may deliberately propagate the injected error.
        assert_eq!(
            crate::resolve_write(&intent).await.unwrap(),
            WriteResolution::Committed(0)
        );
        run(table, None).await.unwrap();
        assert_effect(&intent, action, true).await;

        let (_dir, table, intent) = fixture(action).await;
        let boundary = new_boundary(true);
        boundary.release.add_permits(1);
        assert_eq!(
            fence_with_handler(&intent, Some(boundary)).await.unwrap(),
            WriteResolution::Fenced
        );
        assert!(run(table, None).await.is_err());
        assert_effect(&intent, action, false).await;
    }
}
#[tokio::test]
async fn native_index_writes_are_positive_evidence_only_and_read_queries_have_no_intent() {
    let (_dir, table, intent) = fixture("create").await;
    let ctx = SessionContext::new();
    let provider = LanceTable::open(&intent.uri, None).await.unwrap();
    let read = FtsTable::new(provider.snapshot, Operation::List).unwrap();
    let (_, read_intent) = crate::prepare_write(
        ctx.read_table(Arc::new(read))
            .unwrap()
            .into_unoptimized_plan(),
    )
    .await
    .unwrap();
    assert!(read_intent.is_none());
    run(table.clone(), None).await.unwrap();
    let mut wrong_kind = intent.clone();
    wrong_kind.kind = crate::WriteKind::Dml;
    assert_eq!(
        crate::resolve_write(&wrong_kind).await.unwrap(),
        WriteResolution::Unresolved
    );
    let mut legacy = intent.clone();
    legacy.mutation_id.clear();
    legacy.kind = crate::WriteKind::Dml;
    assert_eq!(
        crate::resolve_write(&legacy).await.unwrap(),
        WriteResolution::Unresolved
    );
    assert!(crate::fence_write(&legacy).await.is_err());
    let mut foreign = intent.clone();
    foreign.mutation_id = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        crate::fence_write(&foreign).await.unwrap(),
        WriteResolution::Unresolved
    );
    let mut replaced = intent.clone();
    replaced.creation_transaction = uuid::Uuid::new_v4().to_string();
    assert!(crate::fence_write(&replaced).await.is_err());
    // Physical codec payload still replays the same operation after later commits.
    let fresh = LanceTable::open(&intent.uri, None).await.unwrap();
    run(FtsTable::drop_index(&fresh, "idx".into()).unwrap(), None)
        .await
        .unwrap();
    run(table, None).await.unwrap();
    assert_eq!(
        lance_sdk::Dataset::open(&intent.uri)
            .await
            .unwrap()
            .version_id(),
        intent.read_version + 2
    );
}

#[tokio::test]
async fn unpublished_index_fence_never_claims_revocation_and_replacement_is_rejected() {
    for action in [
        "create",
        "drop",
        "optimize",
        "noop",
        "compact",
        "compact_noop",
        "rewrite",
    ] {
        let (_dir, table, intent) = fixture(action).await;
        let boundary = Arc::new(Boundary {
            arrived: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(1),
            lost_reply: false,
            never_publish: true,
            inner: Arc::new(RenameCommitHandler),
        });
        assert!(fence_with_handler(&intent, Some(boundary)).await.is_err());
        assert_eq!(
            crate::resolve_write(&intent).await.unwrap(),
            WriteResolution::Unresolved
        );
        run(table, None).await.unwrap();
        assert_eq!(
            crate::resolve_write(&intent).await.unwrap(),
            WriteResolution::Committed(0)
        );
    }
    let (_dir, table, intent) = fixture("create").await;
    std::fs::remove_dir_all(&intent.uri).unwrap();
    use datafusion::arrow::record_batch::RecordBatchIterator;
    let schema = Arc::new(table.snapshot.schema.clone());
    lance_sdk::Dataset::write(
        RecordBatchIterator::new(std::iter::empty(), schema),
        &intent.uri,
        None,
    )
    .await
    .unwrap();
    assert!(
        run(table, None).await.is_err(),
        "stale serialized index plan must not touch replacement"
    );
    assert_eq!(
        lance_sdk::Dataset::open(&intent.uri)
            .await
            .unwrap()
            .version_id(),
        1
    );
    assert_eq!(
        crate::resolve_write(&intent).await.unwrap(),
        WriteResolution::Unresolved
    );
    assert!(crate::fence_write(&intent).await.is_err());
}

#[tokio::test]
#[ignore = "Requires explicit MinIO test root, storage environment and built frontend"]
async fn minio_index_recovery() {
    use crate::minio_fencing_tests::{pending_journal, recover_cli};
    use futures::{FutureExt, TryStreamExt};
    use lance_sdk::io::{
        ObjectStore, ObjectStoreParams, ObjectStoreRegistry, StorageOptionsAccessor,
    };
    use lance_table::io::commit::ConditionalPutCommitHandler;
    let base = std::env::var("ERICA_MINIO_TEST_ROOT").expect("explicit MinIO root required");
    assert!(base.starts_with("s3://") && !base.contains(['?', '#', '@']));
    let root = format!(
        "{}/index-run-{}",
        base.trim_end_matches('/'),
        uuid::Uuid::new_v4()
    );
    println!("MINIO_INDEX_ROOT {root}");
    let params = ObjectStoreParams {
        storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
            crate::storage_options(),
        ))),
        ..Default::default()
    };
    let (store, prefix) =
        ObjectStore::from_uri_and_params(Arc::new(ObjectStoreRegistry::default()), &root, &params)
            .await
            .unwrap();
    let cases = async {
        for action in ["create", "drop", "optimize", "noop"] {
            for scenario in [
                "fence_wins",
                "worker_wins",
                "lost_worker_reply",
                "lost_fence_reply",
                "never_published",
            ] {
                let (table, intent) =
                    fixture_at(action, &format!("{root}/{action}_{scenario}.lance")).await;
                let journal = tempfile::tempdir().unwrap();
                let id = pending_journal(journal.path(), &root, &intent);
                match scenario {
                    "fence_wins" => {
                        let gate =
                            Boundary::with_inner(false, Arc::new(ConditionalPutCommitHandler));
                        let worker = tokio::spawn(run(table.clone(), Some(gate.clone())));
                        arrived(&gate).await;
                        recover_cli(journal.path(), &root, &id, "fenced", None).await;
                        gate.release.add_permits(1);
                        assert!(worker.await.unwrap().is_err());
                        assert!(run(table, None).await.is_err());
                        assert_effect(&intent, action, false).await;
                    }
                    "worker_wins" => {
                        let gate =
                            Boundary::with_inner(false, Arc::new(ConditionalPutCommitHandler));
                        let fence = {
                            let intent = intent.clone();
                            let gate = gate.clone();
                            tokio::spawn(
                                async move { fence_with_handler(&intent, Some(gate)).await },
                            )
                        };
                        arrived(&gate).await;
                        run(table.clone(), None).await.unwrap();
                        gate.release.add_permits(1);
                        assert_eq!(fence.await.unwrap().unwrap(), WriteResolution::Committed(0));
                        recover_cli(journal.path(), &root, &id, "committed", Some(0)).await;
                        run(table, None).await.unwrap();
                        assert_effect(&intent, action, true).await;
                    }
                    "lost_worker_reply" => {
                        let gate =
                            Boundary::with_inner(true, Arc::new(ConditionalPutCommitHandler));
                        gate.release.add_permits(1);
                        let _ = run(table.clone(), Some(gate)).await;
                        recover_cli(journal.path(), &root, &id, "committed", Some(0)).await;
                        run(table, None).await.unwrap();
                        assert_effect(&intent, action, true).await;
                    }
                    "lost_fence_reply" => {
                        let gate =
                            Boundary::with_inner(true, Arc::new(ConditionalPutCommitHandler));
                        gate.release.add_permits(1);
                        assert_eq!(
                            fence_with_handler(&intent, Some(gate)).await.unwrap(),
                            WriteResolution::Fenced
                        );
                        recover_cli(journal.path(), &root, &id, "fenced", None).await;
                        recover_cli(journal.path(), &root, &id, "fenced", None).await;
                        assert!(run(table, None).await.is_err());
                        assert_effect(&intent, action, false).await;
                    }
                    _ => {
                        let gate = Arc::new(Boundary {
                            arrived: tokio::sync::Semaphore::new(0),
                            release: tokio::sync::Semaphore::new(1),
                            lost_reply: false,
                            never_publish: true,
                            inner: Arc::new(ConditionalPutCommitHandler),
                        });
                        assert!(fence_with_handler(&intent, Some(gate)).await.is_err());
                        assert_eq!(
                            crate::resolve_write(&intent).await.unwrap(),
                            WriteResolution::Unresolved
                        );
                        run(table, None).await.unwrap();
                        recover_cli(journal.path(), &root, &id, "committed", Some(0)).await;
                        assert_effect(&intent, action, true).await;
                    }
                }
                println!("MINIO_INDEX_PASS {action} {scenario}");
            }
        }
    };
    let result = std::panic::AssertUnwindSafe(tokio::time::timeout(
        std::time::Duration::from_secs(300),
        cases,
    ))
    .catch_unwind()
    .await;
    store.remove_dir_all(prefix.clone()).await.unwrap();
    assert!(store
        .inner
        .list(Some(&prefix))
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .is_empty());
    println!("MINIO_INDEX_CLEANUP verified empty: {root}");
    result.unwrap().unwrap();
}
