//! Opt-in integration verification. Uses a fresh, unregistered S3 prefix only.
//! See README for the credential-safe invocation; never uses the live journal.
use super::fencing_tests::{fixture_at, worker, Boundary};
use crate::{recovery::fence_with_handler, WriteIntent, WriteResolution};
use futures::FutureExt;
use lance_sdk::{
    dataset::builder::DatasetBuilder,
    io::{ObjectStore, ObjectStoreParams, ObjectStoreRegistry, StorageOptionsAccessor},
};
use lance_table::io::commit::ConditionalPutCommitHandler;
use std::{path::Path, sync::Arc};

async fn latest(intent: &WriteIntent) -> (u64, usize) {
    let ds = DatasetBuilder::from_uri(&intent.uri)
        .with_storage_options(crate::storage_options())
        .load()
        .await
        .unwrap();
    (ds.version_id(), ds.count_rows(None).await.unwrap())
}

// A valid pending journal image emulates loss after intent fsync, before result
// fsync. The real frontend CLI reads and updates it in a NEW process each time.
pub(crate) fn pending_journal(dir: &Path, root: &str, intent: &WriteIntent) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let ledger = serde_json::json!({
        "format": 1, "root": root, "operations": {
            id.clone(): {
                "id": id, "key": ["erica", "public", "isolated_fence_test"],
                "sql": "INSERT INTO isolated_fence_test VALUES (2)",
                "intent": intent, "state": "pending", "rows": null
            }
        }
    });
    let path = dir.join("operations.json");
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .unwrap();
    }
    file.write_all(serde_json::to_string(&ledger).unwrap().as_bytes())
        .unwrap();
    file.sync_all().unwrap();
    std::fs::File::open(dir).unwrap().sync_all().unwrap();
    id
}
pub(crate) async fn recover_cli(dir: &Path, root: &str, id: &str, state: &str, rows: Option<u64>) {
    let bin =
        std::env::var("ERICA_FRONTEND_BIN").expect("Set ERICA_FRONTEND_BIN to built frontend");
    let journal_path = dir.join("operations.json");
    let dir = dir.to_owned();
    let root = root.to_owned();
    let operation_id = id.to_owned();
    let id = id.to_owned();
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(bin)
            .args([
                "--catalog-root",
                &root,
                "--state-dir",
                dir.to_str().unwrap(),
                "--recover-write",
                &id,
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        output.status.success(),
        "offline CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let ledger: serde_json::Value =
        serde_json::from_slice(&std::fs::read(journal_path).unwrap()).unwrap();
    let operation = &ledger["operations"][&operation_id];
    assert_eq!(operation["state"].as_str(), Some(state));
    assert_eq!(operation["rows"], serde_json::json!(rows));
    assert!(String::from_utf8_lossy(&output.stdout).contains(state));
}

async fn delete_fixture(
    uri: &str,
) -> (
    Arc<lance_sdk::Dataset>,
    lance_table::transaction::Transaction,
    WriteIntent,
) {
    let (ds, append, intent) = fixture_at(uri).await;
    let mut delete = lance_sdk::dataset::write::DeleteBuilder::from_expr(
        ds.clone(),
        datafusion::prelude::col("id").eq(datafusion::prelude::lit(1i64)),
    )
    .execute_uncommitted()
    .await
    .unwrap();
    assert_eq!(delete.num_deleted_rows, 1);
    delete.transaction.transaction_properties = append.transaction_properties;
    (ds, delete.transaction, intent)
}

async fn cases(root: &str) {
    // The old worker has passed FixedVersionCommit's version guard and is
    // paused immediately before the actual S3 conditional manifest creation.
    let (_, tx, intent) = fixture_at(&format!("{root}/fence_wins.lance")).await;
    let ds = Arc::new(
        DatasetBuilder::from_uri(&intent.uri)
            .with_version(1)
            .with_storage_options(crate::storage_options())
            .load()
            .await
            .unwrap(),
    );
    let boundary = Boundary::with_inner(false, Arc::new(ConditionalPutCommitHandler));
    let old_worker = tokio::spawn(worker(ds, tx, boundary.clone()));
    boundary.arrived.acquire().await.unwrap().forget();
    assert_eq!(
        crate::fence_write(&intent).await.unwrap(),
        WriteResolution::Fenced
    );
    boundary.release.add_permits(1);
    assert!(old_worker.await.unwrap().is_err());
    assert_eq!(latest(&intent).await, (2, 1));
    assert_eq!(
        crate::fence_write(&intent).await.unwrap(),
        WriteResolution::Fenced
    );
    assert_eq!(latest(&intent).await, (2, 1));
    println!("MINIO_FENCE_PASS fence_wins: stale worker rejected; v2 rows=1; repeated recovery unchanged");

    let (ds, tx, intent) = fixture_at(&format!("{root}/worker_wins.lance")).await;
    let boundary = Boundary::with_inner(false, Arc::new(ConditionalPutCommitHandler));
    let fence = {
        let intent = intent.clone();
        let boundary = boundary.clone();
        tokio::spawn(async move { fence_with_handler(&intent, Some(boundary)).await })
    };
    boundary.arrived.acquire().await.unwrap().forget();
    worker(ds, tx, Arc::new(ConditionalPutCommitHandler))
        .await
        .unwrap();
    boundary.release.add_permits(1);
    assert_eq!(fence.await.unwrap().unwrap(), WriteResolution::Committed(1));
    assert_eq!(latest(&intent).await, (2, 2));
    println!("MINIO_FENCE_PASS worker_wins: original commit recognized; v2 rows=2");

    let (_ds, _tx, intent) = fixture_at(&format!("{root}/lost_fence_reply.lance")).await;
    let journal = tempfile::tempdir().unwrap();
    let id = pending_journal(journal.path(), root, &intent);
    let boundary = Boundary::with_inner(true, Arc::new(ConditionalPutCommitHandler));
    boundary.release.add_permits(1);
    assert_eq!(
        fence_with_handler(&intent, Some(boundary)).await.unwrap(),
        WriteResolution::Fenced
    );
    assert_eq!(latest(&intent).await, (2, 1));
    // Lost acknowledgement + no terminal journal fsync; new CLI must recover it.
    recover_cli(journal.path(), root, &id, "fenced", None).await;
    recover_cli(journal.path(), root, &id, "fenced", None).await;
    assert_eq!(latest(&intent).await, (2, 1));
    println!("MINIO_FENCE_PASS lost_fence_reply_and_restart: fence recovered from pending journal in fresh CLI processes");

    let (ds, tx, intent) = fixture_at(&format!("{root}/lost_worker_reply.lance")).await;
    let journal = tempfile::tempdir().unwrap();
    let id = pending_journal(journal.path(), root, &intent);
    let boundary = Boundary::with_inner(true, Arc::new(ConditionalPutCommitHandler));
    boundary.release.add_permits(1);
    assert!(
        worker(ds, tx, boundary).await.is_err(),
        "handler conservatively propagates lost reply"
    );
    assert_eq!(
        crate::resolve_write(&intent).await.unwrap(),
        WriteResolution::Committed(1)
    );
    recover_cli(journal.path(), root, &id, "committed", Some(1)).await;
    assert_eq!(latest(&intent).await, (2, 2));
    println!("MINIO_FENCE_PASS lost_worker_reply_and_restart: committed count recovered without resubmitting SQL");

    let (ds, tx, intent) = fixture_at(&format!("{root}/offline_cli_fence.lance")).await;
    let journal = tempfile::tempdir().unwrap();
    let id = pending_journal(journal.path(), root, &intent);
    recover_cli(journal.path(), root, &id, "fenced", None).await;
    assert!(worker(ds, tx, Arc::new(ConditionalPutCommitHandler))
        .await
        .is_err());
    assert_eq!(latest(&intent).await, (2, 1));
    println!("MINIO_FENCE_PASS offline_cli_fence: fresh recovery process fences pending write; old worker rejected");

    let (ds, tx, intent) = delete_fixture(&format!("{root}/delete_fence_wins.lance")).await;
    let boundary = Boundary::with_inner(false, Arc::new(ConditionalPutCommitHandler));
    let old_worker = tokio::spawn(worker(ds, tx, boundary.clone()));
    boundary.arrived.acquire().await.unwrap().forget();
    assert_eq!(
        crate::fence_write(&intent).await.unwrap(),
        WriteResolution::Fenced
    );
    boundary.release.add_permits(1);
    assert!(old_worker.await.unwrap().is_err());
    assert_eq!(latest(&intent).await, (2, 1));
    println!("MINIO_FENCE_PASS delete_fence_wins: stale DELETE rejected; original row preserved");

    let (ds, tx, intent) = delete_fixture(&format!("{root}/delete_worker_wins.lance")).await;
    let boundary = Boundary::with_inner(false, Arc::new(ConditionalPutCommitHandler));
    let fence = {
        let intent = intent.clone();
        let boundary = boundary.clone();
        tokio::spawn(async move { fence_with_handler(&intent, Some(boundary)).await })
    };
    boundary.arrived.acquire().await.unwrap().forget();
    worker(ds, tx, Arc::new(ConditionalPutCommitHandler))
        .await
        .unwrap();
    boundary.release.add_permits(1);
    assert_eq!(fence.await.unwrap().unwrap(), WriteResolution::Committed(1));
    assert_eq!(latest(&intent).await, (2, 0));
    println!("MINIO_FENCE_PASS delete_worker_wins: DELETE commit recognized; rows=0");

    let (ds, tx, intent) = fixture_at(&format!("{root}/never_published.lance")).await;
    let boundary = Arc::new(Boundary {
        arrived: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(1),
        lost_reply: false,
        never_publish: true,
        inner: Arc::new(ConditionalPutCommitHandler),
    });
    assert!(fence_with_handler(&intent, Some(boundary)).await.is_err());
    assert_eq!(
        crate::resolve_write(&intent).await.unwrap(),
        WriteResolution::Unresolved
    );
    assert_eq!(latest(&intent).await, (1, 1));
    worker(ds, tx, Arc::new(ConditionalPutCommitHandler))
        .await
        .unwrap();
    assert_eq!(
        crate::resolve_write(&intent).await.unwrap(),
        WriteResolution::Committed(1)
    );
    println!("MINIO_FENCE_PASS never_published: failure does not claim fence; old worker can still commit");
}

#[tokio::test]
#[ignore = "Requires explicit MinIO test root, storage credentials and built frontend; creates/deletes a unique prefix"]
async fn minio_fixed_slot_fencing() {
    let base = std::env::var("ERICA_MINIO_TEST_ROOT")
        .expect("Set ERICA_MINIO_TEST_ROOT, e.g. s3://your-test-bucket/fencing-verification");
    assert!(base.starts_with("s3://") && !base.contains(['?', '#', '@']));
    let root = format!(
        "{}/run-{}",
        base.trim_end_matches('/'),
        uuid::Uuid::new_v4()
    );
    println!("MINIO_FENCE_ROOT {root}");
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
    // Catch panics so only our random test prefix is cleaned even on assertion
    // failure. A bounded timeout also prevents a broken boundary gate hanging CI.
    let result = std::panic::AssertUnwindSafe(tokio::time::timeout(
        std::time::Duration::from_secs(300),
        cases(&root),
    ))
    .catch_unwind()
    .await;
    store.remove_dir_all(prefix.clone()).await.unwrap();
    use futures::TryStreamExt;
    assert!(store
        .inner
        .list(Some(&prefix))
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .is_empty());
    println!("MINIO_FENCE_CLEANUP verified empty: {root}");
    match result {
        Ok(result) => result.expect("MinIO fencing test timed out"),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}
