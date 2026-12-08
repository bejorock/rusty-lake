use std::{collections::HashMap, net::TcpListener, path::Path, sync::Arc, time::Duration};

use ballista::extension::{SessionConfigExt, SessionContextExt};
use datafusion::{
    arrow::{
        array::{FixedSizeListArray, Int64Array, StringArray, UInt64Array},
        datatypes::Float32Type,
        record_batch::{RecordBatch, RecordBatchIterator},
    },
    catalog::TableProvider,
    common::Result,
    execution::SessionStateBuilder,
    logical_expr::dml::InsertOp,
    physical_plan::collect,
    prelude::{SessionConfig, SessionContext},
};
use datafusion_proto::bytes::{
    physical_plan_from_bytes_with_extension_codec, physical_plan_to_bytes_with_extension_codec,
};
use lance_index::{scalar::InvertedIndexParams, IndexType};
use lance_sdk::{
    dataset::{builder::DatasetBuilder, WriteMode, WriteParams},
    index::{vector::VectorIndexParams, DatasetIndexExt},
    io::{ObjectStoreParams, StorageOptionsAccessor},
};
use object_store::{
    aws::{AwsCredential, AwsCredentialProvider},
    StaticCredentialProvider,
};
use query_runtime::{
    start_executor, start_scheduler, ExecutionExtensions, ExecutorProcessConfig, ScanStorage,
    ScanStorageResolver, SchedulerConfig,
};

#[path = "scoped_lance_scan/scoped_vector_indexes.rs"]
mod scoped_vector_indexes;

struct FixtureScopes([(String, String); 2]);

#[async_trait::async_trait]
impl ScanStorageResolver for FixtureScopes {
    async fn resolve(&self, scope: &str, dataset_uri: &str) -> Option<ScanStorage> {
        self.0
            .iter()
            .any(|(allowed_scope, uri)| allowed_scope == scope && uri == dataset_uri)
            .then_some(ScanStorage::Local)
    }
}

async fn fixture(path: &Path, value: i64) -> lance::LanceTable {
    let batch =
        RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![value])) as _)])
            .unwrap();
    let uri = path.to_str().unwrap();
    lance_sdk::Dataset::write(
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
        uri,
        None,
    )
    .await
    .unwrap();
    lance::LanceTable::open(uri, None).await.unwrap()
}

async fn remote_client(port: u16) -> SessionContext {
    let config = SessionConfig::new_with_ballista()
        .with_target_partitions(2)
        .with_ballista_logical_extension_codec(lance::logical_codec())
        .with_ballista_physical_extension_codec(lance::physical_codec());
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .build();
    SessionContext::remote_with_state(&format!("df://127.0.0.1:{port}"), state)
        .await
        .unwrap()
}

async fn client(
    port: u16,
    a: &lance::LanceTable,
    b: &lance::LanceTable,
    scope: Option<&str>,
) -> SessionContext {
    let ctx = remote_client(port).await;
    let tables: Vec<_> = [("source_a", a), ("source_b", b)]
        .into_iter()
        .map(|(name, table)| {
            let table = Arc::new(match scope {
                Some(scope) => table.clone().with_scan_storage_scope(scope).unwrap(),
                None => table.clone(),
            });
            ctx.register_table(name, table.clone()).unwrap();
            (format!("erica.public.{name}"), table)
        })
        .collect();
    lance::register_fts(&ctx, tables.clone());
    lance::register_vector(&ctx, tables);
    ctx
}

async fn scan(ctx: &SessionContext, sql: &str) -> Result<Vec<i64>> {
    let batches = tokio::time::timeout(Duration::from_secs(20), async {
        ctx.sql(sql).await?.collect().await
    })
    .await
    .unwrap_or_else(|_| panic!("distributed query did not complete: {sql}"))?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect())
}

async fn append(ctx: &SessionContext, sql: &str) -> Result<u64> {
    let batches = tokio::time::timeout(Duration::from_secs(20), async {
        ctx.sql(sql).await?.collect().await
    })
    .await
    .unwrap_or_else(|_| panic!("distributed append did not complete: {sql}"))?;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
    Ok(batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap()
        .value(0))
}

#[tokio::test]
async fn stock_worker_codec_never_falls_back_for_scoped_scans() {
    let root = tempfile::tempdir().unwrap();
    let table = fixture(&root.path().join("source"), 41)
        .await
        .with_scan_storage_scope("test-scope")
        .unwrap();
    let ctx = SessionContext::new();
    let scan = table.scan(&ctx.state(), None, &[], None).await.unwrap();
    let codec = lance::physical_codec();
    let mut bytes = Vec::new();
    codec.try_encode(scan, &mut bytes).unwrap();
    let task = ctx.task_ctx();
    let decoded = codec.try_decode(&bytes, &[], &task).unwrap();
    let error = collect(decoded, task)
        .await
        .expect_err("scoped scan fell back to stock storage");
    assert!(
        error.to_string().contains("Lance scan storage denied"),
        "{error}"
    );
}

#[tokio::test]
async fn stock_worker_codec_never_falls_back_for_scoped_appends() {
    let root = tempfile::tempdir().unwrap();
    let uri = root.path().join("source");
    let table = fixture(&uri, 41)
        .await
        .with_scan_storage_scope("test-scope")
        .unwrap();
    let ctx = SessionContext::new();
    let input = ctx
        .sql("SELECT CAST(42 AS BIGINT) AS value")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let append = table
        .insert_into(&ctx.state(), input.clone(), InsertOp::Append)
        .await
        .unwrap();
    let codec = lance::physical_codec();
    let mut bytes = Vec::new();
    codec.try_encode(append, &mut bytes).unwrap();
    let task = ctx.task_ctx();
    let decoded = codec.try_decode(&bytes, &[input], &task).unwrap();
    let error = collect(decoded, task)
        .await
        .expect_err("scoped append fell back to stock storage");
    assert!(
        error.to_string().contains("Lance append storage denied"),
        "{error}"
    );
    assert_eq!(
        lance::LanceTable::open(uri.to_str().unwrap(), None)
            .await
            .unwrap()
            .version(),
        1
    );
}

#[tokio::test]
async fn guarded_append_refuses_a_recreated_dataset_at_the_same_slot() {
    struct LocalAppend(String);

    #[async_trait::async_trait]
    impl ScanStorageResolver for LocalAppend {
        async fn resolve(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
            (scope == "test-scope" && uri == self.0).then_some(ScanStorage::Local)
        }
        async fn resolve_append(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
            self.resolve(scope, uri).await
        }
    }

    let temp = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(
            temp.path().to_str().unwrap(),
            "test-scope",
            Default::default(),
        )
        .await
        .unwrap(),
    );
    let batch = fts_batch([41, 42]);
    catalog.create_database("erica", false).await.unwrap();
    catalog
        .for_database("erica")
        .await
        .unwrap()
        .create_from_reader(
            "orders",
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            Default::default(),
        )
        .await
        .unwrap();
    let (table, intent) = catalog
        .scoped_snapshot()
        .await
        .unwrap()
        .prepare_append(&["erica", "public", "orders"].map(str::to_owned))
        .await
        .unwrap();
    let ctx = SessionContext::new();
    let input = ctx
        .sql("SELECT CAST(99 AS BIGINT) AS value, 'replacement' AS body")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let append = table
        .insert_into(&ctx.state(), input.clone(), InsertOp::Append)
        .await
        .unwrap();
    let uri = intent.uri.strip_prefix("file://").unwrap_or(&intent.uri);
    std::fs::remove_dir_all(uri).unwrap();
    lance_sdk::Dataset::write(
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
        uri,
        None,
    )
    .await
    .unwrap();
    let codec =
        lance::physical_codec_for_executor(None, Some(Arc::new(LocalAppend(intent.uri.clone()))));
    let mut bytes = Vec::new();
    codec.try_encode(append, &mut bytes).unwrap();
    let task = ctx.task_ctx();
    let decoded = codec.try_decode(&bytes, &[input], &task).unwrap();
    let error = collect(decoded, task)
        .await
        .expect_err("write targeted a replacement dataset");
    assert!(
        error
            .to_string()
            .contains("Scoped append target was replaced"),
        "{error}"
    );
    let replacement = DatasetBuilder::from_uri(uri).load().await.unwrap();
    assert_eq!(replacement.version_id(), 1);
    assert_eq!(replacement.count_rows(None).await.unwrap(), 2);
}

#[tokio::test]
async fn stock_worker_codec_never_falls_back_for_scoped_fts() {
    let root = tempfile::tempdir().unwrap();
    let uri = root.path().join("source");
    let batch = fts_batch([41, 42]);
    let schema = batch.schema();
    let ds = lance_sdk::Dataset::write(
        RecordBatchIterator::new([Ok(batch)], schema),
        uri.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    let table = Arc::new(
        lance::LanceTable::from_open_dataset(&ds)
            .unwrap()
            .with_scan_storage_scope("test-scope")
            .unwrap(),
    );
    let ctx = SessionContext::new_with_state(
        lance::scheduler_session_state(SessionConfig::new()).unwrap(),
    );
    lance::register_fts(&ctx, vec![("erica.public.source".into(), table.clone())]);
    assert!(lance::FtsTable::create(&table, "body".into(), "body_fts".into()).is_err());
    assert!(ctx
        .sql("SELECT * FROM fts_indexes('erica.public.source')")
        .await
        .is_err());
    let search = ctx
        .sql("SELECT value FROM fts_search('erica.public.source','body','lakehouse')")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let codec = lance::physical_codec();
    let bytes = physical_plan_to_bytes_with_extension_codec(search, codec.as_ref()).unwrap();
    let task = ctx.task_ctx();
    let decoded =
        physical_plan_from_bytes_with_extension_codec(&bytes, &task, codec.as_ref()).unwrap();
    let error = collect(decoded, task)
        .await
        .expect_err("scoped FTS fell back to stock storage");
    assert!(
        error.to_string().contains("Lance scan storage denied"),
        "{error}"
    );
}

#[tokio::test]
async fn scoped_fts_inspection_uses_read_storage_and_pins_coverage() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("docs");
    let path = path.to_str().unwrap();
    let batch = fts_batch([41, 42]);
    let reader = || RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
    let mut indexed = lance_sdk::Dataset::write(reader(), path, None)
        .await
        .unwrap();
    indexed
        .create_index_builder(
            &["body"],
            IndexType::Inverted,
            &InvertedIndexParams::default(),
        )
        .name("body_index".into())
        .await
        .unwrap();
    let latest = lance_sdk::Dataset::write(
        reader(),
        path,
        Some(WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let ctx = SessionContext::new();
    let task = ctx.task_ctx();
    let resolver = Arc::new(FixtureScopes([
        ("tenant_a".into(), indexed.uri().into()),
        (
            "tenant_b".into(),
            root.path().join("other").to_str().unwrap().into(),
        ),
    ]));
    let scoped = lance::physical_codec_for_executor(None, Some(resolver));
    let stock = lance::physical_codec();
    for (dataset, scope, expected) in [
        (&indexed, "tenant_a", [indexed.version_id(), 2, 0, 1, 0]),
        (&latest, "tenant_a", [latest.version_id(), 2, 2, 1, 1]),
        (&latest, "tenant_b", [0; 5]),
    ] {
        let table = lance::LanceTable::from_open_dataset(dataset)
            .unwrap()
            .with_scan_storage_scope(scope)
            .unwrap();
        lance::register_scoped_fts_indexes(
            &ctx,
            vec![("erica.public.docs".into(), Arc::new(table))],
        );
        let plan = ctx.sql("SELECT table_version,indexed_rows,unindexed_rows,indexed_fragments,unindexed_fragments FROM fts_indexes('docs')")
            .await.unwrap().create_physical_plan().await.unwrap();
        let bytes = physical_plan_to_bytes_with_extension_codec(plan, stock.as_ref()).unwrap();
        for codec in [&stock, &scoped] {
            let decoded =
                physical_plan_from_bytes_with_extension_codec(&bytes, &task, codec.as_ref())
                    .unwrap();
            let result = collect(decoded, task.clone()).await;
            if Arc::ptr_eq(codec, &stock) || scope == "tenant_b" {
                let error =
                    result.expect_err("scoped inspection must not fall back to ambient storage");
                assert!(
                    error.to_string().contains("Lance scan storage denied"),
                    "{error}"
                );
                continue;
            }
            let batches = result.unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            let batch = batches.iter().find(|batch| batch.num_rows() == 1).unwrap();
            for (col, expected) in batch.columns().iter().zip(expected) {
                assert_eq!(
                    col.as_any().downcast_ref::<UInt64Array>().unwrap().value(0),
                    expected
                );
            }
        }
    }
    assert_eq!(
        DatasetBuilder::from_uri(path)
            .load()
            .await
            .unwrap()
            .version_id(),
        latest.version_id()
    );
}

#[tokio::test]
async fn stock_worker_codec_never_falls_back_for_scoped_vector_search() {
    let root = tempfile::tempdir().unwrap();
    let uri = root.path().join("source");
    let batch = vector_batch([41, 42]);
    let schema = batch.schema();
    let ds = lance_sdk::Dataset::write(
        RecordBatchIterator::new([Ok(batch)], schema),
        uri.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    let table = lance::LanceTable::from_open_dataset(&ds)
        .unwrap()
        .with_scan_storage_scope("test-scope")
        .unwrap();
    let vector =
        lance::VectorTable::exact(&table, "v".into(), vec![1.0, 0.0], 1, "l2".into()).unwrap();
    let ctx = SessionContext::new();
    let search = vector.scan(&ctx.state(), None, &[], None).await.unwrap();
    let codec = lance::physical_codec();
    let mut bytes = Vec::new();
    codec.try_encode(search, &mut bytes).unwrap();
    let task = ctx.task_ctx();
    let decoded = codec.try_decode(&bytes, &[], &task).unwrap();
    let error = collect(decoded, task)
        .await
        .expect_err("scoped vector search fell back to stock storage");
    assert!(
        error.to_string().contains("Lance scan storage denied"),
        "{error}"
    );
}

struct Cluster {
    port: u16,
    scheduler: tokio::task::JoinHandle<()>,
    executor: tokio::task::JoinHandle<()>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.executor.abort();
        self.scheduler.abort();
    }
}

async fn shared_cluster(root: &Path, resolver: impl ScanStorageResolver) -> Cluster {
    // Hold the three ports together so they cannot alias one another.
    let listeners =
        std::array::from_fn::<_, 3, _>(|_| TcpListener::bind(("127.0.0.1", 0)).unwrap());
    let [scheduler_port, port, grpc_port] =
        listeners.each_ref().map(|l| l.local_addr().unwrap().port());
    drop(listeners);
    let scheduler = tokio::spawn(async move {
        start_scheduler(
            SchedulerConfig {
                bind_host: "127.0.0.1".into(),
                bind_port: scheduler_port,
                ..Default::default()
            },
            ExecutionExtensions::new(),
        )
        .await
        .unwrap();
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while tokio::net::TcpStream::connect(("127.0.0.1", scheduler_port))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("test scheduler did not start");
    let shuffle = root.join("shuffle");
    std::fs::create_dir(&shuffle).unwrap();
    let executor = tokio::spawn(async move {
        start_executor(
            ExecutorProcessConfig {
                scheduler_host: "127.0.0.1".into(),
                scheduler_port,
                port,
                grpc_port,
                external_host: Some("127.0.0.1".into()),
                concurrent_tasks: 2,
                work_dir: Some(shuffle.to_str().unwrap().to_owned()),
                ..Default::default()
            },
            ExecutionExtensions::new().with_scan_storage_resolver(resolver),
        )
        .await
        .unwrap();
    });
    Cluster {
        port: scheduler_port,
        scheduler,
        executor,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_scoped_jobs_use_distinct_shuffle_directories() {
    let root = tempfile::tempdir().unwrap();
    let [path_a, path_b] = [root.path().join("a"), root.path().join("b")];
    let a = fixture(&path_a, 41).await;
    let b = fixture(&path_b, 73).await;
    let scopes = FixtureScopes([
        ("test-scope-a".into(), path_a.to_str().unwrap().into()),
        ("test-scope-b".into(), path_b.to_str().unwrap().into()),
    ]);
    let cluster = shared_cluster(root.path(), scopes).await;
    let client_a = client(cluster.port, &a, &b, Some("test-scope-a")).await;
    let client_b = client(cluster.port, &a, &b, Some("test-scope-b")).await;
    let (rows_a, rows_b) = tokio::try_join!(
        scan(
            &client_a,
            "SELECT min(value) FROM source_a GROUP BY value % 10"
        ),
        scan(
            &client_b,
            "SELECT min(value) FROM source_b GROUP BY value % 10"
        ),
    )
    .unwrap();
    assert_eq!(rows_a, [41]);
    assert_eq!(rows_b, [73]);

    // A distinct on-disk directory per job prevents accidental mixing; this
    // checks normal scheduling, not authorization on Ballista's internal RPCs.
    let jobs: Vec<_> = directories(&root.path().join("shuffle"))
        .into_iter()
        .filter(|dir| contains_arrow_file(dir))
        .collect();
    assert_eq!(
        jobs.len(),
        2,
        "expected one directory for each job: {jobs:?}"
    );
    for job in jobs {
        let stages = directories(&job);
        // Ballista numbers stages starting at one and can reclaim intermediate
        // files as soon as the job succeeds. The retained output must come
        // from a later stage, not a single-stage scan.
        assert!(
            stages.iter().any(|stage| {
                stage
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.parse::<u32>().ok())
                    .is_some_and(|id| id > 1)
                    && contains_arrow_file(stage)
            }),
            "expected output from a multi-stage job: {stages:?}"
        );
    }
}

fn directories(path: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_dir())
        .collect()
}

fn contains_arrow_file(path: &Path) -> bool {
    std::fs::read_dir(path).unwrap().any(|entry| {
        let path = entry.unwrap().path();
        if path.is_dir() {
            contains_arrow_file(&path)
        } else {
            path.extension().is_some_and(|ext| ext == "arrow")
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_worker_rejects_cross_scope_scans_and_appends_without_explicit_grant() {
    let root = tempfile::tempdir().unwrap();
    let [path_a, path_b] = [root.path().join("a"), root.path().join("b")];
    let a = fixture(&path_a, 41).await;
    let b = fixture(&path_b, 73).await;
    let scopes = FixtureScopes([
        ("test-scope-a".into(), path_a.to_str().unwrap().into()),
        ("test-scope-b".into(), path_b.to_str().unwrap().into()),
    ]);
    let cluster = shared_cluster(root.path(), scopes).await;
    let client_a = client(cluster.port, &a, &b, Some("test-scope-a")).await;
    let client_b = client(cluster.port, &a, &b, Some("test-scope-b")).await;
    let unbound = client(cluster.port, &a, &b, Some("test-unbound")).await;
    let unscoped = client(cluster.port, &a, &b, None).await;
    assert_eq!(
        scan(&client_a, "SELECT value FROM source_a").await.unwrap(),
        [41]
    );
    assert_eq!(
        scan(&client_b, "SELECT value FROM source_b").await.unwrap(),
        [73]
    );
    for (ctx, sql) in [
        (&client_a, "SELECT value FROM source_b"),
        (&client_b, "SELECT value FROM source_a"),
        (&unbound, "SELECT value FROM source_a"),
        (&unscoped, "SELECT value FROM source_a"),
    ] {
        let error = scan(ctx, sql)
            .await
            .expect_err("out-of-scope Lance scan returned rows");
        assert!(
            error.to_string().contains("Lance scan storage denied"),
            "{error}"
        );
    }
    let error = append(&client_a, "INSERT INTO source_a VALUES (42)")
        .await
        .expect_err("a scan-only resolver allowed an append");
    assert!(
        error.to_string().contains("Lance append storage denied"),
        "{error}"
    );
    assert_eq!(
        lance::LanceTable::open(path_a.to_str().unwrap(), None)
            .await
            .unwrap()
            .version(),
        1
    );
}

struct MinioScopes {
    options: HashMap<String, String>,
    credentials: [AwsCredentialProvider; 3],
}

#[async_trait::async_trait]
impl ScanStorageResolver for MinioScopes {
    async fn resolve(&self, scope: &str, dataset_uri: &str) -> Option<ScanStorage> {
        let index = match (scope, dataset_uri) {
            ("test-scope-a", MINIO_A | FTS_A | VECTOR_A) => 0,
            ("test-scope-b", MINIO_B | FTS_B | VECTOR_B) => 1,
            // Deliberately allow the URI but hand over the other bucket's key.
            // The object store itself must refuse this, even after a warm read.
            ("test-wrong-key-a", MINIO_B | FTS_B | VECTOR_B) => 0,
            ("test-wrong-key-b", MINIO_A | FTS_A | VECTOR_A) => 1,
            ("test-read-grant", MINIO_A) => 0,
            ("test-read-only-key", MINIO_A) => 2,
            _ => return None,
        };
        Some(ScanStorage::S3 {
            options: self.options.clone(),
            credentials: self.credentials[index].clone(),
        })
    }

    async fn resolve_append(&self, scope: &str, dataset_uri: &str) -> Option<ScanStorage> {
        match scope {
            "test-scope-a" | "test-scope-b" | "test-read-only-key" => {
                self.resolve(scope, dataset_uri).await
            }
            "A" | "B" => {
                let (prefix, index) = if scope == "A" {
                    ("s3://scope-scan-a/catalog/", 0)
                } else {
                    ("s3://scope-scan-b/catalog/", 1)
                };
                dataset_uri.starts_with(prefix).then(|| ScanStorage::S3 {
                    options: self.options.clone(),
                    credentials: self.credentials[index].clone(),
                })
            }
            _ => None,
        }
    }
}

const MINIO_A: &str = "s3://scope-scan-a/source";
const MINIO_B: &str = "s3://scope-scan-b/source";
const FTS_A: &str = "s3://scope-scan-a/indexed";
const FTS_B: &str = "s3://scope-scan-b/indexed";
const VECTOR_A: &str = "s3://scope-scan-a/vectors";
const VECTOR_B: &str = "s3://scope-scan-b/vectors";

fn minio_credential(suffix: &str) -> AwsCredentialProvider {
    let read = |name| std::env::var(format!("RUSTY_LAKE_TEST_MINIO_{name}_{suffix}")).unwrap();
    Arc::new(StaticCredentialProvider::new(AwsCredential {
        key_id: read("ACCESS_KEY"),
        secret_key: read("SECRET_KEY"),
        token: None,
    }))
}

async fn check_scoped_catalogs(options: &HashMap<String, String>, port: u16) {
    let mut options = options.clone();
    let endpoint = options.remove("endpoint").unwrap();
    let region = options.remove("region").unwrap();
    options.insert("aws_endpoint_url_s3".into(), endpoint);
    options.insert("aws_region".into(), region);
    let mut buckets = Vec::new();
    for (bucket, suffix, exclusive) in [
        ("scope-scan-a", "A", "only_a"),
        ("scope-scan-b", "B", "only_b"),
    ] {
        let root = format!("s3://{bucket}/catalog");
        let mut options = options.clone();
        let read = |name| std::env::var(format!("RUSTY_LAKE_TEST_MINIO_{name}_{suffix}")).unwrap();
        options.insert("aws_access_key_id".into(), read("ACCESS_KEY"));
        options.insert("aws_secret_access_key".into(), read("SECRET_KEY"));
        let catalog = lance::LanceCatalog::open_scoped(&root, suffix, options.clone())
            .await
            .expect("open catalog with its own key");
        assert!(!format!("{catalog:?}").contains(&read("SECRET_KEY")));
        catalog.create_database("erica", false).await.unwrap();
        let database = catalog.for_database("erica").await.unwrap();
        let batch = fts_batch([41, 73]);
        database
            .create_from_reader(
                exclusive,
                RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
                Default::default(),
            )
            .await
            .expect("create table with the catalog's key");
        let reopened = Arc::new(
            lance::LanceCatalog::open_scoped(&root, suffix, options.clone())
                .await
                .unwrap(),
        );
        assert_eq!(reopened.table_names().await.unwrap(), vec![exclusive]);
        assert_eq!(reopened.table(exclusive).await.unwrap().version(), 1);
        let snapshot = reopened.scoped_snapshot().await.unwrap();
        let table = ["erica", "public", exclusive].map(str::to_owned).to_vec();
        let ownership = snapshot.ownership();
        assert_eq!(ownership.relations.keys().collect::<Vec<_>>(), vec![&table]);
        let ctx = SessionContext::new();
        snapshot
            .register(
                &ctx,
                ownership.namespaces.keys().cloned(),
                &[table.clone()].into_iter().collect(),
            )
            .await
            .unwrap();
        let provider = ctx
            .catalog("erica")
            .unwrap()
            .schema("public")
            .unwrap()
            .table(exclusive)
            .await
            .expect("open snapshot table with the catalog's key")
            .unwrap();
        assert!(provider.schema().field_with_name("value").is_ok());
        let (prepared, intent) = snapshot.prepare_append(&table).await.unwrap();
        let ctx = remote_client(port).await;
        ctx.register_table("append_target", Arc::new(prepared))
            .unwrap();
        let sql = "INSERT INTO append_target VALUES (99, 'appended')";
        assert_eq!(append(&ctx, sql).await.unwrap(), 1);
        assert_eq!(append(&ctx, sql).await.unwrap(), 1);
        assert_eq!(reopened.table(exclusive).await.unwrap().version(), 2);
        assert_eq!(
            snapshot.committed_append(&table, &intent).await.unwrap(),
            Some(1)
        );
        buckets.push((root, suffix, options));
    }
    for (a, b) in [(0, 1), (1, 0)] {
        let error =
            lance::LanceCatalog::open_scoped(&buckets[a].0, buckets[a].1, buckets[b].2.clone())
                .await
                .expect_err("MinIO accepted the other bucket's key")
                .to_string();
        assert!(
            error.contains("403 Forbidden") && error.contains("<Code>AccessDenied</Code>"),
            "{error}"
        );
    }
    for (root, scope, options) in buckets {
        let catalog = lance::LanceCatalog::open_scoped(&root, scope, options)
            .await
            .unwrap();
        let names = catalog.table_names().await.unwrap();
        catalog.drop_table(&names[0]).await.unwrap();
        assert!(catalog.table_names().await.unwrap().is_empty());
    }
}

async fn minio_fixture(
    uri: &str,
    value: i64,
    options: &HashMap<String, String>,
    credentials: AwsCredentialProvider,
) -> lance::LanceTable {
    let batch =
        RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![value])) as _)])
            .unwrap();
    let dataset = write_minio(uri, batch, options, credentials).await;
    lance::LanceTable::from_open_dataset(&dataset).unwrap()
}

async fn write_minio(
    uri: &str,
    batch: RecordBatch,
    options: &HashMap<String, String>,
    credentials: AwsCredentialProvider,
) -> lance_sdk::Dataset {
    let params = WriteParams {
        store_params: Some(ObjectStoreParams {
            aws_credentials: Some(credentials),
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                options.clone(),
            ))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let schema = batch.schema();
    lance_sdk::Dataset::write(
        RecordBatchIterator::new([Ok(batch)], schema),
        uri,
        Some(params),
    )
    .await
    .unwrap()
}

fn fts_batch(values: [i64; 2]) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("value", Arc::new(Int64Array::from(values.to_vec())) as _),
        (
            "body",
            Arc::new(StringArray::from(vec!["lakehouse engine", "cooking ramen"])) as _,
        ),
    ])
    .unwrap()
}

async fn minio_fts_fixture(
    uri: &str,
    values: [i64; 2],
    options: &HashMap<String, String>,
    credentials: AwsCredentialProvider,
) -> lance::LanceTable {
    let mut ds = write_minio(uri, fts_batch(values), options, credentials).await;
    ds.create_index_builder(
        &["body"],
        IndexType::Inverted,
        &InvertedIndexParams::default(),
    )
    .name("body_fts".into())
    .await
    .unwrap();
    assert_eq!(ds.load_indices().await.unwrap().len(), 1);
    lance::LanceTable::from_open_dataset(&ds).unwrap()
}

fn vector_batch(values: [i64; 2]) -> RecordBatch {
    let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        [Some([Some(1.0), Some(0.0)]), Some([Some(0.0), Some(1.0)])],
        2,
    );
    RecordBatch::try_from_iter([
        ("value", Arc::new(Int64Array::from(values.to_vec())) as _),
        ("v", Arc::new(vectors) as _),
    ])
    .unwrap()
}

async fn minio_vector_fixture(
    uri: &str,
    values: [i64; 2],
    options: &HashMap<String, String>,
    credentials: AwsCredentialProvider,
) -> lance::LanceTable {
    let mut ds = write_minio(uri, vector_batch(values), options, credentials).await;
    ds.create_index_builder(
        &["v"],
        IndexType::Vector,
        &VectorIndexParams::ivf_flat(1, "l2".try_into().unwrap()),
    )
    .name("native_ann".into())
    .await
    .unwrap();
    assert_eq!(ds.load_indices().await.unwrap().len(), 1);
    lance::LanceTable::from_open_dataset(&ds).unwrap()
}

async fn reopen_minio(
    uri: &str,
    options: &HashMap<String, String>,
    credentials: AwsCredentialProvider,
) -> lance::LanceTable {
    let dataset = DatasetBuilder::from_uri(uri)
        .with_storage_options(options.clone())
        .with_aws_credentials_provider(credentials)
        .load()
        .await
        .unwrap();
    lance::LanceTable::from_open_dataset(&dataset).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable loopback MinIO; run tests/run_minio_scoped_scan.py"]
async fn shared_worker_enforces_minio_bucket_credentials() {
    let endpoint = std::env::var("RUSTY_LAKE_TEST_MINIO_ENDPOINT").unwrap();
    let port = endpoint
        .strip_prefix("http://127.0.0.1:")
        .and_then(|port| port.parse::<u16>().ok());
    assert!(
        port.is_some_and(|port| port != 0),
        "test requires a loopback MinIO endpoint"
    );
    let options = HashMap::from([
        ("endpoint".into(), endpoint),
        ("region".into(), "us-east-1".into()),
        ("allow_http".into(), "true".into()),
        ("virtual_hosted_style_request".into(), "false".into()),
    ]);
    let credentials = [
        minio_credential("A"),
        minio_credential("B"),
        minio_credential("READ_A"),
    ];
    let a = minio_fixture(MINIO_A, 41, &options, credentials[0].clone()).await;
    let b = minio_fixture(MINIO_B, 73, &options, credentials[1].clone()).await;
    let root = tempfile::tempdir().unwrap();
    let cluster = shared_cluster(
        root.path(),
        MinioScopes {
            options: options.clone(),
            credentials: credentials.clone(),
        },
    )
    .await;
    check_scoped_catalogs(&options, cluster.port).await;
    let client_a = client(cluster.port, &a, &b, Some("test-scope-a")).await;
    let client_b = client(cluster.port, &a, &b, Some("test-scope-b")).await;
    let (read_a, read_b) = tokio::join!(
        scan(&client_a, "SELECT value FROM source_a"),
        scan(&client_b, "SELECT value FROM source_b")
    );
    assert_eq!(read_a.unwrap(), [41]);
    assert_eq!(read_b.unwrap(), [73]);

    for (client, sql) in [
        (&client_a, "SELECT value FROM source_b"),
        (&client_b, "SELECT value FROM source_a"),
    ] {
        let denial = scan(client, sql)
            .await
            .expect_err("resolver allowed a cross-bucket read");
        assert!(
            denial.to_string().contains("Lance scan storage denied"),
            "{denial}"
        );
    }

    for (scope, sql, bucket) in [
        (
            "test-wrong-key-a",
            "SELECT value FROM source_b",
            "scope-scan-b",
        ),
        (
            "test-wrong-key-b",
            "SELECT value FROM source_a",
            "scope-scan-a",
        ),
    ] {
        let client = client(cluster.port, &a, &b, Some(scope)).await;
        let error = scan(&client, sql)
            .await
            .expect_err("MinIO accepted a credential scoped to the other bucket")
            .to_string();
        assert!(
            !error.contains("Lance scan storage denied"),
            "the scan did not reach MinIO: {error}"
        );
        assert!(
            error.contains("PermissionDenied")
                && error.contains("status: 403")
                && error.contains(&format!("/{bucket}/source/")),
            "expected MinIO to return HTTP 403 for {bucket}: {error}"
        );
    }
    assert_eq!(
        scan(&client_a, "SELECT value FROM source_a").await.unwrap(),
        [41]
    );
    assert_eq!(
        scan(&client_b, "SELECT value FROM source_b").await.unwrap(),
        [73]
    );

    let (append_a, append_b) = tokio::join!(
        append(&client_a, "INSERT INTO source_a VALUES (42)"),
        append(&client_b, "INSERT INTO source_b VALUES (74)")
    );
    assert_eq!(append_a.expect("bucket A scoped append should commit"), 1);
    assert_eq!(append_b.expect("bucket B scoped append should commit"), 1);
    let a = reopen_minio(MINIO_A, &options, credentials[0].clone()).await;
    let b = reopen_minio(MINIO_B, &options, credentials[1].clone()).await;
    assert_eq!((a.version(), b.version()), (2, 2));

    // Refresh the snapshots: an old snapshot could fail at the version guard instead
    // of exercising append authorization or MinIO's write permissions.
    for (scope, sql) in [
        (Some("test-scope-a"), "INSERT INTO source_b VALUES (999)"),
        (Some("test-scope-b"), "INSERT INTO source_a VALUES (999)"),
        (Some("test-unbound"), "INSERT INTO source_a VALUES (999)"),
        (Some("test-read-grant"), "INSERT INTO source_a VALUES (999)"),
        (None, "INSERT INTO source_a VALUES (999)"),
    ] {
        let ctx = client(cluster.port, &a, &b, scope).await;
        let error = append(&ctx, sql)
            .await
            .expect_err("out-of-scope append succeeded");
        assert!(
            error.to_string().contains("Lance append storage denied"),
            "{error}"
        );
    }
    let read_grant = client(cluster.port, &a, &b, Some("test-read-grant")).await;
    assert_eq!(
        scan(&read_grant, "SELECT value FROM source_a ORDER BY value")
            .await
            .unwrap(),
        [41, 42]
    );
    let read_only_key = client(cluster.port, &a, &b, Some("test-read-only-key")).await;
    let error = append(&read_only_key, "INSERT INTO source_a VALUES (999)")
        .await
        .expect_err("MinIO allowed an append under its read-only credential")
        .to_string();
    assert!(
        error.contains("PermissionDenied")
            && error.contains("status: 403")
            && (error.contains("method: PUT") || error.contains("method: POST")),
        "expected MinIO to forbid a write request: {error}"
    );

    let a = reopen_minio(MINIO_A, &options, credentials[0].clone()).await;
    let b = reopen_minio(MINIO_B, &options, credentials[1].clone()).await;
    assert_eq!((a.version(), b.version()), (2, 2));
    let client_a = client(cluster.port, &a, &b, Some("test-scope-a")).await;
    let client_b = client(cluster.port, &a, &b, Some("test-scope-b")).await;
    assert_eq!(
        scan(&client_a, "SELECT value FROM source_a ORDER BY value")
            .await
            .unwrap(),
        [41, 42]
    );
    assert_eq!(
        scan(&client_b, "SELECT value FROM source_b ORDER BY value")
            .await
            .unwrap(),
        [73, 74]
    );

    let a = minio_fts_fixture(FTS_A, [41, 42], &options, credentials[0].clone()).await;
    let b = minio_fts_fixture(FTS_B, [73, 74], &options, credentials[1].clone()).await;
    let client_a = client(cluster.port, &a, &b, Some("test-scope-a")).await;
    let client_b = client(cluster.port, &a, &b, Some("test-scope-b")).await;
    // Fuzziness requires indexed coverage, so flat fallback cannot mask a failure.
    let search_a = "SELECT value FROM fts_search('erica.public.source_a','body','lakehous',1)";
    let search_b = "SELECT value FROM fts_search('erica.public.source_b','body','lakehous',1)";
    let (result_a, result_b) = tokio::join!(scan(&client_a, search_a), scan(&client_b, search_b));
    assert_eq!(result_a.expect("bucket A indexed FTS should succeed"), [41]);
    assert_eq!(result_b.expect("bucket B indexed FTS should succeed"), [73]);
    for (scope, query) in [
        (Some("test-scope-a"), search_b),
        (Some("test-scope-b"), search_a),
        (Some("test-unbound"), search_a),
        (None, search_a),
    ] {
        let ctx = client(cluster.port, &a, &b, scope).await;
        let error = scan(&ctx, query)
            .await
            .expect_err("unauthorized FTS succeeded");
        assert!(
            error.to_string().contains("Lance scan storage denied"),
            "{error}"
        );
    }
    for (scope, query, bucket) in [
        ("test-wrong-key-a", search_b, "scope-scan-b"),
        ("test-wrong-key-b", search_a, "scope-scan-a"),
    ] {
        let ctx = client(cluster.port, &a, &b, Some(scope)).await;
        let error = scan(&ctx, query)
            .await
            .expect_err("FTS used the wrong bucket credential")
            .to_string();
        assert!(
            error.contains("PermissionDenied")
                && error.contains("status: 403")
                && error.contains(&format!("/{bucket}/indexed/")),
            "expected MinIO HTTP 403: {error}"
        );
    }
    check_scoped_vector(&cluster, &options, &credentials).await;
}

async fn check_scoped_vector(
    cluster: &Cluster,
    options: &HashMap<String, String>,
    credentials: &[AwsCredentialProvider; 3],
) {
    let a = minio_vector_fixture(VECTOR_A, [41, 42], options, credentials[0].clone()).await;
    let b = minio_vector_fixture(VECTOR_B, [73, 74], options, credentials[1].clone()).await;
    let client_a = client(cluster.port, &a, &b, Some("test-scope-a")).await;
    let client_b = client(cluster.port, &a, &b, Some("test-scope-b")).await;
    let exact_a =
        "SELECT value FROM vector_search('erica.public.source_a','v',[1,0]) ORDER BY _distance";
    let exact_b =
        "SELECT value FROM vector_search('erica.public.source_b','v',[1,0]) ORDER BY _distance";
    let ann_a = "SELECT value FROM vector_search_ann('erica.public.source_a','v',[1,0],'l2',1) ORDER BY _distance LIMIT 1";
    let ann_b = "SELECT value FROM vector_search_ann('erica.public.source_b','v',[1,0],'l2',1) ORDER BY _distance LIMIT 1";
    // Exercise the complete exact scoring path and ANN's mandatory native index.
    let (res_a, res_b) = tokio::join!(scan(&client_a, exact_a), scan(&client_b, exact_b));
    assert_eq!(
        res_a.expect("bucket A exact vector should succeed"),
        [41, 42]
    );
    assert_eq!(
        res_b.expect("bucket B exact vector should succeed"),
        [73, 74]
    );
    let (res_a, res_b) = tokio::join!(scan(&client_a, ann_a), scan(&client_b, ann_b));
    assert_eq!(res_a.expect("bucket A indexed ANN should succeed"), [41]);
    assert_eq!(res_b.expect("bucket B indexed ANN should succeed"), [73]);
    for (scope, query) in [
        (Some("test-scope-a"), exact_b),
        (Some("test-scope-a"), ann_b),
        (Some("test-scope-b"), ann_a),
        (Some("test-unbound"), ann_a),
        (None, ann_a),
    ] {
        let ctx = client(cluster.port, &a, &b, scope).await;
        let error = scan(&ctx, query)
            .await
            .expect_err("unauthorized vector search succeeded");
        assert!(
            error.to_string().contains("Lance scan storage denied"),
            "{error}"
        );
    }
    for (scope, query, bucket) in [
        ("test-wrong-key-a", ann_b, "scope-scan-b"),
        ("test-wrong-key-b", ann_a, "scope-scan-a"),
    ] {
        let ctx = client(cluster.port, &a, &b, Some(scope)).await;
        let error = scan(&ctx, query)
            .await
            .expect_err("vector search used the wrong bucket credential")
            .to_string();
        assert!(
            error.contains("PermissionDenied")
                && error.contains("status: 403")
                && error.contains(&format!("/{bucket}/vectors/")),
            "expected MinIO HTTP 403: {error}"
        );
    }
}
