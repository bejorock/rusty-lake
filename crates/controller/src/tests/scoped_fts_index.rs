use super::*;
use datafusion::{
    arrow::{array::StringArray, record_batch::RecordBatch},
    physical_plan::collect,
};
use lance::{FtsTable, ScanStorage, ScanStorageResolver};
use tonic::Code;
use uuid::Uuid;

struct Worker {
    scope: &'static str,
    uri: String,
    allow_index: bool,
    allow_optimize: bool,
    allow_drop: bool,
}

#[tonic::async_trait]
impl ScanStorageResolver for Worker {
    async fn resolve(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        (self.scope == scope && self.uri == uri).then_some(ScanStorage::Local)
    }
    async fn resolve_append(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.resolve(scope, uri).await
    }
    async fn resolve_delete(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.resolve(scope, uri).await
    }
    async fn resolve_fts_index_create(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        if self.allow_index {
            self.resolve(scope, uri).await
        } else {
            None
        }
    }
    async fn resolve_fts_index_optimize(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        if self.allow_optimize {
            self.resolve(scope, uri).await
        } else {
            None
        }
    }
    async fn resolve_fts_index_drop(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        if self.allow_drop {
            self.resolve(scope, uri).await
        } else {
            None
        }
    }
}

#[tokio::test]
async fn scoped_fts_index_requires_own_worker_permission_and_exact_commit_evidence(
) -> anyhow::Result<()> {
    let (dir, publisher) = fixture().await;
    for name in ["articles", "other_articles"] {
        let batch = RecordBatch::try_from_iter([(
            "body",
            Arc::new(StringArray::from(vec!["database", "engine"])) as _,
        )])?;
        publisher
            .create_from_reader(
                name,
                RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
                Default::default(),
            )
            .await?;
    }
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "scoped", Default::default()).await?,
    );
    let snapshot = catalog.scoped_snapshot().await?;
    let articles = ["erica", "public", "articles"].map(String::from);
    let other = ["erica", "public", "other_articles"].map(String::from);
    let create = "CREATE INDEX text_idx ON erica.public.articles USING INVERTED (body)";
    let other_sql = "CREATE INDEX text_idx ON erica.public.other_articles USING INVERTED (body)";
    let (index, intent) = snapshot
        .prepare_create_fts_index(&articles, "body", "text_idx")
        .await?;
    let (_, mut unrelated_intent) = snapshot
        .prepare_create_fts_index(&other, "body", "text_idx")
        .await?;
    let ctx = session(&publisher).await;
    let old = FtsTable::create(
        &publisher.table("other_articles").await?,
        "body".into(),
        "text_idx".into(),
    )?;
    let (stock_plan, stock_intent) =
        lance::prepare_write(ctx.read_table(Arc::new(old))?.into_unoptimized_plan()).await?;
    // A legacy CREATE INDEX at the exact slot and with the same ID is not scoped evidence.
    unrelated_intent.mutation_id = stock_intent.unwrap().mutation_id;
    let journal_path = dir.path().join("index-state");
    let open = || {
        Journal::open_scoped(
            &journal_path,
            catalog.clone(),
            "scoped".into(),
            snapshot.generation().into(),
        )
    };
    let journal = open()?;
    let owner = Uuid::new_v4().to_string();
    let id = || Some(Uuid::new_v4().to_string());
    let accepted = journal.begin_request(
        lance::ledger_key(&articles),
        create,
        intent.clone(),
        id(),
        Some(owner.clone()),
    )?;
    let unrelated = journal.begin_request(
        lance::ledger_key(&other),
        other_sql,
        unrelated_intent,
        id(),
        Some(owner),
    )?;
    assert_eq!(
        journal.recover(&accepted.id).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert!(lance::fence_write(&intent).await.is_err());
    let logical = lance::logical_codec();
    let reference = lance::table_reference(&articles);
    let task = ctx.task_ctx();
    let index: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(index);
    let mut payload = vec![];
    logical.try_encode_table_provider(&reference, index.clone(), &mut payload)?;
    let decoded = logical.try_decode_table_provider(&payload, &reference, index.schema(), &task)?;
    let physical = decoded.scan(&ctx.state(), None, &[], None).await?;
    let mut payload = vec![];
    lance::physical_codec().try_encode(physical, &mut payload)?;
    let codec = |scope, allow_index| {
        lance::physical_codec_for_executor(
            None,
            Some(Arc::new(Worker {
                scope,
                uri: intent.uri.clone(),
                allow_index,
                allow_optimize: false,
                allow_drop: false,
            })),
        )
    };
    for denied in [
        lance::physical_codec(),
        codec("scoped", false),
        codec("foreign", true),
    ] {
        let error = collect(denied.try_decode(&payload, &[], &task)?, task.clone())
            .await
            .expect_err("scoped index fell back to ambient, read, append or DELETE credentials");
        assert!(
            error
                .to_string()
                .contains("Lance FTS index creation storage denied"),
            "{error}"
        );
    }
    assert_eq!(
        publisher.table("articles").await?.version(),
        intent.read_version
    );
    let worker = codec("scoped", true);
    for _ in 0..2 {
        collect(worker.try_decode(&payload, &[], &task)?, task.clone()).await?;
    }
    let version = publisher.table("articles").await?.version();
    assert_eq!(version, intent.read_version + 1);
    assert_eq!(
        snapshot
            .committed_fts_index(&articles, "body", "text_idx", &intent)
            .await?,
        Some(0)
    );
    assert_eq!(
        snapshot
            .committed_fts_index(&articles, "body", "wrong_idx", &intent)
            .await?,
        None
    );
    assert_eq!(
        snapshot
            .committed_fts_index(&other, "body", "text_idx", &intent)
            .await?,
        None
    );
    ctx.execute_logical_plan(stock_plan)
        .await?
        .collect()
        .await?;
    drop(journal); // Simulate frontend loss before the worker result is recorded.
    let reopened = open()?;
    reopened.reconcile(None).await?;
    assert_eq!(reopened.recover(&accepted.id).await?.rows, Some(0));
    assert_eq!(
        reopened.recover(&unrelated.id).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(publisher.table("articles").await?.version(), version);
    let old_path = intent.uri.strip_prefix("file://").unwrap_or(&intent.uri);
    let replacement = snapshot.prepare_append(&other).await?.1.uri;
    std::fs::rename(old_path, dir.path().join("previous-articles"))?;
    std::fs::rename(
        replacement.strip_prefix("file://").unwrap_or(&replacement),
        old_path,
    )?;
    let error = collect(worker.try_decode(&payload, &[], &task)?, task)
        .await
        .expect_err("stale index plan opened the replacement table");
    assert!(
        error
            .to_string()
            .contains("Scoped FTS index target was replaced"),
        "{error}"
    );
    assert_eq!(
        snapshot
            .committed_fts_index(&articles, "body", "text_idx", &intent)
            .await?,
        None
    );
    assert_eq!(publisher.table("articles").await?.version(), version);
    Ok(())
}

#[tokio::test]
async fn scoped_fts_optimization_requires_its_own_worker_permission_and_exact_receipt(
) -> anyhow::Result<()> {
    let (dir, publisher) = fixture().await;
    let batch =
        RecordBatch::try_from_iter([("body", Arc::new(StringArray::from(vec!["database"])) as _)])?;
    publisher
        .create_from_reader(
            "articles",
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            Default::default(),
        )
        .await?;
    let ctx = session(&publisher).await;
    let index = FtsTable::create(
        &publisher.table("articles").await?,
        "body".into(),
        "text_idx".into(),
    )?;
    ctx.read_table(Arc::new(index))?.collect().await?;
    ctx.sql("INSERT INTO articles VALUES ('search')")
        .await?
        .collect()
        .await?;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "scoped", Default::default()).await?,
    );
    let snapshot = catalog.scoped_snapshot().await?;
    let path = ["erica", "public", "articles"].map(String::from);
    let sql = "CALL optimize_fts_index('erica.public.articles', 'text_idx')";
    let journal_path = dir.path().join("optimize-state");
    let open = || {
        Journal::open_scoped(
            &journal_path,
            catalog.clone(),
            "scoped".into(),
            snapshot.generation().into(),
        )
    };
    let owner = Uuid::new_v4().to_string();
    let task = ctx.task_ctx();
    let mut previous = None;
    for _ in 0..2 {
        let journal = open()?;
        let (index, intent) = snapshot
            .prepare_optimize_fts_index(&path, "text_idx")
            .await?;
        let accepted = journal.begin_request(
            lance::ledger_key(&path),
            sql,
            intent.clone(),
            Some(Uuid::new_v4().to_string()),
            Some(owner.clone()),
        )?;
        let provider: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(index);
        let mut encoded = vec![];
        let logical = lance::logical_codec();
        let reference = lance::table_reference(&path);
        logical.try_encode_table_provider(&reference, provider.clone(), &mut encoded)?;
        let provider =
            logical.try_decode_table_provider(&encoded, &reference, provider.schema(), &task)?;
        let mut payload = vec![];
        lance::physical_codec().try_encode(
            provider.scan(&ctx.state(), None, &[], None).await?,
            &mut payload,
        )?;
        let worker = |scope, allow_optimize| {
            lance::physical_codec_for_executor(
                None,
                Some(Arc::new(Worker {
                    scope,
                    uri: intent.uri.clone(),
                    allow_index: true,
                    allow_optimize,
                    allow_drop: false,
                })),
            )
        };
        for denied in [
            lance::physical_codec(),
            worker("scoped", false),
            worker("foreign", true),
        ] {
            let error = collect(denied.try_decode(&payload, &[], &task)?, task.clone())
                .await
                .expect_err("optimization fell back to ambient, read or creation credentials");
            assert!(
                error
                    .to_string()
                    .contains("Lance FTS index optimization storage denied"),
                "{error}"
            );
        }
        assert_eq!(
            publisher.table("articles").await?.version(),
            intent.read_version
        );
        let executor = worker("scoped", true);
        for _ in 0..2 {
            collect(executor.try_decode(&payload, &[], &task)?, task.clone()).await?;
        }
        assert_eq!(
            publisher.table("articles").await?.version(),
            intent.read_version + 1
        );
        assert_eq!(
            snapshot
                .committed_fts_optimization(&path, "text_idx", &intent)
                .await?,
            Some(0)
        );
        assert_eq!(
            snapshot
                .committed_fts_optimization(&path, "foreign_idx", &intent)
                .await?,
            None
        );
        let mut wrong = intent.clone();
        wrong.mutation_id = Uuid::new_v4().to_string();
        assert_eq!(
            snapshot
                .committed_fts_optimization(&path, "text_idx", &wrong)
                .await?,
            None
        );
        assert!(lance::fence_write(&intent).await.is_err());
        drop(journal); // The frontend is lost before it observes the guarded slot.
        let reopened = open()?;
        reopened.reconcile(None).await?;
        assert_eq!(reopened.recover(&accepted.id).await?.rows, Some(0));
        if let Some(old_intent) = previous {
            assert_eq!(
                snapshot
                    .committed_fts_optimization(&path, "text_idx", &old_intent)
                    .await?,
                Some(0)
            );
        }
        previous = Some(intent);
    }
    Ok(())
}

#[tokio::test]
async fn scoped_fts_drop_requires_its_own_worker_permission_and_exact_receipt() -> anyhow::Result<()>
{
    let (dir, publisher) = fixture().await;
    let batch =
        RecordBatch::try_from_iter([("body", Arc::new(StringArray::from(vec!["database"])) as _)])?;
    let ctx = session(&publisher).await;
    for name in ["articles", "legacy"] {
        publisher
            .create_from_reader(
                name,
                RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
                Default::default(),
            )
            .await?;
        let index = FtsTable::create(
            &publisher.table(name).await?,
            "body".into(),
            "text_idx".into(),
        )?;
        ctx.read_table(Arc::new(index))?.collect().await?;
    }
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "scoped", Default::default()).await?,
    );
    let snapshot = catalog.scoped_snapshot().await?;
    let path = ["erica", "public", "articles"].map(String::from);
    let legacy = ["erica", "public", "legacy"].map(String::from);
    let (_, legacy_intent) = snapshot.prepare_drop_fts_index(&legacy, "text_idx").await?;
    let (index, intent) = snapshot.prepare_drop_fts_index(&path, "text_idx").await?;
    let journal_path = dir.path().join("drop-state");
    let open = || {
        Journal::open_scoped(
            &journal_path,
            catalog.clone(),
            "scoped".into(),
            snapshot.generation().into(),
        )
    };
    let journal = open()?;
    let accepted = journal.begin_request(
        lance::ledger_key(&path),
        "CALL drop_fts_index('erica.public.articles', 'text_idx')",
        intent.clone(),
        Some(Uuid::new_v4().to_string()),
        Some(Uuid::new_v4().to_string()),
    )?;
    assert_eq!(
        snapshot
            .committed_fts_drop(&path, "text_idx", &intent)
            .await?,
        None
    );
    assert_eq!(
        journal.recover(&accepted.id).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert!(lance::fence_write(&intent).await.is_err());

    let task = ctx.task_ctx();
    let reference = lance::table_reference(&path);
    let provider: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(index);
    let logical = lance::logical_codec();
    let mut encoded = vec![];
    logical.try_encode_table_provider(&reference, provider.clone(), &mut encoded)?;
    let provider =
        logical.try_decode_table_provider(&encoded, &reference, provider.schema(), &task)?;
    let mut payload = vec![];
    lance::physical_codec().try_encode(
        provider.scan(&ctx.state(), None, &[], None).await?,
        &mut payload,
    )?;
    let worker = |scope, allow_drop| {
        lance::physical_codec_for_executor(
            None,
            Some(Arc::new(Worker {
                scope,
                uri: intent.uri.clone(),
                allow_index: true,
                allow_optimize: true,
                allow_drop,
            })),
        )
    };
    let authorized = worker("scoped", true);
    let assert_denied =
        |plan: datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>>| {
            let task = task.clone();
            async move {
                let error = collect(plan?, task)
                    .await
                    .expect_err("drop used an unauthorized worker capability");
                assert!(
                    error
                        .to_string()
                        .contains("Lance FTS index drop storage denied"),
                    "{error}"
                );
                Ok::<_, anyhow::Error>(())
            }
        };
    for codec in [
        lance::physical_codec(),
        worker("scoped", false),
        worker("foreign", true),
    ] {
        assert_denied(codec.try_decode(&payload, &[], &task)).await?;
    }
    assert_eq!(
        publisher.table("articles").await?.version(),
        intent.read_version
    );
    for _ in 0..2 {
        collect(authorized.try_decode(&payload, &[], &task)?, task.clone()).await?;
    }
    // Evidence reads need permission too.
    assert_denied(worker("scoped", false).try_decode(&payload, &[], &task)).await?;
    assert_eq!(
        publisher.table("articles").await?.version(),
        intent.read_version + 1
    );
    assert_eq!(
        snapshot
            .committed_fts_drop(&path, "text_idx", &intent)
            .await?,
        Some(0)
    );
    assert_eq!(
        snapshot
            .committed_fts_drop(&path, "other_idx", &intent)
            .await?,
        None
    );
    let mut wrong = intent.clone();
    wrong.mutation_id = Uuid::new_v4().to_string();
    assert_eq!(
        snapshot
            .committed_fts_drop(&path, "text_idx", &wrong)
            .await?,
        None
    );
    assert_eq!(
        snapshot
            .committed_fts_drop(&legacy, "text_idx", &intent)
            .await?,
        None
    );
    assert!(snapshot
        .prepare_drop_fts_index(&path, "text_idx")
        .await
        .is_err());

    // An unscoped transaction dropped the same name at the expected slot;
    // absence still is not evidence of this scoped operation.
    let stock = FtsTable::drop_index(&publisher.table("legacy").await?, "text_idx".into())?;
    ctx.read_table(Arc::new(stock))?.collect().await?;
    assert_eq!(
        publisher.table("legacy").await?.version(),
        legacy_intent.read_version + 1
    );
    assert_eq!(
        snapshot
            .committed_fts_drop(&legacy, "text_idx", &legacy_intent)
            .await?,
        None
    );

    drop(journal); // Simulate a frontend crash after publication, before recording the result.
    let reopened = open()?;
    reopened.reconcile(None).await?;
    assert_eq!(reopened.recover(&accepted.id).await?.rows, Some(0));
    let replacement = FtsTable::create(
        &publisher.table("articles").await?,
        "body".into(),
        "text_idx".into(),
    )?;
    ctx.read_table(Arc::new(replacement))?.collect().await?;
    collect(authorized.try_decode(&payload, &[], &task)?, task.clone()).await?;
    assert_eq!(
        snapshot
            .committed_fts_drop(&path, "text_idx", &intent)
            .await?,
        Some(0)
    );
    assert_eq!(
        publisher.table("articles").await?.version(),
        intent.read_version + 2
    );
    snapshot.prepare_drop_fts_index(&path, "text_idx").await?;
    Ok(())
}
