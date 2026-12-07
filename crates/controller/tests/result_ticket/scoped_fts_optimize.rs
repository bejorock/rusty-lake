use super::*;

const OPTIMIZE: &str = "CALL optimize_fts_index('erica.public.orders', 'orders_body')";
const COVERAGE: &str =
    "SELECT CAST(unindexed_rows AS BIGINT) FROM fts_indexes('erica.public.orders')";
const EXACT: &str = "SELECT value FROM fts_search('erica.public.orders','body','burger')";
const FUZZY: &str = "SELECT value FROM fts_search('erica.public.orders','body','brger',1)";
const REQUEST: &str = "f2681d12-bf36-49ef-a24d-d186c86297c2";

struct OptimizeWorker(LocalScopes);

#[tonic::async_trait]
impl ScanStorageResolver for OptimizeWorker {
    async fn resolve(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve(scope, uri).await
    }

    async fn resolve_fts_index_optimize(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve(scope, uri).await
    }
}

async fn append(root: &str, value: i64) -> Result<()> {
    let catalog = Arc::new(LanceCatalog::open(root).await?);
    let ctx = SessionContext::new();
    catalog.register(&ctx).await?;
    ctx.sql(&format!(
        "INSERT INTO erica.public.orders VALUES ({value}, 'burger', [1.0, 0.0])"
    ))
    .await?
    .collect()
    .await?;
    Ok(())
}

async fn seed_index(catalog: &LanceCatalog, value: i64) -> Result<()> {
    let fixed = LanceCatalog::open(catalog.root()).await?;
    let index = lance::FtsTable::create(
        &fixed.table("orders").await?,
        "body".into(),
        "orders_body".into(),
    )?;
    SessionContext::new()
        .read_table(Arc::new(index))?
        .collect()
        .await?;
    append(catalog.root(), value).await
}

async fn version(catalog: &Arc<LanceCatalog>) -> Result<u64> {
    Ok(catalog
        .scoped_snapshot()
        .await?
        .prepare_append(&["erica", "public", "orders"].map(String::from))
        .await?
        .1
        .read_version)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_fts_optimization_isolated_and_replays_after_restart() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(100), check_optimization()).await?
}

async fn check_optimization() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    let (a_catalog, [db, schema, table, ..]) =
        seed_with_text(&a, "a", "only_a", 41, ALICE_ID, "garden").await?;
    let (b_catalog, _) = seed_with_text(&b, "b", "only_b", 73, BOB_ID, "garden").await?;
    seed_index(&a_catalog, 42).await?;
    seed_index(&b_catalog, 74).await?;
    let (a_version, b_version) = (version(&a_catalog).await?, version(&b_catalog).await?);
    let (mut services, scheduler) = cluster(
        root.path(),
        ExecutionExtensions::new()
            .with_scan_storage_resolver(OptimizeWorker(LocalScopes([("a", a), ("b", b)]))),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let passwords = passwords(root.path())?;
    let new_config = || {
        ScopedReadConfig::new(
            passwords.clone(),
            FrontendTls {
                cert: tls.cert.clone(),
                key: tls.key.clone(),
            },
        )
    };
    let missing = FrontendServer::start_scoped_reads(
        new_config().with_optimize_fts_index(),
        ExecutionExtensions::new(),
        |_, _| async { Ok(None) },
        |_, _| async { Ok(None) },
    )
    .await;
    assert!(missing
        .err()
        .context("journal is required")?
        .to_string()
        .contains("requires a local write journal"));
    let journal_a = root.path().join("journal-a");
    let journal_b = root.path().join("journal-b");
    let ledger = |path: &Path| std::fs::read(path.join("operations.json"));
    let mut recorded = None;
    for phase in 0..3 {
        let mut config = new_config()
            .with_local_write_journal("a", a_catalog.clone(), &journal_a)
            .with_local_write_journal("b", b_catalog.clone(), &journal_b);
        if phase > 0 {
            config = config.with_optimize_fts_index();
        }
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        config.execution_timeout = Duration::from_secs(25);
        let (a, b) = (a_catalog.clone(), b_catalog.clone());
        let server = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller: ExtensionCaller, name: String| {
                std::future::ready(Ok(match (caller.principal(), name.as_str()) {
                    (Some("alice"), "a") => Some((a.clone(), ALICE_ID)),
                    (Some("bob"), "a") => Some((a.clone(), BOB_ID)),
                    (Some("bob"), "b") => Some((b.clone(), BOB_ID)),
                    _ => None,
                }))
            },
            move |caller: ExtensionCaller, name: String| {
                std::future::ready(Ok(Some(match (caller.principal(), name.as_str()) {
                    (Some("alice"), _) => ScopedReadAccess::new(ALICE_ID),
                    (Some("bob"), "a") => ScopedReadAccess::new(BOB_ID)
                        .with_usage(db)
                        .with_usage(schema)
                        .with_select(table),
                    _ => ScopedReadAccess::new(BOB_ID),
                })))
            },
        )
        .await?;
        let endpoint = endpoint(&server, ca.clone())?;
        let (stop, closed) = tokio::sync::oneshot::channel();
        let mut serving = tokio::task::JoinSet::new();
        serving.spawn(server.serve(async {
            let _ = closed.await;
        }));
        let connect = |name, user, password| {
            let endpoint = endpoint.clone();
            async move {
                let mut client = Client::new(endpoint.connect().await?);
                client.set_header(WAREHOUSE_HEADER, name);
                client.handshake(user, password).await?;
                Ok::<_, anyhow::Error>(client)
            }
        };
        let mut owner = connect("a", "alice", ALICE_PASSWORD).await?;
        let mut read_only = connect("a", "bob", BOB_PASSWORD).await?;
        let mut other = connect("b", "bob", BOB_PASSWORD).await?;
        assert_eq!(values_for_sql(&mut other, COVERAGE).await?, [1]);
        let (initial_a, initial_b) = (ledger(&journal_a)?, ledger(&journal_b)?);
        match phase {
            0 => {
                owner.set_header("erica-request-id", REQUEST);
                expect_code(
                    owner.execute_update(OPTIMIZE.into(), None).await,
                    Code::PermissionDenied,
                )?;
                assert_eq!(values_for_sql(&mut read_only, COVERAGE).await?, [1]);
                values_for_sql(&mut read_only, FUZZY)
                    .await
                    .expect_err("uncovered snapshot allowed fuzzy search");
                assert_eq!(version(&a_catalog).await?, a_version);
                assert_eq!(ledger(&journal_a)?, initial_a);
            }
            1 => {
                expect_code(
                    owner.execute_update(OPTIMIZE.into(), None).await,
                    Code::InvalidArgument,
                )?;
                read_only.set_header("erica-request-id", REQUEST);
                expect_code(
                    read_only.execute_update(OPTIMIZE.into(), None).await,
                    Code::PermissionDenied,
                )?;
                owner.set_header("erica-request-id", REQUEST);
                for unsupported in [
                    "CALL optimize_fts_index('erica.public.orders', 'fixture_vector')",
                    "CALL optimize_fts_index('erica.public.orders', 'missing_index')",
                    "CALL optimize_fts_index('erica.public.orders_summary', 'orders_body')",
                    "CALL optimize_fts_index('erica.public.orders', 'orders_body', 2)",
                    "CALL drop_fts_index('erica.public.orders', 'orders_body')",
                    "CALL optimize_vector_index('erica.public.orders', 'fixture_vector')",
                    "CREATE INDEX new_index ON erica.public.orders USING INVERTED (body)",
                ] {
                    owner
                        .execute_update(unsupported.into(), None)
                        .await
                        .expect_err(unsupported);
                }
                assert_eq!(ledger(&journal_a)?, initial_a);
                owner.set_header(WAREHOUSE_HEADER, "b");
                assert_eq!(owner.execute_update(OPTIMIZE.into(), None).await?, 0);
                assert_eq!(owner.execute_update(OPTIMIZE.into(), None).await?, 0);
                assert_eq!(values_for_sql(&mut read_only, COVERAGE).await?, [0]);
                assert_eq!(values_for_sql(&mut read_only, EXACT).await?, [42]);
                assert_eq!(values_for_sql(&mut read_only, FUZZY).await?, [42]);
                assert_eq!(version(&a_catalog).await?, a_version + 1);
                let durable = ledger(&journal_a)?;
                let decoded: serde_json::Value = serde_json::from_slice(&durable)?;
                let operations = decoded["operations"].as_object().context("operations")?;
                assert_eq!(operations.len(), 1);
                assert_eq!(operations.values().next().unwrap()["state"], "committed");
                recorded = Some(durable);
            }
            _ => {
                owner.set_header("erica-request-id", REQUEST);
                assert_eq!(values_for_sql(&mut read_only, COVERAGE).await?, [1]);
                assert_eq!(owner.execute_update(OPTIMIZE.into(), None).await?, 0);
                assert_eq!(version(&a_catalog).await?, a_version + 2);
                assert_eq!(values_for_sql(&mut read_only, COVERAGE).await?, [1]);
                assert_eq!(ledger(&journal_a)?, *recorded.as_ref().context("receipt")?);
            }
        }
        assert_eq!(values_for_sql(&mut other, COVERAGE).await?, [1]);
        assert_eq!(version(&b_catalog).await?, b_version);
        assert_eq!(ledger(&journal_b)?, initial_b);
        drop((owner, read_only, other));
        let _ = stop.send(());
        serving
            .join_next()
            .await
            .context("frontend not started")???;
        if phase == 1 {
            // A later append leaves real work for an incorrectly resubmitted optimize.
            append(a_catalog.root(), 43).await?;
        }
    }
    services.shutdown().await;
    Ok(())
}
