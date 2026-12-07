use super::*;

const DROP: &str = "CALL drop_fts_index('erica.public.orders', 'orders_body')";
const INDEXES: &str = "SELECT CAST(indexed_rows AS BIGINT) FROM fts_indexes('erica.public.orders')";
const EXACT: &str = "SELECT value FROM fts_search('erica.public.orders','body','burger')";
const FUZZY: &str = "SELECT value FROM fts_search('erica.public.orders','body','brger',1)";
const REQUEST: &str = "8e965f52-1d56-44ef-97df-6612fb3257a9";

struct DropWorker(LocalScopes);

#[tonic::async_trait]
impl ScanStorageResolver for DropWorker {
    async fn resolve(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve(scope, uri).await
    }

    async fn resolve_fts_index_drop(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve(scope, uri).await
    }
}

async fn seed_index(catalog: &LanceCatalog) -> Result<()> {
    let stock = LanceCatalog::open(catalog.root()).await?;
    let index = lance::FtsTable::create(
        &stock.table("orders").await?,
        "body".into(),
        "orders_body".into(),
    )?;
    SessionContext::new()
        .read_table(Arc::new(index))?
        .collect()
        .await?;
    Ok(())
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
async fn scoped_fts_drop_isolated_and_old_retry_preserves_replacement() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(100), check_drop()).await?
}

async fn check_drop() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    let (a_catalog, [db, schema, table, ..]) =
        seed_with_text(&a, "a", "only_a", 41, ALICE_ID, "burger").await?;
    let (b_catalog, _) = seed_with_text(&b, "b", "only_b", 73, BOB_ID, "burger").await?;
    seed_index(&a_catalog).await?;
    seed_index(&b_catalog).await?;
    let (a_version, b_version) = (version(&a_catalog).await?, version(&b_catalog).await?);
    let (mut services, scheduler) = cluster(
        root.path(),
        ExecutionExtensions::new()
            .with_scan_storage_resolver(DropWorker(LocalScopes([("a", a), ("b", b)]))),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let passwords = passwords(root.path())?;
    let base_config = || {
        ScopedReadConfig::new(
            passwords.clone(),
            FrontendTls {
                cert: tls.cert.clone(),
                key: tls.key.clone(),
            },
        )
    };
    let missing = FrontendServer::start_scoped_reads(
        base_config().with_drop_fts_index(),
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
    let mut receipt = None;
    for phase in 0..3 {
        let mut config = base_config()
            .with_local_write_journal("a", a_catalog.clone(), &journal_a)
            .with_local_write_journal("b", b_catalog.clone(), &journal_b);
        if phase > 0 {
            config = config.with_drop_fts_index();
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
        let mut reader = connect("a", "bob", BOB_PASSWORD).await?;
        let mut other = connect("b", "bob", BOB_PASSWORD).await?;
        let (initial_a, initial_b) = (ledger(&journal_a)?, ledger(&journal_b)?);
        match phase {
            0 => {
                owner.set_header("erica-request-id", REQUEST);
                expect_code(
                    owner.execute_update(DROP.into(), None).await,
                    Code::PermissionDenied,
                )?;
                assert_eq!(values_for_sql(&mut reader, FUZZY).await?, [41]);
                assert_eq!(version(&a_catalog).await?, a_version);
                assert_eq!(ledger(&journal_a)?, initial_a);
            }
            1 => {
                expect_code(
                    owner.execute_update(DROP.into(), None).await,
                    Code::InvalidArgument,
                )?;
                reader.set_header("erica-request-id", REQUEST);
                expect_code(
                    reader.execute_update(DROP.into(), None).await,
                    Code::PermissionDenied,
                )?;
                owner.set_header("erica-request-id", REQUEST);
                for unsupported in [
                    "CALL drop_fts_index('erica.public.orders', 'fixture_vector')",
                    "CALL drop_fts_index('erica.public.orders', 'missing')",
                    "CALL drop_fts_index('erica.public.orders_summary', 'orders_body')",
                    "CALL drop_fts_index('erica.public.orders', 'orders_body', true)",
                    "CALL drop_vector_index('erica.public.orders', 'fixture_vector')",
                    "CALL optimize_fts_index('erica.public.orders', 'orders_body')",
                    "CREATE INDEX another ON erica.public.orders USING INVERTED (body)",
                ] {
                    owner
                        .execute_update(unsupported.into(), None)
                        .await
                        .expect_err(unsupported);
                }
                assert_eq!(ledger(&journal_a)?, initial_a);
                owner.set_header(WAREHOUSE_HEADER, "b");
                assert_eq!(owner.execute_update(DROP.into(), None).await?, 0);
                assert_eq!(owner.execute_update(DROP.into(), None).await?, 0);
                assert!(values_for_sql(&mut reader, INDEXES).await?.is_empty());
                // Scoped SQL doesn't expose vector index inspection. Verify the
                // unrelated index in the same disposable dataset locally.
                let local = SessionContext::new();
                let stock = LanceCatalog::open(a_catalog.root()).await?;
                lance::register_fts(
                    &local,
                    vec![(
                        "erica.public.orders".into(),
                        Arc::new(stock.table("orders").await?),
                    )],
                );
                let vectors = local
                    .sql("SELECT index_name FROM vector_indexes('erica.public.orders')")
                    .await?
                    .collect()
                    .await?;
                let names = vectors[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .context("vector index names")?;
                assert_eq!(names.len(), 1);
                assert_eq!(names.value(0), "fixture_vector");
                assert_eq!(values_for_sql(&mut reader, EXACT).await?, [41]);
                values_for_sql(&mut reader, FUZZY)
                    .await
                    .expect_err("fuzzy search without index coverage");
                assert_eq!(version(&a_catalog).await?, a_version + 1);
                let durable = ledger(&journal_a)?;
                let decoded: serde_json::Value = serde_json::from_slice(&durable)?;
                let operations = decoded["operations"].as_object().context("operations")?;
                assert_eq!(operations.len(), 1);
                assert_eq!(operations.values().next().unwrap()["state"], "committed");
                receipt = Some(durable);
            }
            _ => {
                owner.set_header("erica-request-id", REQUEST);
                assert_eq!(owner.execute_update(DROP.into(), None).await?, 0);
                assert_eq!(values_for_sql(&mut reader, FUZZY).await?, [41]);
                assert_eq!(version(&a_catalog).await?, a_version + 2);
                assert_eq!(ledger(&journal_a)?, *receipt.as_ref().context("receipt")?);
            }
        }
        assert_eq!(values_for_sql(&mut other, INDEXES).await?, [1]);
        assert_eq!(values_for_sql(&mut other, FUZZY).await?, [73]);
        assert_eq!(version(&b_catalog).await?, b_version);
        assert_eq!(ledger(&journal_b)?, initial_b);
        drop((owner, reader, other));
        let _ = stop.send(());
        serving
            .join_next()
            .await
            .context("frontend not started")???;
        if phase == 1 {
            seed_index(&a_catalog).await?;
        }
    }
    services.shutdown().await;
    Ok(())
}
