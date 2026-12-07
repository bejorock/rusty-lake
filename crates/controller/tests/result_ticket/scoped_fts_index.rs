use super::*;

const CREATE: &str = "CREATE INDEX orders_body ON erica.public.orders USING INVERTED (body)";
const EXACT: &str = "SELECT value FROM fts_search('erica.public.orders','body','burger')";
const TYPO: &str = "SELECT value FROM fts_search('erica.public.orders','body','brger')";
const FUZZY: &str = "SELECT value FROM fts_search('erica.public.orders','body','brger',1)";
const LIST: &str = "SELECT index_name FROM fts_indexes('erica.public.orders')";
const COVERAGE: &str =
    "SELECT CAST(indexed_rows AS BIGINT) FROM fts_indexes('erica.public.orders')";
const REQUEST: &str = "348132ff-b162-4bfd-a963-31023ef2a2eb";

struct IndexWorker(LocalScopes);

#[tonic::async_trait]
impl ScanStorageResolver for IndexWorker {
    async fn resolve(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve(scope, uri).await
    }

    async fn resolve_fts_index_create(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve(scope, uri).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_fts_index_creation_isolated_and_replays_without_rebuilding() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(90), check_index_creation()).await?
}

async fn check_index_creation() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    let (catalog_a, [db, schema, table, ..]) =
        seed_with_text(&a, "a", "only_a", 41, ALICE_ID, "burger").await?;
    let (catalog_b, _) = seed_with_text(&b, "b", "only_b", 73, BOB_ID, "burger").await?;
    let path = ["erica", "public", "orders"].map(String::from);
    let version = |catalog: Arc<LanceCatalog>| {
        let path = path.clone();
        async move {
            Ok::<_, anyhow::Error>(
                catalog
                    .scoped_snapshot()
                    .await?
                    .prepare_append(&path)
                    .await?
                    .1
                    .read_version,
            )
        }
    };
    let (before_a, before_b) = (
        version(catalog_a.clone()).await?,
        version(catalog_b.clone()).await?,
    );
    let (mut services, scheduler) = cluster(
        root.path(),
        ExecutionExtensions::new()
            .with_scan_storage_resolver(IndexWorker(LocalScopes([("a", a), ("b", b)]))),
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
    let missing_journal = FrontendServer::start_scoped_reads(
        new_config().with_create_fts_index(),
        ExecutionExtensions::new(),
        |_, _| std::future::ready(Ok(None)),
        |_, _| std::future::ready(Ok(None)),
    )
    .await;
    assert!(missing_journal
        .err()
        .context("expected a journal requirement")?
        .to_string()
        .contains("Scoped FTS index creation requires a local write journal"));

    let journal_a = root.path().join("index-a");
    let journal_b = root.path().join("index-b");
    let ledger = |path: &Path| std::fs::read(path.join("operations.json"));
    let mut recorded = None;
    for phase in 0..3 {
        let mut config = new_config()
            .with_local_write_journal("a", catalog_a.clone(), &journal_a)
            .with_local_write_journal("b", catalog_b.clone(), &journal_b);
        if phase != 0 {
            config = config.with_create_fts_index();
        }
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        config.execution_timeout = Duration::from_secs(20);
        let (a, b) = (catalog_a.clone(), catalog_b.clone());
        let server = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller: ExtensionCaller, warehouse: String| {
                std::future::ready(Ok(match (caller.principal(), warehouse.as_str()) {
                    (Some("alice"), "a" | "a-read") => Some((a.clone(), ALICE_ID)),
                    (Some("bob"), "a") => Some((a.clone(), BOB_ID)),
                    (Some("bob"), "b") => Some((b.clone(), BOB_ID)),
                    _ => None,
                }))
            },
            move |caller: ExtensionCaller, warehouse: String| {
                std::future::ready(Ok(Some(match (caller.principal(), warehouse.as_str()) {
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
        let connect = |warehouse, user, password| {
            let endpoint = endpoint.clone();
            async move {
                let mut client = Client::new(endpoint.connect().await?);
                client.set_header(WAREHOUSE_HEADER, warehouse);
                client.handshake(user, password).await?;
                Ok::<_, anyhow::Error>(client)
            }
        };
        let mut alice = connect("a", "alice", ALICE_PASSWORD).await?;
        let mut bob_a = connect("a", "bob", BOB_PASSWORD).await?;
        let mut bob_b = connect("b", "bob", BOB_PASSWORD).await?;
        let initial_a = ledger(&journal_a)?;
        let initial_b = ledger(&journal_b)?;
        if phase == 0 {
            alice.set_header("erica-request-id", REQUEST);
            expect_code(
                alice.execute_update(CREATE.into(), None).await,
                Code::PermissionDenied,
            )?;
            assert_eq!(ledger(&journal_a)?, initial_a);
            assert_eq!(version(catalog_a.clone()).await?, before_a);
            values_for_sql(&mut bob_a, FUZZY)
                .await
                .expect_err("fuzzy search requires an inverted index");
        } else if phase == 1 {
            expect_code(
                alice.execute_update(CREATE.into(), None).await,
                Code::InvalidArgument,
            )?;
            bob_a.set_header("erica-request-id", REQUEST);
            expect_code(
                bob_a.execute_update(CREATE.into(), None).await,
                Code::PermissionDenied,
            )?;
            let mut no_journal = connect("a-read", "alice", ALICE_PASSWORD).await?;
            no_journal.set_header("erica-request-id", REQUEST);
            expect_code(
                no_journal.execute_update(CREATE.into(), None).await,
                Code::PermissionDenied,
            )?;
            alice.set_header("erica-request-id", REQUEST);
            for sql in [
                "CREATE INDEX bad ON erica.public.orders USING INVERTED (value)",
                "CREATE INDEX bad ON erica.public.orders USING INVERTED (body DESC)",
                "CREATE INDEX IF NOT EXISTS bad ON erica.public.orders USING INVERTED (body)",
                "CREATE INDEX vector_idx ON erica.public.orders USING IVF_FLAT (embedding) WITH (num_partitions = 1)",
                "CREATE INDEX bad ON erica.public.orders_summary USING INVERTED (body)",
                "CALL drop_fts_index('erica.public.orders','fixture_vector')",
            ] {
                alice.execute_update(sql.into(), None).await.expect_err(sql);
            }
            assert_eq!(ledger(&journal_a)?, initial_a);
            alice.set_header(WAREHOUSE_HEADER, "b"); // Per-RPC header cannot route a write.
            assert_eq!(alice.execute_update(CREATE.into(), None).await?, 0);
            assert_eq!(alice.execute_update(CREATE.into(), None).await?, 0);
            let durable = ledger(&journal_a)?;
            let state: serde_json::Value = serde_json::from_slice(&durable)?;
            let operations = state["operations"]
                .as_object()
                .context("journal operations")?;
            assert_eq!(operations.len(), 1);
            let entry = operations.values().next().unwrap();
            assert_eq!(entry["state"], "committed");
            assert_eq!(entry["rows"], 0);
            alice.set_header("erica-request-id", Uuid::new_v4().to_string());
            expect_code(
                alice.execute_update(CREATE.into(), None).await,
                Code::InvalidArgument,
            )?;
            assert_eq!(ledger(&journal_a)?, durable);
            recorded = Some(durable);
        } else {
            alice.set_header("erica-request-id", REQUEST);
            assert_eq!(alice.execute_update(CREATE.into(), None).await?, 0);
            assert_eq!(ledger(&journal_a)?, *recorded.as_ref().unwrap());
            expect_code(
                bob_a.execute_update(CREATE.into(), None).await,
                Code::InvalidArgument,
            )?;
        }
        if phase != 0 {
            assert_eq!(values_for_sql(&mut bob_a, EXACT).await?, [41]);
            assert!(values_for_sql(&mut bob_a, TYPO).await?.is_empty());
            assert_eq!(values_for_sql(&mut bob_a, FUZZY).await?, [41]);
            let ticket = issue(&mut bob_a, LIST).await?;
            assert_eq!(text_column(&mut bob_a, ticket, 0).await?, ["orders_body"]);
            assert_eq!(values_for_sql(&mut bob_a, COVERAGE).await?, [1]);
            if phase == 2 {
                let mut without_journal = connect("a-read", "alice", ALICE_PASSWORD).await?;
                assert_eq!(values_for_sql(&mut without_journal, COVERAGE).await?, [1]);
            }
            assert_eq!(version(catalog_a.clone()).await?, before_a + 1);
        } else {
            let ticket = issue(&mut bob_a, LIST).await?;
            assert!(text_column(&mut bob_a, ticket, 0).await?.is_empty());
        }
        assert_eq!(values_for_sql(&mut bob_b, EXACT).await?, [73]);
        let isolated = issue(&mut bob_b, LIST).await?;
        assert!(text_column(&mut bob_b, isolated, 0).await?.is_empty());
        assert_eq!(version(catalog_b.clone()).await?, before_b);
        assert_eq!(ledger(&journal_b)?, initial_b);
        drop((alice, bob_a, bob_b));
        let _ = stop.send(());
        serving
            .join_next()
            .await
            .context("frontend not started")???;
    }
    services.shutdown().await;
    Ok(())
}
