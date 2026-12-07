use super::*;

const DELETE: &str = "DELETE FROM erica.public.orders WHERE value >= 41 AND value < 43";
const NO_MATCH: &str = "DELETE FROM erica.public.orders WHERE value = 999";
const READ: &str = "SELECT value FROM erica.public.orders";
const REQUEST: &str = "cb11fddd-5f13-4912-a95d-17f06a2170b2";
const ZERO_REQUEST: &str = "1a32a79f-8660-4387-90f1-3c45ed82eb40";
const USAGE: u8 = 1;
const REMOVE: u8 = 2;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_filtered_delete_isolated_and_replays_after_restart() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(90), check_filtered_delete()).await?
}

pub(super) struct LocalDeleteScopes(pub(super) LocalScopes);

#[tonic::async_trait]
impl ScanStorageResolver for LocalDeleteScopes {
    async fn resolve(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve(scope, uri).await
    }

    async fn resolve_append(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve_append(scope, uri).await
    }

    async fn resolve_delete(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve(scope, uri).await
    }
}

async fn orders(client: &mut Client) -> Result<Vec<i64>> {
    let mut rows = values_for_sql(client, READ).await?;
    rows.sort_unstable();
    Ok(rows)
}

async fn check_filtered_delete() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    let (catalog_a, db_a, schema_a, orders_a) =
        seed_orders_values(&a, "a", vec![41, 42, 43], ALICE_ID).await?;
    let (catalog_b, ..) = seed_orders_values(&b, "b", vec![41, 73], BOB_ID).await?;
    let path = ["erica", "public", "orders"].map(String::from);
    let (mut services, scheduler) = cluster(
        root.path(),
        ExecutionExtensions::new()
            .with_scan_storage_resolver(LocalDeleteScopes(LocalScopes([("a", a), ("b", b)]))),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let passwords = passwords(root.path())?;
    let tls_config = || FrontendTls {
        cert: tls.cert.clone(),
        key: tls.key.clone(),
    };
    let rejected = FrontendServer::start_scoped_reads(
        ScopedReadConfig::new(passwords.clone(), tls_config()).with_delete(),
        ExecutionExtensions::new(),
        |_, _| std::future::ready(Ok(None)),
        |_, _| std::future::ready(Ok(None)),
    )
    .await;
    assert!(rejected
        .err()
        .context("scoped DELETE started without a journal source")?
        .to_string()
        .contains("Scoped DELETE requires a local write journal"));
    let grant = Arc::new(AtomicU8::new(USAGE | REMOVE));
    let journal_a = root.path().join("delete-a");
    let journal_b = root.path().join("delete-b");
    let ledger = |path: &Path| std::fs::read(path.join("operations.json"));
    let mut recorded = None;
    for phase in 0..3 {
        let mut config = ScopedReadConfig::new(passwords.clone(), tls_config())
            .with_local_write_journal("a", catalog_a.clone(), &journal_a)
            .with_local_write_journal("b", catalog_b.clone(), &journal_b);
        if phase != 0 {
            config = config.with_delete().with_insert_values();
        }
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        config.execution_timeout = Duration::from_secs(20);
        let (a, b, grants) = (catalog_a.clone(), catalog_b.clone(), grant.clone());
        let frontend = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller: ExtensionCaller, warehouse: String| {
                std::future::ready(Ok(match (caller.principal(), warehouse.as_str()) {
                    (Some("bob"), "a" | "a-read") => Some((a.clone(), BOB_ID)),
                    (Some("bob"), "b") => Some((b.clone(), BOB_ID)),
                    (Some("alice"), "a") => Some((a.clone(), ALICE_ID)),
                    _ => None,
                }))
            },
            move |caller: ExtensionCaller, warehouse: String| {
                let access = if caller.principal() == Some("alice") {
                    ScopedReadAccess::new(ALICE_ID)
                } else {
                    let mut access = ScopedReadAccess::new(BOB_ID);
                    if warehouse != "b" {
                        let bits = grants.load(Ordering::SeqCst);
                        if bits & USAGE != 0 {
                            access = access.with_usage(db_a).with_usage(schema_a);
                        }
                        if bits & REMOVE != 0 {
                            access = access.with_delete(orders_a);
                        } else {
                            access = access.with_select(orders_a);
                        }
                    }
                    access
                };
                std::future::ready(Ok(Some(access)))
            },
        )
        .await?;
        let endpoint = endpoint(&frontend, ca.clone())?;
        let (stop, closed) = tokio::sync::oneshot::channel();
        let mut serving = tokio::task::JoinSet::new();
        serving.spawn(frontend.serve(async {
            let _ = closed.await;
        }));
        let login = |warehouse, user, password| {
            let endpoint = endpoint.clone();
            async move {
                let mut client = Client::new(endpoint.connect().await?);
                client.set_header(WAREHOUSE_HEADER, warehouse);
                client.handshake(user, password).await?;
                Ok::<_, anyhow::Error>(client)
            }
        };
        let mut alice = login("a", "alice", ALICE_PASSWORD).await?;
        let mut bob_a = login("a", "bob", BOB_PASSWORD).await?;
        let mut bob_b = login("b", "bob", BOB_PASSWORD).await?;
        bob_a.set_header(WAREHOUSE_HEADER, "b"); // Only handshake binds the warehouse.
        let b_before = ledger(&journal_b)?;
        let a_before = ledger(&journal_a)?;
        let table_version = || async {
            Ok::<_, anyhow::Error>(
                catalog_a
                    .scoped_snapshot()
                    .await?
                    .prepare_append(&path)
                    .await?
                    .1
                    .read_version,
            )
        };

        if phase == 0 {
            assert_eq!(namespace_sql_info(&mut bob_a).await?, [true, false, false]);
            bob_a.set_header("erica-request-id", REQUEST);
            expect_code(
                bob_a.execute_update(DELETE.into(), None).await,
                Code::PermissionDenied,
            )?;
            assert_eq!(orders(&mut alice).await?, [41, 42, 43]);
            assert_eq!(ledger(&journal_a)?, a_before);
        } else if phase == 1 {
            assert_eq!(namespace_sql_info(&mut bob_a).await?, [false, false, false]);
            expect_code(
                bob_a.execute_update(DELETE.into(), None).await,
                Code::InvalidArgument,
            )?;
            bob_a.set_header("erica-request-id", REQUEST);
            let mut no_journal = login("a-read", "bob", BOB_PASSWORD).await?;
            no_journal.set_header("erica-request-id", REQUEST);
            expect_code(
                no_journal.execute_update(DELETE.into(), None).await,
                Code::PermissionDenied,
            )?;
            for bits in [USAGE, REMOVE] {
                grant.store(bits, Ordering::SeqCst);
                expect_code(
                    bob_a.execute_update(DELETE.into(), None).await,
                    Code::PermissionDenied,
                )?;
            }
            grant.store(USAGE | REMOVE, Ordering::SeqCst);
            expect_code(
                bob_a.execute(READ.into(), None).await,
                Code::InvalidArgument,
            )?;
            for sql in [
                "DELETE FROM erica.public.orders",
                "DELETE FROM erica.public.orders WHERE true",
                "DELETE FROM erica.public.orders WHERE value = 41 OR true",
                "DELETE FROM erica.public.orders WHERE abs(value) = 41",
                "DELETE FROM erica.public.orders WHERE value IN (SELECT value FROM erica.public.orders)",
                "DELETE FROM erica.public.orders USING erica.public.other WHERE value = 41",
                "DELETE FROM erica.public.orders WHERE value = 41 RETURNING value",
                "DELETE FROM erica.public.orders WHERE value = 41 LIMIT 1",
                "DELETE FROM erica.public.orders WHERE value = 41; SELECT 1",
                "DELETE FROM erica.public.orders WHERE value = $1",
                "DELETE FROM erica.public.orders WHERE missing = 41",
            ] {
                bob_a.execute_update(sql.into(), None).await.expect_err(sql);
            }
            let oversized = format!("{DELETE}{}", " AND value = 41".repeat(500));
            expect_code(
                bob_a.execute_update(oversized, None).await,
                Code::InvalidArgument,
            )?;
            assert_eq!(ledger(&journal_a)?, a_before);
            assert_eq!(table_version().await?, 1);
            assert_eq!(orders(&mut bob_b).await?, [41, 73]);
            assert_eq!(bob_a.execute_update(DELETE.into(), None).await?, 2);
            assert_eq!(bob_a.execute_update(DELETE.into(), None).await?, 2);
            assert_eq!(orders(&mut alice).await?, [43]);
            assert_eq!(orders(&mut bob_b).await?, [41, 73]);
            assert_eq!(table_version().await?, 2);
            assert_eq!(ledger(&journal_b)?, b_before);
            expect_code(
                bob_a.execute_update(NO_MATCH.into(), None).await,
                Code::InvalidArgument,
            )?;
            alice.set_header("erica-request-id", REQUEST);
            expect_code(
                alice.execute_update(DELETE.into(), None).await,
                Code::PermissionDenied,
            )?;
            bob_a.set_header("erica-request-id", ZERO_REQUEST);
            assert_eq!(bob_a.execute_update(NO_MATCH.into(), None).await?, 0);
            assert_eq!(table_version().await?, 3);
            // This newly appended row would be lost by erroneously executing
            // the old predicate again after restarting the frontend.
            alice.set_header("erica-request-id", Uuid::new_v4().to_string());
            assert_eq!(
                alice
                    .execute_update("INSERT INTO erica.public.orders VALUES (41)".into(), None)
                    .await?,
                1
            );
            recorded = Some((ledger(&journal_a)?, ledger(&journal_b)?));
        } else {
            let (a_recorded, b_recorded) = recorded.as_ref().unwrap();
            assert_eq!(&a_before, a_recorded);
            assert_eq!(&b_before, b_recorded);
            bob_a.set_header("erica-request-id", REQUEST);
            grant.store(USAGE, Ordering::SeqCst);
            expect_code(
                bob_a.execute_update(DELETE.into(), None).await,
                Code::PermissionDenied,
            )?;
            grant.store(USAGE | REMOVE, Ordering::SeqCst);
            assert_eq!(bob_a.execute_update(DELETE.into(), None).await?, 2);
            bob_a.set_header("erica-request-id", ZERO_REQUEST);
            assert_eq!(bob_a.execute_update(NO_MATCH.into(), None).await?, 0);
            assert_eq!(orders(&mut bob_b).await?, [41, 73]);
            assert_eq!(&ledger(&journal_a)?, a_recorded);
            assert_eq!(&ledger(&journal_b)?, b_recorded);
            assert_eq!(table_version().await?, 4);
            // Verify the reinserted row is still on disk. The restart check
            // need not depend on unrelated multi-fragment result delivery.
            let ctx = SessionContext::new();
            let local = LanceCatalog::open(catalog_a.root()).await?;
            let batches = ctx
                .read_table(Arc::new(local.table_at(&path).await?))?
                .collect()
                .await?;
            let mut kept: Vec<_> = batches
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
                .collect();
            kept.sort_unstable();
            assert_eq!(kept, [41, 43]);
        }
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
