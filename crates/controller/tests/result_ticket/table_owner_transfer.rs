use super::*;

const TRANSFER: &str = "ALTER TABLE erica.public.orders OWNER TO USER bob";
const READ: &str = "SELECT value FROM erica.public.orders";
const REQUEST: &str = "erica-request-id";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_table_ownership_transfer_isolated_and_replays_only_a_receipt() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), check()).await?
}

async fn check() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    let (catalog_a, db_a, schema_a, table_a) = seed_orders(&a, "a", 41, ALICE_ID).await?;
    let (catalog_b, db_b, schema_b, _) = seed_orders(&b, "b", 73, ALICE_ID).await?;
    let path = lance::resolved_path("erica", "public", "orders");
    let initial_a = catalog_a.scoped_snapshot().await?.version();
    let initial_b = catalog_b.scoped_snapshot().await?.version();
    let initial_b_owner = catalog_b.scoped_snapshot().await?.ownership().relations[&path];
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
    let rejected = FrontendServer::start_scoped_reads(
        new_config().with_table_owner_transfer(|_, _| std::future::ready(Ok(None))),
        ExecutionExtensions::new(),
        |_, _| std::future::ready(Ok(None)),
        |_, _| std::future::ready(Ok(None)),
    )
    .await;
    assert!(rejected
        .err()
        .context("owner transfer started without a journal source")?
        .to_string()
        .contains("Table ownership transfer requires a local write journal"));

    let (mut services, scheduler) = cluster(
        root.path(),
        ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([("a", a), ("b", b)])),
    )
    .await?;
    let journal_a = root.path().join("owner-a");
    let journal_b = root.path().join("owner-b");
    let request = Uuid::new_v4().to_string();
    let mut receipt = None;
    for phase in 0..3 {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut config = new_config()
            .with_local_write_journal("a", catalog_a.clone(), &journal_a)
            .with_local_write_journal("b", catalog_b.clone(), &journal_b);
        if phase > 0 {
            let calls = calls.clone();
            config = config.with_table_owner_transfer(move |warehouse, user| {
                calls.fetch_add(1, Ordering::SeqCst);
                // The recipient need not still be available to retrieve a receipt.
                std::future::ready(Ok(
                    (phase == 1 && warehouse == "a" && user == "bob").then_some(BOB_ID)
                ))
            });
        }
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        config.execution_timeout = Duration::from_secs(15);
        let (a, b) = (catalog_a.clone(), catalog_b.clone());
        let frontend = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller: ExtensionCaller, warehouse: String| {
                std::future::ready(Ok(match (caller.principal(), warehouse.as_str()) {
                    (Some("alice"), "a") => Some((a.clone(), ALICE_ID)),
                    (Some("alice"), "b") => Some((b.clone(), ALICE_ID)),
                    (Some("alice"), "no-journal") => Some((a.clone(), ALICE_ID)),
                    (Some("bob"), "a") => Some((a.clone(), BOB_ID)),
                    _ => None,
                }))
            },
            move |caller: ExtensionCaller, warehouse: String| {
                let access = if caller.principal() == Some("alice") {
                    ScopedReadAccess::new(ALICE_ID)
                } else {
                    let (db, schema) = if warehouse == "a" {
                        (db_a, schema_a)
                    } else {
                        (db_b, schema_b)
                    };
                    ScopedReadAccess::new(BOB_ID)
                        .with_usage(db)
                        .with_usage(schema)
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
        let a_ledger = journal_a.join("operations.json");
        if phase == 0 {
            alice.set_header(REQUEST, &request);
            expect_code(
                alice.execute_update(TRANSFER.into(), None).await,
                Code::PermissionDenied,
            )?;
        } else if phase == 1 {
            let before = std::fs::read(&a_ledger)?;
            let mut bob = connect("a", "bob", BOB_PASSWORD).await?;
            let mut alice_b = connect("b", "alice", ALICE_PASSWORD).await?;
            let before_b = std::fs::read(journal_b.join("operations.json"))?;
            let mut read_only = connect("no-journal", "alice", ALICE_PASSWORD).await?;
            read_only.set_header(REQUEST, &request);
            expect_code(
                read_only.execute_update(TRANSFER.into(), None).await,
                Code::PermissionDenied,
            )?;
            expect_code(
                alice.execute_update(TRANSFER.into(), None).await,
                Code::InvalidArgument,
            )?;
            let ticket = alice.execute(READ.into(), None).await?.endpoint[0]
                .ticket
                .clone()
                .unwrap();
            expect_code(bob.execute(READ.into(), None).await, Code::InvalidArgument)?;
            alice.set_header(REQUEST, &request);
            bob.set_header(REQUEST, &request);
            alice_b.set_header(REQUEST, &request);
            expect_code(
                bob.execute_update(TRANSFER.into(), None).await,
                Code::PermissionDenied,
            )?;
            assert_eq!(
                calls.load(Ordering::SeqCst),
                0,
                "nonowners cannot look up recipients"
            );
            expect_code(
                alice_b.execute_update(TRANSFER.into(), None).await,
                Code::PermissionDenied,
            )?;
            expect_code(
                alice
                    .execute_update(TRANSFER.replace("USER bob", "ROLE bob"), None)
                    .await,
                Code::Unimplemented,
            )?;
            expect_code(
                alice
                    .execute_update(TRANSFER.replace("USER bob", "USER missing"), None)
                    .await,
                Code::PermissionDenied,
            )?;
            assert_eq!(std::fs::read(&a_ledger)?, before);
            alice.set_header(WAREHOUSE_HEADER, "b");
            assert_eq!(alice.execute_update(TRANSFER.into(), None).await?, 0);
            expect_code(alice.do_get(ticket).await, Code::PermissionDenied)?;
            expect_code(
                alice.execute(READ.into(), None).await,
                Code::InvalidArgument,
            )?;
            assert_eq!(values_for_sql(&mut bob, READ).await?, [41]);
            assert_eq!(values_for_sql(&mut alice_b, READ).await?, [73]);
            expect_code(
                bob.execute_update(TRANSFER.into(), None).await,
                Code::PermissionDenied,
            )?;
            assert_eq!(std::fs::read(journal_b.join("operations.json"))?, before_b);
            receipt = Some(std::fs::read(&a_ledger)?);
        } else {
            alice.set_header(REQUEST, &request);
            assert_eq!(alice.execute_update(TRANSFER.into(), None).await?, 0);
            expect_code(
                alice
                    .execute_update(TRANSFER.replace("USER bob", "USER missing"), None)
                    .await,
                Code::InvalidArgument,
            )?;
            assert_eq!(&std::fs::read(&a_ledger)?, receipt.as_ref().unwrap());
            assert_eq!(
                calls.load(Ordering::SeqCst),
                0,
                "receipt must not look up the new owner"
            );
            alice.set_header(REQUEST, Uuid::new_v4().to_string());
            expect_code(
                alice.execute_update(TRANSFER.into(), None).await,
                Code::PermissionDenied,
            )?;
        }
        drop(alice);
        let _ = stop.send(());
        serving.join_next().await.context("frontend missing")???;
    }
    let after = catalog_a.scoped_snapshot().await?;
    assert_eq!(after.version(), initial_a + 1);
    assert_eq!(
        after.ownership().relations[&path].1,
        Some(NamespaceIdentity {
            id: table_a,
            owner: NamespaceOwner::User(BOB_ID),
        })
    );
    let other = catalog_b.scoped_snapshot().await?;
    assert_eq!(other.version(), initial_b);
    assert_eq!(other.ownership().relations[&path], initial_b_owner);
    services.shutdown().await;
    Ok(())
}
