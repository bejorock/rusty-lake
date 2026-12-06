use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_drop_namespace_is_empty_only_and_replays_the_original() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), check_namespace_drop()).await?
}

async fn check_namespace_drop() -> Result<()> {
    const DROP: &str = "DROP NAMESPACE inventory.archive";
    const REQUEST: &str = "79492e88-65d3-40ec-8bb3-fcaea130fd52";
    const READ: &str = "SELECT value FROM erica.public.orders";
    const USAGE: u8 = 1;
    const ROLE: u8 = 2;
    let root = tempfile::tempdir()?;
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    let (catalog_a, ..) = seed_orders(&a, "a", 41, BOB_ID).await?;
    let (catalog_b, ..) = seed_orders(&b, "b", 73, BOB_ID).await?;
    let role = Uuid::new_v4();
    let bob = NamespaceOwner::User(BOB_ID);
    let alice = NamespaceOwner::User(ALICE_ID);
    let archive: Vec<String> = ["inventory", "archive"].map(String::from).into();
    seed_namespace(&catalog_a, &["inventory"], bob).await?;
    let a_archive = seed_namespace(&catalog_a, &["inventory", "archive"], bob).await?;
    let parent = seed_namespace(&catalog_b, &["inventory"], alice).await?;
    let original = seed_namespace(
        &catalog_b,
        &["inventory", "archive"],
        NamespaceOwner::Role(role),
    )
    .await?;
    for name in ["table_area", "view_area", "child_area"] {
        seed_namespace(&catalog_b, &["inventory", name], original.owner).await?;
    }
    seed_namespace(
        &catalog_b,
        &["inventory", "child_area", "hidden_child"],
        alice,
    )
    .await?;
    let snapshot = catalog_b.scoped_snapshot().await?;
    let table = CatalogChange::CreateOwnedTable {
        path: ["inventory", "table_area", "hidden_table"]
            .map(String::from)
            .into(),
        if_not_exists: false,
        identity: NamespaceIdentity::new(alice),
    };
    let intent = snapshot.prepare_create_table(&table).await?;
    snapshot
        .publish_create_table(
            &intent,
            &table,
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )])),
        )
        .await?;
    let snapshot = catalog_b.scoped_snapshot().await?;
    let view = CatalogChange::CreateView {
        path: ["inventory", "view_area", "hidden_view"]
            .map(String::from)
            .into(),
        definition: lance::ViewDefinition {
            query: READ.into(),
            dependencies: [lance::resolved_path("erica", "public", "orders")].into(),
            root_resolution: true,
            identity: Some(NamespaceIdentity::new(alice)),
        },
    };
    let intent = snapshot.prepare_create_view(&view).await?;
    snapshot.publish_create_view(&intent, &view).await?;
    let a_version = catalog_a.scoped_snapshot().await?.version();
    let b_version = catalog_b.scoped_snapshot().await?.version();
    let (mut services, scheduler) = cluster(
        root.path(),
        ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([("a", a), ("b", b)])),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let passwords = passwords(root.path())?;
    let no_journal = ScopedReadConfig::new(
        passwords.clone(),
        FrontendTls {
            cert: tls.cert.clone(),
            key: tls.key.clone(),
        },
    )
    .with_drop_namespace();
    let rejected_start = FrontendServer::start_scoped_reads(
        no_journal,
        ExecutionExtensions::new(),
        |_, _| std::future::ready(Ok(None)),
        |_, _| std::future::ready(Ok(None)),
    )
    .await;
    assert!(rejected_start
        .err()
        .context("DROP NAMESPACE started without a journal source")?
        .to_string()
        .contains("Scoped namespace deletion requires a local write journal"));
    let access = Arc::new(AtomicU8::new(USAGE | ROLE));
    let journal_a = root.path().join("namespace-drop-a");
    let journal_b = root.path().join("namespace-drop-b");
    let mut a_ledger = None;
    for phase in 0..3 {
        let replacement = if phase == 2 {
            Some(seed_namespace(&catalog_b, &["inventory", "archive"], original.owner).await?)
        } else {
            None
        };
        let mut config = ScopedReadConfig::new(
            passwords.clone(),
            FrontendTls {
                cert: tls.cert.clone(),
                key: tls.key.clone(),
            },
        )
        .with_local_write_journal("a", catalog_a.clone(), &journal_a)
        .with_local_write_journal("b", catalog_b.clone(), &journal_b);
        if phase > 0 {
            config = config.with_drop_namespace();
        }
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        config.execution_timeout = Duration::from_secs(10);
        let (a, b, grants) = (catalog_a.clone(), catalog_b.clone(), access.clone());
        let frontend = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller: ExtensionCaller, warehouse: String| {
                std::future::ready(Ok(match (caller.principal(), warehouse.as_str()) {
                    (Some("bob"), "a") => Some((a.clone(), BOB_ID)),
                    (Some("bob"), "b" | "b-read") => Some((b.clone(), BOB_ID)),
                    (Some("alice"), "b") => Some((b.clone(), ALICE_ID)),
                    _ => None,
                }))
            },
            move |caller: ExtensionCaller, warehouse: String| {
                let mut scoped = if caller.principal() == Some("alice") {
                    ScopedReadAccess::new(ALICE_ID)
                } else {
                    ScopedReadAccess::new(BOB_ID)
                };
                if caller.principal() == Some("bob") && warehouse != "a" {
                    let bits = grants.load(Ordering::SeqCst);
                    if bits & USAGE != 0 {
                        scoped = scoped.with_usage(parent.id);
                    }
                    if bits & ROLE != 0 {
                        scoped = scoped.with_role(role);
                    }
                }
                std::future::ready(Ok(Some(scoped)))
            },
        )
        .await?;
        let endpoint = endpoint(&frontend, ca.clone())?;
        let (stop, closed) = tokio::sync::oneshot::channel();
        let mut serving = tokio::task::JoinSet::new();
        serving.spawn(frontend.serve(async {
            let _ = closed.await;
        }));
        let connect = |warehouse, login, password| {
            let endpoint = endpoint.clone();
            async move {
                let mut client = Client::new(endpoint.connect().await?);
                client.set_header(WAREHOUSE_HEADER, warehouse);
                client.handshake(login, password).await?;
                Ok::<_, anyhow::Error>(client)
            }
        };
        let mut bob_a = connect("a", "bob", BOB_PASSWORD).await?;
        let mut bob_b = connect("b", "bob", BOB_PASSWORD).await?;
        bob_b.set_header(WAREHOUSE_HEADER, "a");
        assert_eq!(
            namespace_sql_info(&mut bob_b).await?,
            [phase == 0, false, false]
        );
        assert_eq!(values_for_sql(&mut bob_a, READ).await?, [41]);
        assert_eq!(values_for_sql(&mut bob_b, READ).await?, [73]);
        let unchanged_a = std::fs::read(journal_a.join("operations.json"))?;
        let initial_a = a_ledger.get_or_insert_with(|| unchanged_a.clone());
        assert_eq!(unchanged_a.as_slice(), initial_a.as_slice());
        if phase == 0 {
            bob_b.set_header("erica-request-id", REQUEST);
            expect_code(
                bob_b.execute_update(DROP.into(), None).await,
                Code::PermissionDenied,
            )?;
            assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_version);
        } else if phase == 1 {
            expect_code(
                bob_b.execute_update(DROP.into(), None).await,
                Code::InvalidArgument,
            )?;
            bob_b.set_header("erica-request-id", REQUEST);
            let mut no_journal = connect("b-read", "bob", BOB_PASSWORD).await?;
            assert_eq!(
                namespace_sql_info(&mut no_journal).await?,
                [true, false, false]
            );
            no_journal.set_header("erica-request-id", REQUEST);
            expect_code(
                no_journal.execute_update(DROP.into(), None).await,
                Code::PermissionDenied,
            )?;
            let mut alice_b = connect("b", "alice", ALICE_PASSWORD).await?;
            alice_b.set_header("erica-request-id", REQUEST);
            expect_code(
                alice_b.execute_update(DROP.into(), None).await,
                Code::PermissionDenied,
            )?;
            for bits in [USAGE, ROLE] {
                access.store(bits, Ordering::SeqCst);
                expect_code(
                    bob_b.execute_update(DROP.into(), None).await,
                    Code::PermissionDenied,
                )?;
            }
            access.store(USAGE | ROLE, Ordering::SeqCst);
            for sql in [
                "DROP NAMESPACE IF EXISTS inventory.archive",
                "DROP NAMESPACE inventory.archive CASCADE",
                "DROP NAMESPACE inventory.archive RESTRICT",
                "DROP NAMESPACE inventory.archive, inventory.view_area",
                "DROP NAMESPACE inventory.archive; SELECT 1",
                "DROP NAMESPACE __erica_root",
            ] {
                expect_code(
                    bob_b.execute_update(sql.into(), None).await,
                    Code::InvalidArgument,
                )?;
            }
            for sql in [
                "CREATE NAMESPACE inventory.other",
                "DROP TABLE erica.public.orders",
            ] {
                assert!(
                    bob_b.execute_update(sql.into(), None).await.is_err(),
                    "{sql}"
                );
            }
            let info = bob_b
                .get_tables(CommandGetTables {
                    catalog: Some("inventory".into()),
                    ..Default::default()
                })
                .await?;
            assert!(
                text_column(&mut bob_b, info.endpoint[0].ticket.clone().unwrap(), 2)
                    .await?
                    .is_empty()
            );
            let info = bob_b
                .get_db_schemas(CommandGetDbSchemas {
                    catalog: Some("inventory".into()),
                    ..Default::default()
                })
                .await?;
            let schemas =
                text_column(&mut bob_b, info.endpoint[0].ticket.clone().unwrap(), 1).await?;
            assert!(schemas.iter().any(|name| name == "child_area"));
            assert!(!schemas.iter().any(|name| name.contains("hidden_child")));
            let ledger_before = std::fs::read(journal_b.join("operations.json"))?;
            for sql in [
                "DROP NAMESPACE inventory.table_area",
                "DROP NAMESPACE inventory.view_area",
                "DROP NAMESPACE inventory.child_area",
                "DROP NAMESPACE erica", // A public schema is still a child.
            ] {
                expect_code(
                    bob_b.execute_update(sql.into(), None).await,
                    Code::FailedPrecondition,
                )?;
            }
            assert_eq!(
                std::fs::read(journal_b.join("operations.json"))?,
                ledger_before
            );
            assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_version);
            let info = bob_b
                .get_db_schemas(CommandGetDbSchemas {
                    catalog: Some("inventory".into()),
                    ..Default::default()
                })
                .await?;
            let old_ticket = info.endpoint[0].ticket.clone().unwrap();
            assert_eq!(bob_b.execute_update(DROP.into(), None).await?, 0);
            rejected(&mut bob_b, &old_ticket, Code::PermissionDenied).await?;
            let dropped = catalog_b.scoped_snapshot().await?;
            assert!(!dropped.ownership().namespaces.contains_key(&archive));
            assert_eq!(dropped.version(), b_version + 1);
            assert_eq!(bob_b.execute_update(DROP.into(), None).await?, 0);
        } else {
            bob_b.set_header("erica-request-id", REQUEST);
            let replacement = replacement.unwrap();
            assert_ne!(replacement.id, original.id);
            for bits in [USAGE, ROLE] {
                access.store(bits, Ordering::SeqCst);
                expect_code(
                    bob_b.execute_update(DROP.into(), None).await,
                    Code::PermissionDenied,
                )?;
            }
            access.store(USAGE | ROLE, Ordering::SeqCst);
            let ledger_before = std::fs::read(journal_b.join("operations.json"))?;
            expect_code(
                bob_b.execute_update(format!("{DROP};"), None).await,
                Code::InvalidArgument,
            )?;
            assert_eq!(bob_b.execute_update(DROP.into(), None).await?, 0);
            let snapshot = catalog_b.scoped_snapshot().await?;
            assert_eq!(snapshot.version(), b_version + 2);
            assert_eq!(snapshot.ownership().namespaces[&archive], Some(replacement));
            assert_eq!(
                std::fs::read(journal_b.join("operations.json"))?,
                ledger_before
            );
        }
        let snapshot = catalog_a.scoped_snapshot().await?;
        assert_eq!(snapshot.version(), a_version);
        assert_eq!(snapshot.ownership().namespaces[&archive], Some(a_archive));
        assert_eq!(
            std::fs::read(journal_a.join("operations.json"))?,
            unchanged_a
        );
        assert_eq!(values_for_sql(&mut bob_b, READ).await?, [73]);
        drop((bob_a, bob_b));
        stop.send(()).ok();
        serving.join_next().await.unwrap()??;
    }
    services.shutdown().await;
    Ok(())
}

async fn seed_namespace(
    catalog: &Arc<LanceCatalog>,
    path: &[&str],
    owner: NamespaceOwner,
) -> Result<NamespaceIdentity> {
    let identity = NamespaceIdentity::new(owner);
    let change = CatalogChange::CreateOwnedNamespace {
        path: path.iter().map(|name| (*name).to_owned()).collect(),
        if_not_exists: false,
        identity,
    };
    let snapshot = catalog.scoped_snapshot().await?;
    let intent = snapshot.prepare_create_namespace(&change).await?;
    snapshot.publish_create_namespace(&intent, &change).await?;
    Ok(identity)
}
