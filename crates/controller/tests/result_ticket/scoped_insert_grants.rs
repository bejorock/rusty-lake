use super::*;
use controller::WarehouseInsertGrant;

const GRANT: &str = "GRANT INSERT ON TABLE erica.public.orders TO ROLE writers";
const REVOKE: &str = "REVOKE INSERT ON TABLE erica.public.orders FROM ROLE writers";
const READ: &str = "SELECT value FROM erica.public.orders ORDER BY value";
const INSERT: &str = "INSERT INTO erica.public.orders VALUES (42)";
const COPY: &str = "INSERT INTO erica.public.orders SELECT value FROM erica.public.staging";

#[derive(Clone, Default)]
struct InsertGrants(Arc<RwLock<BTreeMap<String, Uuid>>>);

#[tonic::async_trait]
impl WarehouseAccessAdmin for InsertGrants {
    async fn apply(
        &self,
        _: WarehouseAccessContext,
        _: WarehouseAccessCommand,
    ) -> Result<(), tonic::Status> {
        Err(tonic::Status::unimplemented(
            "No role changes in this fixture",
        ))
    }

    async fn apply_insert_grant(
        &self,
        context: WarehouseAccessContext,
        grant: WarehouseInsertGrant,
    ) -> Result<(), tonic::Status> {
        assert_eq!(grant.role, "writers");
        // No ancestor or ownership grants for the delegate in the owned catalog.
        let current = ScopedReadAccess::new(context.principal_id());
        let table = context.authorize_insert_grant(&grant, &current)?;
        let mut grants = self.0.write().unwrap();
        if grant.grant {
            grants.insert(context.warehouse_id().into(), table);
        } else {
            grants.remove(context.warehouse_id());
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_insert_grants_are_owner_only_and_live() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(55), check()).await?
}

async fn check() -> Result<()> {
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = root.path().join("b");
    let (catalog_a, a_db, a_schema, a_table) = seed_orders(&a, "a", 41, ALICE_ID).await?;
    let (catalog_b, b_db, b_schema, _) = seed_orders(&b, "b", 73, ALICE_ID).await?;
    let source = seed_int_table(&a, "staging", 43, ALICE_ID).await?;
    let (mut services, port) = cluster(
        root.path(),
        ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([("a", a), ("b", b)])),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let grants = InsertGrants::default();
    let journal = root.path().join("journal-a");
    let mut config = ScopedReadConfig::new(passwords(root.path())?, tls)
        .with_local_write_journal("a", catalog_a.clone(), &journal)
        .with_local_write_journal("b", catalog_b.clone(), root.path().join("journal-b"))
        .with_insert_values()
        .with_insert_select()
        .with_delete()
        .with_warehouse_access_admin(grants.clone())
        .with_warehouse_insert_grants();
    config.scheduler = format!("df://127.0.0.1:{port}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    config.execution_timeout = Duration::from_secs(12);
    let source_granted = Arc::new(AtomicBool::new(false));
    let recheck_source = source_granted.clone();
    let role = Uuid::new_v4();
    let reviewer = grants.clone();
    let frontend = FrontendServer::start_scoped_reads(
        config,
        ExecutionExtensions::new(),
        move |caller: ExtensionCaller, warehouse: String| {
            let catalog = match warehouse.as_str() {
                "a" => Some(catalog_a.clone()),
                "b" => Some(catalog_b.clone()),
                _ => None,
            };
            let id = match caller.principal() {
                Some("alice") => Some(ALICE_ID),
                Some("bob") => Some(BOB_ID),
                _ => None,
            };
            async move { Ok(catalog.zip(id)) }
        },
        move |caller: ExtensionCaller, warehouse: String| {
            let access = if caller.principal() == Some("alice") {
                ScopedReadAccess::new(ALICE_ID)
            } else {
                let (db, schema) = if warehouse == "a" {
                    (a_db, a_schema)
                } else {
                    (b_db, b_schema)
                };
                let mut access = ScopedReadAccess::new(BOB_ID)
                    .with_role(role)
                    .with_usage(db)
                    .with_usage(schema);
                if let Some(table) = reviewer.0.read().unwrap().get(&warehouse) {
                    access = access.with_insert(*table);
                }
                if warehouse == "a" && recheck_source.load(Ordering::SeqCst) {
                    access = access.with_select(source);
                }
                access
            };
            async move { Ok(Some(access)) }
        },
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    services.spawn(frontend.serve(std::future::pending()));
    let mut alice = Client::new(endpoint.connect().await?);
    alice.set_header(WAREHOUSE_HEADER, "a");
    alice.handshake("alice", ALICE_PASSWORD).await?;
    let mut alice_b = Client::new(endpoint.connect().await?);
    alice_b.set_header(WAREHOUSE_HEADER, "b");
    alice_b.handshake("alice", ALICE_PASSWORD).await?;
    let mut bob = Client::new(endpoint.connect().await?);
    bob.set_header(WAREHOUSE_HEADER, "a");
    bob.handshake("bob", BOB_PASSWORD).await?;
    let mut bob_b = Client::new(endpoint.connect().await?);
    bob_b.set_header(WAREHOUSE_HEADER, "b");
    bob_b.handshake("bob", BOB_PASSWORD).await?;

    expect_code(
        bob.execute_update(GRANT.into(), None).await,
        Code::PermissionDenied,
    )?;
    expect_code(
        bob.execute_update(INSERT.into(), None).await,
        Code::PermissionDenied,
    )?;
    alice.set_header(WAREHOUSE_HEADER, "b");
    assert_eq!(alice.execute_update(GRANT.into(), None).await?, 0);
    assert_eq!(*grants.0.read().unwrap(), [("a".into(), a_table)].into());
    expect_code(
        bob.execute_update(REVOKE.into(), None).await,
        Code::PermissionDenied,
    )?;
    expect_code(
        bob_b.execute_update(INSERT.into(), None).await,
        Code::PermissionDenied,
    )?;
    expect_code(bob.execute(READ.into(), None).await, Code::InvalidArgument)?;
    bob.set_header("erica-request-id", Uuid::new_v4().to_string());
    expect_code(
        bob.execute_update(
            "DELETE FROM erica.public.orders WHERE value = 41".into(),
            None,
        )
        .await,
        Code::PermissionDenied,
    )?;

    let literal_id = Uuid::new_v4().to_string();
    let copy_id = Uuid::new_v4().to_string();
    bob.set_header("erica-request-id", &literal_id);
    assert_eq!(bob.execute_update(INSERT.into(), None).await?, 1);
    assert_eq!(bob.execute_update(INSERT.into(), None).await?, 1);
    bob.set_header("erica-request-id", &copy_id);
    expect_code(
        bob.execute_update(COPY.into(), None).await,
        Code::InvalidArgument,
    )?;
    source_granted.store(true, Ordering::SeqCst);
    assert_eq!(bob.execute_update(COPY.into(), None).await?, 1);
    source_granted.store(false, Ordering::SeqCst);
    expect_code(
        bob.execute_update(COPY.into(), None).await,
        Code::InvalidArgument,
    )?;
    source_granted.store(true, Ordering::SeqCst);

    assert_eq!(alice.execute_update(REVOKE.into(), None).await?, 0);
    assert!(grants.0.read().unwrap().is_empty());
    let ledger = std::fs::read(journal.join("operations.json"))?;
    expect_code(
        bob.execute_update(COPY.into(), None).await,
        Code::PermissionDenied,
    )?;
    bob.set_header("erica-request-id", &literal_id);
    expect_code(
        bob.execute_update(INSERT.into(), None).await,
        Code::PermissionDenied,
    )?;
    bob.set_header("erica-request-id", &Uuid::new_v4().to_string());
    expect_code(
        bob.execute_update(INSERT.into(), None).await,
        Code::PermissionDenied,
    )?;
    assert_eq!(std::fs::read(journal.join("operations.json"))?, ledger);
    assert_eq!(values_for_sql(&mut alice, READ).await?, [41, 42, 43]);
    assert_eq!(values_for_sql(&mut alice_b, READ).await?, [73]);
    services.shutdown().await;
    Ok(())
}
