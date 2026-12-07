use super::{scoped_delete::LocalDeleteScopes, *};
use controller::WarehouseDeleteGrant;

const GRANT: &str = "GRANT DELETE ON TABLE erica.public.orders TO ROLE cleaners";
const REVOKE: &str = "REVOKE DELETE ON TABLE erica.public.orders FROM ROLE cleaners";
const DELETE: &str = "DELETE FROM erica.public.orders WHERE value = 41";
const READ: &str = "SELECT value FROM erica.public.orders ORDER BY value";
const REQUEST: &str = "erica-request-id";

#[derive(Clone, Default)]
struct DeleteGrants(Arc<RwLock<BTreeMap<String, Uuid>>>);

#[tonic::async_trait]
impl WarehouseAccessAdmin for DeleteGrants {
    async fn apply(
        &self,
        _: WarehouseAccessContext,
        _: WarehouseAccessCommand,
    ) -> Result<(), tonic::Status> {
        Err(tonic::Status::unimplemented("Unexpected role command"))
    }

    async fn apply_delete_grant(
        &self,
        context: WarehouseAccessContext,
        grant: WarehouseDeleteGrant,
    ) -> Result<(), tonic::Status> {
        assert_eq!(grant.role, "cleaners");
        let table = context
            .authorize_delete_grant(&grant, &ScopedReadAccess::new(context.principal_id()))?;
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
async fn scoped_delete_grants_are_owner_only_and_live() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(55), check()).await?
}

async fn check() -> Result<()> {
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = root.path().join("b");
    let (catalog_a, db_a, schema_a, table_a) =
        seed_orders_values(&a, "a", vec![41, 43], ALICE_ID).await?;
    let (catalog_b, db_b, schema_b, _) =
        seed_orders_values(&b, "b", vec![41, 73], ALICE_ID).await?;
    let passwords = passwords(root.path())?;
    let rejected = FrontendServer::start_scoped_reads(
        ScopedReadConfig::new(passwords.clone(), test_tls(root.path())?)
            .with_warehouse_delete_grants(),
        ExecutionExtensions::new(),
        |_, _| std::future::ready(Ok(None)),
        |_, _| std::future::ready(Ok(None)),
    )
    .await;
    assert!(rejected
        .err()
        .context("DELETE grant SQL started without its access handler")?
        .to_string()
        .contains("Warehouse DELETE grants require an access administration handler"));

    let (mut services, scheduler) = cluster(
        root.path(),
        ExecutionExtensions::new()
            .with_scan_storage_resolver(LocalDeleteScopes(LocalScopes([("a", a), ("b", b)]))),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let grants = DeleteGrants::default();
    let reviewer = grants.clone();
    let journal = root.path().join("journal-a");
    let journal_b = root.path().join("journal-b");
    let mut config = ScopedReadConfig::new(passwords, tls)
        .with_local_write_journal("a", catalog_a.clone(), &journal)
        .with_local_write_journal("b", catalog_b.clone(), &journal_b)
        .with_delete()
        .with_insert_values()
        .with_warehouse_access_admin(grants.clone())
        .with_warehouse_delete_grants();
    config.scheduler = format!("df://127.0.0.1:{scheduler}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    config.execution_timeout = Duration::from_secs(15);
    let role = Uuid::new_v4();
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
            std::future::ready(Ok(catalog.zip(id)))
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
                let mut access = ScopedReadAccess::new(BOB_ID)
                    .with_role(role)
                    .with_usage(db)
                    .with_usage(schema);
                if let Some(table) = reviewer.0.read().unwrap().get(&warehouse) {
                    access = access.with_delete(*table);
                }
                access
            };
            std::future::ready(Ok(Some(access)))
        },
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    services.spawn(frontend.serve(std::future::pending()));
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
    let mut alice_b = login("b", "alice", ALICE_PASSWORD).await?;
    let mut bob = login("a", "bob", BOB_PASSWORD).await?;
    let mut bob_b = login("b", "bob", BOB_PASSWORD).await?;
    let a_ledger = journal.join("operations.json");
    let b_ledger = journal_b.join("operations.json");
    let before_b = std::fs::read(&b_ledger)?;
    expect_code(
        bob.execute_update(GRANT.into(), None).await,
        Code::PermissionDenied,
    )?;
    let request = Uuid::new_v4().to_string();
    bob.set_header(REQUEST, &request);
    expect_code(
        bob.execute_update(DELETE.into(), None).await,
        Code::PermissionDenied,
    )?;

    alice.set_header(WAREHOUSE_HEADER, "b");
    assert_eq!(alice.execute_update(GRANT.into(), None).await?, 0);
    assert_eq!(*grants.0.read().unwrap(), [("a".into(), table_a)].into());
    expect_code(
        bob.execute_update("INSERT INTO erica.public.orders VALUES (44)".into(), None)
            .await,
        Code::PermissionDenied,
    )?;
    expect_code(bob.execute(READ.into(), None).await, Code::InvalidArgument)?;
    bob_b.set_header(WAREHOUSE_HEADER, "a");
    bob_b.set_header(REQUEST, &request);
    expect_code(
        bob_b.execute_update(DELETE.into(), None).await,
        Code::PermissionDenied,
    )?;
    bob.set_header(WAREHOUSE_HEADER, "b");
    assert_eq!(bob.execute_update(DELETE.into(), None).await?, 1);
    assert_eq!(bob.execute_update(DELETE.into(), None).await?, 1);

    assert_eq!(alice.execute_update(REVOKE.into(), None).await?, 0);
    assert!(grants.0.read().unwrap().is_empty());
    let committed = std::fs::read(&a_ledger)?;
    expect_code(
        bob.execute_update(DELETE.into(), None).await,
        Code::PermissionDenied,
    )?;
    bob.set_header(REQUEST, Uuid::new_v4().to_string());
    expect_code(
        bob.execute_update(DELETE.into(), None).await,
        Code::PermissionDenied,
    )?;
    assert_eq!(std::fs::read(&a_ledger)?, committed);
    assert_eq!(std::fs::read(&b_ledger)?, before_b);
    assert_eq!(values_for_sql(&mut alice, READ).await?, [43]);
    assert_eq!(values_for_sql(&mut alice_b, READ).await?, [41, 73]);
    services.shutdown().await;
    Ok(())
}
