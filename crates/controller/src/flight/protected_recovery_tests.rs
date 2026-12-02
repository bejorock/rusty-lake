//! Real PostgreSQL and local Lance recovery through the Flight handlers.
use std::{sync::Arc, time::Duration};

use arrow_flight::{
    flight_service_server::FlightService,
    sql::{server::FlightSqlService, CommandStatementQuery},
    FlightDescriptor,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use datafusion::arrow::{
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatchIterator,
};
use lance::{CatalogChange, NamespaceIdentity, NamespaceOwner, RelationKind};
use sha2::{Digest, Sha256};
use tonic::{Code, Request, Status};

use crate::{
    auth::{Auth, Caller, SessionLimits},
    configuration::App,
    control::{Control, Postgres},
    flight::SqlService,
    users::{manage_users, UserAction, UserResult},
};

const PASSWORD: &str = "local-protected-test-password";
const READ: &str = "SELECT id FROM recovery_table";

async fn user(database: &str, name: &str, bootstrap: bool) -> uuid::Uuid {
    let UserResult::Created(id) = manage_users(
        database,
        UserAction::Create {
            username: name,
            password: PASSWORD.as_bytes(),
            bootstrap,
        },
    )
    .await
    .unwrap() else {
        panic!("expected a new account")
    };
    id
}

async fn login(auth: &Arc<Auth>, name: &str, id: uuid::Uuid) -> Caller {
    let mut md = tonic::metadata::MetadataMap::new();
    md.insert(
        "authorization",
        format!("Basic {}", STANDARD.encode(format!("{name}:{PASSWORD}")))
            .parse()
            .unwrap(),
    );
    let header = auth.login(&md).await.unwrap();
    let token = header.to_str().unwrap().strip_prefix("Bearer ").unwrap();
    Caller {
        principal: Some(format!("account:{id}").into()),
        session: Some(Sha256::digest(token.as_bytes()).into()),
        ..Default::default()
    }
}

fn called<T>(caller: &Caller, payload: T) -> Request<T> {
    let mut request = Request::new(payload);
    request.extensions_mut().insert(caller.clone());
    request
}

async fn read(
    service: &SqlService,
    caller: &Caller,
) -> Result<tonic::Response<arrow_flight::FlightInfo>, Status> {
    service
        .get_flight_info_statement(
            CommandStatementQuery {
                query: READ.into(),
                transaction_id: None,
            },
            called(caller, FlightDescriptor::default()),
        )
        .await
}

#[tokio::test]
#[ignore = "requires an empty disposable PostgreSQL database and a local scheduler"]
async fn protected_reads_wait_for_catalog_recovery() {
    let database = std::env::var("ERICA_PROTECTED_TEST_DATABASE")
        .expect("dedicated disposable database required");
    assert!(database.starts_with("disposable_protected_"));
    assert_eq!(std::env::var("PG_HOST").as_deref(), Ok("127.0.0.1"));
    let scheduler =
        std::env::var("ERICA_PROTECTED_TEST_SCHEDULER").expect("local scheduler required");
    assert!(scheduler.starts_with("df://127.0.0.1:"));
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        lance::LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    user(&database, "operator", true).await;
    let prior_id = user(&database, "prior_owner", false).await;
    let next_id = user(&database, "next_owner", false).await;
    let journal = Arc::new(Control::Postgres(
        Postgres::open_for_serving(&database, catalog.root(), true)
            .await
            .unwrap(),
    ));
    let prior_identity = NamespaceIdentity::new(NamespaceOwner::User(prior_id));
    let path = vec!["recovery_table".to_string()];
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let intent = lance::prepare_catalog_write(catalog.root()).await.unwrap();
    lance::publish_catalog_change(
        &intent,
        &CatalogChange::CreateOwnedTable {
            path: path.clone(),
            if_not_exists: false,
            identity: prior_identity,
        },
        Some(Box::new(RecordBatchIterator::new(
            std::iter::empty(),
            schema,
        ))),
        Default::default(),
    )
    .await
    .unwrap();
    let auth = Auth::managed(
        &database,
        SessionLimits {
            ttl: Duration::from_secs(60),
            max_sessions: 8,
            max_password_checks: 2,
        },
    )
    .await
    .unwrap();
    let prior = login(&auth, "prior_owner", prior_id).await;
    let next = login(&auth, "next_owner", next_id).await;
    let service = SqlService::new(App {
        scheduler,
        fixed: Some(crate::configuration::FixedWarehouse {
            catalog: catalog.clone(),
            journal: journal.clone(),
        }),
        max_upload_bytes: 1024,
        execution_timeout: Duration::from_secs(15),
        extensions: crate::QueryExtensions::default(),
    })
    .with_auth(Some(auth))
    .with_namespace_preview(true);

    let info = read(&service, &prior).await.unwrap().into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    assert!(read(&service, &next).await.is_err());
    let intent = lance::prepare_catalog_write(catalog.root()).await.unwrap();
    const TRANSFER: &str = "ALTER TABLE recovery_table OWNER TO USER next_owner";
    let request_id = uuid::Uuid::new_v4().to_string();
    let op = journal
        .begin_request(
            lance::ledger_key(&path),
            TRANSFER,
            intent.clone(),
            Some(request_id.clone()),
            Some(format!("account:{prior_id}")),
        )
        .await
        .unwrap();
    let error = read(&service, &prior).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("Unresolved catalog operation"));
    let error = service
        .do_get(called(&prior, ticket))
        .await
        .err()
        .expect("issued ticket must be blocked");
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("Unresolved catalog operation"));

    lance::publish_catalog_change(
        &intent,
        &CatalogChange::SetRelationOwner {
            path,
            kind: RelationKind::Table,
            expected: Some(prior_identity),
            identity: NamespaceIdentity {
                owner: NamespaceOwner::User(next_id),
                ..prior_identity
            },
        },
        None,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        read(&service, &next).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(journal.recover(&op.id).await.unwrap().state, "committed");
    assert_eq!(
        read(&service, &prior).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let info = read(&service, &next).await.unwrap().into_inner();
    assert!(service
        .do_get(called(&next, info.endpoint[0].ticket.clone().unwrap()))
        .await
        .is_ok());

    // The former owner can retrieve their own receipt, not repeat the transfer.
    assert_eq!(
        service
            .preview_update(TRANSFER, Some(request_id.clone()), prior.clone())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        service
            .preview_update(TRANSFER, Some(request_id.clone()), next)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let published = lance::prepare_catalog_write(catalog.root()).await.unwrap();
    let gate = service.namespace_gate.write().await;
    let retry = service.preview_update(TRANSFER, Some(request_id), prior);
    tokio::pin!(retry);
    assert!(
        futures::poll!(&mut retry).is_pending(),
        "retry must wait for admission"
    );
    manage_users(
        &database,
        UserAction::SetEnabled {
            username: "prior_owner",
            enabled: false,
        },
    )
    .await
    .unwrap();
    drop(gate);
    let outcome = retry.await;
    assert_eq!(
        lance::prepare_catalog_write(catalog.root())
            .await
            .unwrap()
            .read_version,
        published.read_version
    );
    let error = outcome.expect_err("revoked account cannot retrieve a committed result");
    assert_eq!(error.code(), Code::Unauthenticated);
}
