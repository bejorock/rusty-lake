use crate::flight::*;
use arrow_flight::{
    flight_service_server::FlightService,
    sql::{server::FlightSqlService, *},
    FlightDescriptor, Ticket,
};
use prost::Message;
use tonic::{Code, Request};

pub(crate) async fn service() -> (tempfile::TempDir, SqlService) {
    let dir = tempfile::tempdir().unwrap();
    let app = crate::configuration::App {
        scheduler: "unused".into(),
        fixed: Some(crate::configuration::FixedWarehouse {
            catalog: std::sync::Arc::new(
                lance::LanceCatalog::open(dir.path().to_str().unwrap())
                    .await
                    .unwrap(),
            ),
            journal: std::sync::Arc::new(
                crate::control::Journal::open(
                    &dir.path().join("journal"),
                    dir.path().to_str().unwrap(),
                )
                .unwrap()
                .into(),
            ),
        }),
        max_upload_bytes: 1024,
        execution_timeout: std::time::Duration::from_secs(5),
        extensions: crate::QueryExtensions::default(),
    };
    (dir, SqlService::new(app))
}

#[tokio::test]
async fn metadata_tickets_are_unique_single_use_and_unknown_tickets_fail() {
    let (_dir, service) = service().await;
    let mut tickets = Vec::new();
    for _ in 0..2 {
        let info = service
            .get_flight_info_catalogs(
                CommandGetCatalogs {},
                Request::new(FlightDescriptor::default()),
            )
            .await
            .unwrap()
            .into_inner();
        assert!(!info.schema.is_empty());
        tickets.push(info.endpoint[0].ticket.clone().unwrap());
    }
    assert_ne!(tickets[0], tickets[1]);
    let mut stream = service
        .do_get(Request::new(tickets[0].clone()))
        .await
        .unwrap()
        .into_inner();
    use futures::TryStreamExt;
    let mut messages = 0;
    while stream.try_next().await.unwrap().is_some() {
        messages += 1;
    }
    assert!(messages >= 2, "schema plus data");
    assert_eq!(
        service
            .do_get(Request::new(tickets[0].clone()))
            .await
            .err()
            .unwrap()
            .code(),
        Code::NotFound
    );
    let unknown = TicketStatementQuery {
        statement_handle: "unknown".into(),
    };
    assert_eq!(
        service
            .do_get(Request::new(Ticket::new(unknown.as_any().encode_to_vec())))
            .await
            .err()
            .unwrap()
            .code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn other_sessions_cannot_read_or_consume_flight_handles() {
    use crate::auth::Caller;

    fn owned<T>(value: T, session: u8) -> Request<T> {
        let mut request = Request::new(value);
        request.extensions_mut().insert(Caller {
            principal: Some("alice".into()),
            session: Some([session; 32]),
            ..Default::default()
        });
        request
    }

    let (_dir, service) = service().await;
    let ticket = service
        .get_flight_info_catalogs(CommandGetCatalogs {}, owned(FlightDescriptor::default(), 1))
        .await
        .unwrap()
        .into_inner()
        .endpoint[0]
        .ticket
        .clone()
        .unwrap();
    for request in [Request::new(ticket.clone()), owned(ticket.clone(), 2)] {
        assert_eq!(
            service.do_get(request).await.err().unwrap().code(),
            Code::NotFound
        );
    }
    assert!(service.do_get(owned(ticket, 1)).await.is_ok());

    let statement = service
        .do_action_create_prepared_statement(
            ActionCreatePreparedStatementRequest {
                query: "CREATE TABLE auth_probe (id BIGINT)".into(),
                transaction_id: None,
            },
            owned(arrow_flight::Action::default(), 1),
        )
        .await
        .unwrap();
    let handle = statement.prepared_statement_handle;
    service
        .do_action_close_prepared_statement(
            ActionClosePreparedStatementRequest {
                prepared_statement_handle: handle.clone(),
            },
            owned(arrow_flight::Action::default(), 2),
        )
        .await
        .unwrap();
    let prepared = CommandPreparedStatementQuery {
        prepared_statement_handle: handle,
    };
    assert_eq!(
        service
            .get_flight_info_prepared_statement(
                prepared.clone(),
                owned(FlightDescriptor::default(), 2)
            )
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    // An update does not have query results; reaching that error means the
    // owner's handle survived the other session's close.
    assert_eq!(
        service
            .get_flight_info_prepared_statement(prepared, owned(FlightDescriptor::default(), 1))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
}

#[tokio::test]
async fn unauthenticated_development_mode_cannot_prepare_or_list_users() {
    let (_dir, service) = service().await;
    let err = service
        .get_flight_info_statement(
            CommandStatementQuery {
                query: "SHOW USERS".into(),
                transaction_id: None,
            },
            Request::new(FlightDescriptor::default()),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    for query in [
        "SHOW USERS",
        "CREATE USER admin PASSWORD ?",
        "ALTER USER any_user ENABLE",
        "DROP USER IF EXISTS any_user",
    ] {
        let err = service
            .do_action_create_prepared_statement(
                ActionCreatePreparedStatementRequest {
                    query: query.into(),
                    transaction_id: None,
                },
                Request::new(arrow_flight::Action::default()),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
    }
}

#[tokio::test]
async fn result_handles_are_bounded_and_transactions_explicitly_rejected() {
    let (_dir, service) = service().await;
    for _ in 0..256 {
        service
            .get_flight_info_catalogs(
                CommandGetCatalogs {},
                Request::new(FlightDescriptor::default()),
            )
            .await
            .unwrap();
    }
    let error = service
        .get_flight_info_catalogs(
            CommandGetCatalogs {},
            Request::new(FlightDescriptor::default()),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted);
    let query = CommandStatementQuery {
        query: "SELECT 1".into(),
        transaction_id: Some("transaction".into()),
    };
    assert_eq!(
        service
            .get_flight_info_statement(query, Request::new(FlightDescriptor::default()))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
}
