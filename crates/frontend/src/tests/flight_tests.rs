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
        catalog: std::sync::Arc::new(
            lance::LanceCatalog::open(dir.path().to_str().unwrap())
                .await
                .unwrap(),
        ),
        max_upload_bytes: 1024,
        execution_timeout: std::time::Duration::from_secs(5),
        journal: std::sync::Arc::new(
            crate::control::Journal::open(
                &dir.path().join("journal"),
                dir.path().to_str().unwrap(),
            )
            .unwrap()
            .into(),
        ),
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
