use super::*;
use arrow_flight::sql::{server::FlightSqlService, ActionCreatePreparedStatementRequest};

#[test]
fn prepared_dml_syntax_does_not_enable_ddl_or_sql_parameters() {
    assert!(prepared_scoped::is_update("INSERT INTO orders VALUES (1)").unwrap());
    assert!(prepared_scoped::is_update("DELETE FROM orders WHERE value = 1").unwrap());
    assert!(!prepared_scoped::is_update("DROP TABLE orders").unwrap());
    assert!(!prepared_scoped::is_update("INSERT INTO orders VALUES (1); SELECT 1").unwrap());
    for sql in [
        "INSERT INTO orders VALUES (?)",
        "INSERT INTO orders SELECT $1 FROM staging",
    ] {
        assert_eq!(
            prepared_scoped::is_update(sql).unwrap_err().code(),
            tonic::Code::Unimplemented
        );
    }
}

#[tokio::test]
async fn preview_prepare_classifies_legacy_catalog_ddl_without_planning_it() {
    let (_dir, service) = crate::tests::flight_tests::service().await;
    for sql in ["CREATE SCHEMA sales.x", "DROP DATABASE legacy"] {
        assert_eq!(
            service.is_preview_update(sql).unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
    }
    assert!(service.is_preview_update("CREATE NAMESPACE sales").unwrap());
    assert!(!service.is_preview_update("SELECT 1").unwrap());
}

#[tokio::test]
async fn a_prepared_handle_cannot_create_a_warehouse_or_write_binding() {
    let (_dir, mut service) = crate::tests::flight_tests::service().await;
    let catalog = service.app.fixed.take().unwrap().catalog;
    service.scoped_prepared_updates = true;
    service.scoped_insert_values = true;
    let caller = crate::auth::Caller {
        session: Some([1; 32]),
        warehouse: Some(crate::warehouse::WarehouseReader {
            id: "fixture".into(),
            catalog,
            access: std::sync::Arc::new(crate::ScopedReadAccess::new(uuid::Uuid::new_v4())),
            write_state: None,
        }),
        ..Default::default()
    };
    for (bound, expected) in [
        (caller, tonic::Code::PermissionDenied),
        (crate::auth::Caller::default(), tonic::Code::Unauthenticated),
    ] {
        let mut request = Request::new(arrow_flight::Action::default());
        request.extensions_mut().insert(bound);
        assert_eq!(
            service
                .do_action_create_prepared_statement(
                    ActionCreatePreparedStatementRequest {
                        query: "INSERT INTO orders VALUES (1)".into(),
                        transaction_id: None
                    },
                    request
                )
                .await
                .unwrap_err()
                .code(),
            expected
        );
    }
}
