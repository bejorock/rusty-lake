//! Standard `CommandStatementIngest` handling. The complete upload is decoded
//! and spooled before any catalog effect is admitted, so an interrupted upload
//! can never publish a partial table.
use arrow_flight::sql::{server::PeekableFlightDataStream, *};
use tonic::{Request, Status};

use super::{
    status::{client_request_id, internal, operation_error},
    SqlService,
};

impl SqlService {
    /// Standard `CommandStatementIngest`: validate and spool the complete upload
    /// before admitting any catalog effects, so an interrupted upload publishes
    /// nothing partial.
    pub(super) async fn ingest_statement(
        &self,
        command: CommandStatementIngest,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let request_id = client_request_id(request.metadata())?;
        self.ingest_stream(command, request_id, request.into_inner())
            .await
    }

    async fn ingest_stream(
        &self,
        command: CommandStatementIngest,
        request_id: Option<String>,
        stream: impl futures::Stream<Item = Result<arrow_flight::FlightData, Status>> + Send + 'static,
    ) -> Result<i64, Status> {
        if command.transaction_id.is_some() || command.temporary {
            return Err(Status::unimplemented(
                "Transactions and temporary tables are not supported",
            ));
        }
        let definition = command
            .table_definition_options
            .ok_or_else(|| Status::invalid_argument("Table definition options are required"))?;
        if definition.if_exists != TableExistsOption::Fail as i32
            || definition.if_not_exist != TableNotExistOption::Create as i32
        {
            return Err(Status::unimplemented(
                "Only create ingestion (if_exists=FAIL, if_not_exist=CREATE) is supported",
            ));
        }
        let path = crate::catalog::management::target(
            &command.table,
            command.catalog.as_deref(),
            command.schema.as_deref(),
        )?;
        let key = lance::ledger_key(&path);
        let command_identity = format!(
            "{:?}",
            (
                &key[2],
                key[0].as_str(),
                key[1].as_str(),
                command
                    .options
                    .iter()
                    .collect::<std::collections::BTreeMap<_, _>>()
            )
        );
        let options = crate::catalog::management::write_options(&command.options)?;
        // Submission is cancellable until the complete body has been received.
        // Do not hold a catalog gate or destination lane across client I/O.
        let (reader, digest) =
            crate::catalog::management::decode_ingest(self.app.max_upload_bytes, stream)
                .await?
                .into_parts();
        let identity = format!("Arrow ingest {command_identity} sha256:{digest}");
        let catalog_guard = self.namespace_gate.clone().write_owned().await;
        let destination_guard = self.writes.acquire(key.clone()).await?;
        let app = self.app.clone();
        // After admission the task owns the guards through publication, even
        // if the client disconnects before receiving the result.
        tokio::spawn(async move {
            let (_destination, _catalog) = (destination_guard, catalog_guard);
            if let Some(id) = request_id.as_deref() {
                if let Some(rows) = app
                    .journal
                    .request_result(id, &identity, Some(&key))
                    .await?
                {
                    return Ok(rows);
                }
            }
            // Check the current catalog and ledger, not their state at the
            // beginning of the upload. Publication changes the shared manifest.
            app.journal.admit(&key).await?;
            app.journal.admit_namespace_change().await?;
            let change = lance::CatalogChange::CreateTable {
                path,
                if_not_exists: false,
            };
            let intent = lance::prepare_catalog_write(app.catalog.root())
                .await
                .map_err(internal)?;
            lance::validate_catalog_change(&intent, &change)
                .await
                .map_err(internal)?;
            let op = app
                .journal
                .begin_request(key, &identity, intent.clone(), request_id)
                .await?;
            let rows =
                lance::publish_catalog_change(&intent, &change, Some(Box::new(reader)), options)
                    .await
                    .map_err(|e| operation_error(&op.id, e))?;
            let rows = i64::try_from(rows).map_err(|e| operation_error(&op.id, e))?;
            app.journal
                .committed(&op.id, rows)
                .await
                .map_err(|e| operation_error(&op.id, e))?;
            Ok(rows)
        })
        .await
        .map_err(internal)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_flight::{
        encode::FlightDataEncoderBuilder, sql::server::FlightSqlService, FlightDescriptor,
    };
    use datafusion::arrow::{array::Int64Array, record_batch::RecordBatch};
    use futures::{stream, StreamExt, TryStreamExt};
    use std::{sync::Arc, time::Duration};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn stalled_upload_leaves_catalog_free_and_rechecks_destination() {
        let (dir, service) = crate::tests::flight_tests::service().await;
        let command = CommandStatementIngest {
            table_definition_options: Some(TableDefinitionOptions {
                if_not_exist: TableNotExistOption::Create as i32,
                if_exists: TableExistsOption::Fail as i32,
            }),
            table: "upload".into(),
            ..Default::default()
        };
        let batch =
            RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![7])) as _)]).unwrap();
        let (arrived, receiving) = oneshot::channel();
        let (finish, end) = oneshot::channel();
        let stream = stream::once(async { Ok(batch) }).chain(
            stream::once(async move {
                arrived.send(()).unwrap();
                end.await.unwrap();
                None
            })
            .filter_map(|item| async move { item }),
        );
        let stream = FlightDataEncoderBuilder::new()
            .build(stream)
            .map_err(Status::from);
        let upload = tokio::spawn({
            let service = service.clone();
            async move { service.ingest_stream(command, None, stream).await }
        });
        tokio::time::timeout(Duration::from_secs(5), receiving)
            .await
            .unwrap()
            .unwrap();
        assert!(!upload.is_finished());
        tokio::time::timeout(
            Duration::from_secs(2),
            service.get_flight_info_catalogs(
                CommandGetCatalogs {},
                Request::new(FlightDescriptor::default()),
            ),
        )
        .await
        .expect("stalled upload must not block metadata")
        .unwrap();
        {
            let _gate = service
                .namespace_gate
                .try_write()
                .expect("stalled upload must not block catalog writes");
            crate::catalog::management::update(
                &service.app.catalog,
                "CREATE TABLE upload (id BIGINT)",
            )
            .await
            .unwrap();
        }
        finish.send(()).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), upload)
            .await
            .unwrap()
            .unwrap();
        assert!(
            result.is_err(),
            "finished upload must not overwrite the intervening create"
        );
        assert!(service.app.journal.operations().await.unwrap().is_empty());
        assert_eq!(
            service
                .app
                .catalog
                .table_at(&["upload".into()])
                .await
                .unwrap()
                .version(),
            1
        );
        drop(dir);
    }
}
