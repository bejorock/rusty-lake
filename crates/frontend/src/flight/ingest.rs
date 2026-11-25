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
        if command.transaction_id.is_some() || command.temporary {
            return Err(Status::unimplemented(
                "Transactions and temporary tables are not supported",
            ));
        }
        crate::catalog::management::target(
            &command.table,
            command.catalog.as_deref(),
            command.schema.as_deref(),
        )?;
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
        let request_id = client_request_id(request.metadata())?;
        let command_identity = format!(
            "{:?}",
            (
                &command.table,
                command.catalog.as_deref().unwrap_or(lance::DATABASE),
                command.schema.as_deref().unwrap_or(lance::DEFAULT_SCHEMA),
                command
                    .options
                    .iter()
                    .collect::<std::collections::BTreeMap<_, _>>()
            )
        );
        let options = crate::catalog::management::write_options(&command.options)?;
        let shared = self.namespace_gate.clone().write_owned().await;
        let key = crate::control::writes::key(
            &command.table,
            command.catalog.as_deref(),
            command.schema.as_deref(),
        )?;
        let guard = self.writes.acquire(key.clone()).await?;
        self.app.journal.admit(&key).await?;
        let app = self.app.clone();
        tokio::spawn(async move {
            let (_guard, _shared) = (guard, shared);
            let mut reader = crate::catalog::management::decode_ingest(
                app.max_upload_bytes,
                request.into_inner(),
            )
            .await?;
            use sha2::{Digest, Sha256};
            use std::io::{Read, Seek, SeekFrom};
            let mut file = reader.get_ref().try_clone().map_err(internal)?;
            file.seek(SeekFrom::Start(0)).map_err(internal)?;
            let mut digest = Sha256::new();
            let mut buffer = [0u8; 65536];
            loop {
                let n = file.read(&mut buffer).map_err(internal)?;
                if n == 0 {
                    break;
                }
                digest.update(&buffer[..n]);
            }
            file.seek(SeekFrom::Start(0)).map_err(internal)?;
            // Include typed command/options and complete validated IPC bytes.
            let identity = format!(
                "Arrow ingest {command_identity} sha256:{:x}",
                digest.finalize()
            );
            if let Some(id) = request_id.as_deref() {
                if let Some(rows) = app.journal.request_result(id, &identity).await? {
                    return Ok(rows);
                }
            }
            // StreamReader buffered its first schema message; reset after cloning
            // the file descriptor (which shares a cursor on Unix).
            reader = datafusion::arrow::ipc::reader::StreamReader::try_new(file, None)
                .map_err(internal)?;
            let scoped = app
                .catalog
                .for_database(command.catalog.as_deref().unwrap_or(lance::DATABASE))
                .await
                .map_err(internal)?;
            if scoped
                .table_names_in(command.schema.as_deref().unwrap_or(lance::DEFAULT_SCHEMA))
                .await
                .map_err(internal)?
                .contains(&command.table)
            {
                return Err(Status::already_exists("Table already exists"));
            }
            // Complete/validate upload before admitting effects; an interrupted
            // upload creates no pending write and cannot publish a partial table.
            app.journal.admit_namespace_change().await?;
            let change = lance::CatalogChange::CreateTable {
                path: key.to_vec(),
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
