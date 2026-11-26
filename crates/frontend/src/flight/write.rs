//! Write-path Flight SQL handlers: statement updates, bulk ingest and prepared
//! updates. Every effect acquires its destination lane and records a durable
//! pending operation before any remote execution.
use arrow_flight::sql::{server::PeekableFlightDataStream, *};
use futures::StreamExt;
use tonic::{Request, Status};

use super::{
    handles::ResultPlan,
    status::{client_request_id, internal, mutation_rows, operation_error, write_status},
    SqlService,
};

impl SqlService {
    pub(super) async fn plan(&self, sql: &str) -> Result<ResultPlan, Status> {
        let _catalog = self.namespace_gate.read().await;
        let ctx = self.app.session().await.map_err(internal)?;
        crate::catalog::views::register_referenced(&ctx, self.app.catalog.root(), sql)
            .await
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        Ok(ResultPlan::Query(Box::new(
            crate::configuration::read_query(&ctx, sql)
                .await
                .map_err(|e| Status::invalid_argument(e.to_string()))?,
        )))
    }

    pub(super) async fn update_plan(&self, sql: &str) -> Result<(), Status> {
        let _catalog = self.namespace_gate.read().await;
        if crate::catalog::management::is_catalog_ddl(sql) {
            return crate::catalog::management::ddl_plan(&self.app.catalog, sql)
                .await
                .map(|_| ());
        }
        let ctx = self.app.session().await.map_err(internal)?;
        if crate::catalog::indexes::is_index_statement(sql) {
            return crate::catalog::indexes::plan(&ctx, sql).await.map(|_| ());
        }
        crate::catalog::views::register_referenced(&ctx, self.app.catalog.root(), sql)
            .await
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        crate::catalog::management::mutation_plan(&ctx, sql)
            .await
            .map(|_| ())
    }

    /// Standard `CommandStatementUpdate`: consume the whole command stream
    /// before any mutation and honor a client-supplied idempotency key.
    pub(super) async fn update_statement(
        &self,
        command: CommandStatementUpdate,
        mut request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        if command.transaction_id.is_some() {
            return Err(Status::unimplemented("Transactions are not supported"));
        }
        while let Some(message) = request.get_mut().next().await {
            let message = message?;
            if !message.data_body.is_empty() || !message.data_header.is_empty() {
                return Err(Status::invalid_argument(
                    "StatementUpdate does not accept Arrow batches",
                ));
            }
        }
        self.execute_update(&command.query, client_request_id(request.metadata())?)
            .await
    }

    /// Standard `CommandPreparedStatementUpdate`; bound parameters are rejected.
    pub(super) async fn prepared_update(
        &self,
        command: CommandPreparedStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let request_id = client_request_id(request.metadata())?;
        // Standard clients may send an empty parameter schema even when a
        // statement has no parameters. Decode it using the library instead of
        // treating every IPC header as a parameter binding.
        let mut parameters = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
            request
                .into_inner()
                .map(|message| message.map_err(arrow_flight::error::FlightError::from)),
        );
        while let Some(batch) = parameters.next().await {
            let batch = batch.map_err(|e| Status::invalid_argument(e.to_string()))?;
            if batch.num_columns() != 0 || batch.num_rows() != 0 {
                return Err(Status::unimplemented("Bound parameters are not supported"));
            }
        }
        if parameters
            .schema()
            .is_some_and(|schema| !schema.fields().is_empty())
        {
            return Err(Status::unimplemented("Bound parameters are not supported"));
        }
        let ResultPlan::Update(sql) = self.prepared(&command.prepared_statement_handle)? else {
            return Err(Status::invalid_argument(
                "Prepared statement is not an update statement",
            ));
        };
        self.execute_update(&sql, request_id).await
    }

    async fn execute_update(&self, sql: &str, request_id: Option<String>) -> Result<i64, Status> {
        let key = crate::control::writes::target(sql)?;
        if let Some(id) = request_id.as_deref() {
            if let Some(rows) = self
                .app
                .journal
                .request_result(id, sql, key.as_ref())
                .await?
            {
                return Ok(rows);
            }
        }
        // No session/catalog snapshot until the destination lane is held.
        let ddl = crate::catalog::management::is_catalog_ddl(sql);
        let (shared, exclusive) = if key.is_some() && !ddl {
            (Some(self.namespace_gate.clone().read_owned().await), None)
        } else {
            (None, Some(self.namespace_gate.clone().write_owned().await))
        };
        let guard = match key.as_ref() {
            Some(key) => {
                let guard = self.writes.acquire(key.clone()).await?;
                self.app.journal.admit(key).await?;
                Some(guard)
            }
            None => {
                self.app.journal.admit_namespace_change().await?;
                None
            }
        };
        let service = self.clone();
        let sql = sql.to_owned();
        // Once submitted, disconnecting the caller must not release its lane
        // while Ballista is still working. Dropping a JoinHandle detaches it.
        tokio::spawn(async move {
            let (_guard, _shared, _exclusive) = (guard, shared, exclusive);
            if let Some(id) = request_id.as_deref() {
                if let Some(rows) = service
                    .app
                    .journal
                    .request_result(id, &sql, key.as_ref())
                    .await?
                {
                    return Ok(rows);
                }
            }
            service.execute_update_inner(&sql, request_id).await
        })
        .await
        .map_err(write_status)?
    }

    async fn execute_update_inner(
        &self,
        sql: &str,
        request_id: Option<String>,
    ) -> Result<i64, Status> {
        if crate::catalog::management::is_catalog_ddl(sql) {
            self.app.journal.admit_namespace_change().await?;
            let (change, reader) =
                crate::catalog::management::catalog_change(&self.app.catalog, sql).await?;
            let intent = lance::prepare_catalog_write(self.app.catalog.root())
                .await
                .map_err(internal)?;
            lance::validate_catalog_change(&intent, &change)
                .await
                .map_err(internal)?;
            let key = crate::control::writes::target(sql)?
                .unwrap_or_else(|| ["erica".into(), "system".into(), "namespace_ddl".into()]);
            let op = self
                .app
                .journal
                .begin_request(key, sql, intent.clone(), request_id)
                .await?;
            let rows = lance::publish_catalog_change(
                &intent,
                &change,
                reader,
                lance::WriteOptions::default(),
            )
            .await
            .map_err(|e| operation_error(&op.id, e))?;
            let rows = i64::try_from(rows).map_err(|e| operation_error(&op.id, e))?;
            self.app
                .journal
                .committed(&op.id, rows)
                .await
                .map_err(|e| operation_error(&op.id, e))?;
            return Ok(rows);
        }
        let ctx = self.app.session().await.map_err(internal)?;
        let plan = if crate::catalog::indexes::is_index_statement(sql) {
            crate::catalog::indexes::plan(&ctx, sql).await?
        } else {
            crate::catalog::views::register_referenced(&ctx, self.app.catalog.root(), sql)
                .await
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            crate::catalog::management::mutation_plan(&ctx, sql).await?
        };
        let (plan, intent) = lance::prepare_write(plan).await.map_err(internal)?;
        let intent = intent.ok_or_else(|| Status::internal("Cannot track write target"))?;
        let key = crate::control::writes::target(sql)?
            .ok_or_else(|| Status::internal("Missing destination"))?;
        let operation = self
            .app
            .journal
            .begin_request(key, sql, intent, request_id)
            .await?;
        // The durable pending record exists before any remote execution.
        let result = tokio::time::timeout(self.app.execution_timeout, async {
            let batches = ctx
                .execute_logical_plan(plan)
                .await
                .map_err(write_status)?
                .collect()
                .await
                .map_err(write_status)?;
            mutation_rows(batches)
        }).await.unwrap_or_else(|_| Err(Status::deadline_exceeded("Scheduler/execution deadline exceeded; reconcile or fence the recorded write, never blindly resubmit")));
        match result {
            Ok(rows) => {
                self.app
                    .journal
                    .committed(&operation.id, rows)
                    .await
                    .map_err(|e| operation_error(&operation.id, e))?;
                Ok(rows)
            }
            Err(error) => {
                // A matching durable transaction can resolve a lost reply.
                // A conflict/absence cannot prove all old attempts stopped.
                self.app
                    .journal
                    .reconcile(Some(&operation.key))
                    .await
                    .map_err(|e| operation_error(&operation.id, e))?;
                if let Some(resolved) = self
                    .app
                    .journal
                    .operations()
                    .await?
                    .into_iter()
                    .find(|op| op.id == operation.id && op.state == "committed")
                {
                    return Ok(resolved.rows.expect("committed result"));
                }
                // Scheduler job graphs are volatile. Recover the WRITE outcome
                // through its immutable Lance slot, not by resubmitting the job.
                if let Ok(resolved) = self.app.journal.recover(&operation.id).await {
                    if resolved.state == "committed" {
                        return Ok(resolved.rows.expect("committed"));
                    }
                    if resolved.state == "fenced" {
                        let mut status = Status::aborted(format!("Operation {} was fenced without publication after execution failure; the old task cannot commit", operation.id));
                        status
                            .metadata_mut()
                            .insert("erica-operation-id", operation.id.parse().expect("UUID"));
                        return Err(status);
                    }
                }
                Err(operation_error(&operation.id, error))
            }
        }
    }
}
