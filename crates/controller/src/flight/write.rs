//! Write-path Flight SQL handlers: statement updates, bulk ingest and prepared
//! updates. Every effect acquires its destination lane and records a durable
//! pending operation before any remote execution.
use arrow_flight::sql::{server::PeekableFlightDataStream, *};
use futures::StreamExt;
use tonic::{Request, Status};

use super::{
    handles::ResultPlan,
    status::{client_request_id, internal, mutation_rows, operation_error, write_status},
    user_admin, SqlService,
};

fn reject_admin_request_id(request_id: Option<&str>) -> Result<(), Status> {
    if request_id.is_some() {
        return Err(Status::invalid_argument(
            "User administration does not accept warehouse write request IDs",
        ));
    }
    Ok(())
}

impl SqlService {
    pub(super) async fn plan(
        &self,
        sql: &str,
        caller: &crate::auth::Caller,
    ) -> Result<ResultPlan, Status> {
        let _catalog = self.namespace_gate.read().await;
        let (ctx, scope) = if self.namespace_preview {
            let scope = self.read_scope(caller).await?;
            (self.scoped_session(&scope, true, true).await?, Some(scope))
        } else {
            let ctx = self.app.session().await.map_err(internal)?;
            crate::catalog::views::register_referenced(&ctx, self.app.catalog.root(), sql)
                .await
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            (ctx, None)
        };
        let revisions = self
            .extension_sources(caller, true)
            .await?
            .register(&ctx, self.app.extensions.execution())
            .map_err(internal)?;
        self.app
            .extensions
            .register_read_embedding(&ctx)
            .map_err(internal)?;
        self.app.extensions.configure_read_optimizer(&ctx);
        Ok(ResultPlan::Query(Box::new(
            crate::configuration::read_query(&ctx, sql)
                .await
                .map_err(|e| Status::invalid_argument(e.to_string()))?,
        ))
        .protect(self.read_admission(scope, true, revisions)))
    }

    pub(super) async fn update_plan(&self, sql: &str) -> Result<(), Status> {
        self.require_warehouse_data()?;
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
        let admin = user_admin::parse(&command.query)?;
        let drain = async {
            while let Some(message) = request.get_mut().next().await {
                let message = message?;
                if !message.data_body.is_empty() || !message.data_header.is_empty() {
                    return Err(Status::invalid_argument(
                        "StatementUpdate does not accept Arrow batches",
                    ));
                }
            }
            Ok(())
        };
        if admin.is_some() || self.namespace_preview {
            tokio::time::timeout(self.app.execution_timeout, drain)
                .await
                .map_err(|_| Status::deadline_exceeded("Statement update input timed out"))??;
        } else {
            drain.await?;
        }
        let caller = crate::auth::Caller::of(&request);
        let request_id = client_request_id(request.metadata())?;
        if let Some(command) = admin {
            reject_admin_request_id(request_id.as_deref())?;
            return self.execute_plain_user_admin(command, &caller).await;
        }
        self.execute_update(&command.query, request_id, caller)
            .await
    }

    /// Standard `CommandPreparedStatementUpdate`. Only user administration
    /// accepts parameters, which never pass into the warehouse write path.
    pub(super) async fn prepared_update(
        &self,
        command: CommandPreparedStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let request_id = client_request_id(request.metadata())?;
        let caller = crate::auth::Caller::of(&request);
        let sql = match self.prepared(&command.prepared_statement_handle, caller.session)? {
            ResultPlan::UserUpdate(change) => {
                reject_admin_request_id(request_id.as_deref())?;
                return self
                    .execute_user_admin(&caller, change, request.into_inner())
                    .await;
            }
            ResultPlan::Update(sql) => sql,
            _ => {
                return Err(Status::invalid_argument(
                    "Prepared statement is not an update statement",
                ))
            }
        };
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
        self.execute_update(&sql, request_id, caller).await
    }

    async fn execute_update(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: crate::auth::Caller,
    ) -> Result<i64, Status> {
        if self.namespace_preview {
            return self.preview_update(sql, request_id, caller).await;
        }
        let owner = caller.principal.as_deref().map(str::to_owned);
        let key = crate::control::writes::target(sql)?;
        if let Some(id) = request_id.as_deref() {
            if let Some(rows) = self
                .app
                .journal
                .request_result(id, sql, key.as_ref(), owner.as_deref())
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
                    .request_result(id, &sql, key.as_ref(), owner.as_deref())
                    .await?
                {
                    return Ok(rows);
                }
            }
            service.execute_update_inner(&sql, request_id, owner).await
        })
        .await
        .map_err(write_status)?
    }

    async fn execute_update_inner(
        &self,
        sql: &str,
        request_id: Option<String>,
        owner: Option<String>,
    ) -> Result<i64, Status> {
        if crate::catalog::management::is_catalog_ddl(sql) {
            self.app.journal.admit_namespace_change().await?;
            let (change, reader) =
                crate::catalog::management::catalog_change(&self.app.catalog, sql).await?;
            let intent = lance::prepare_catalog_write(self.app.catalog.root())
                .await
                .map_err(internal)?;
            return self
                .publish_catalog_update(sql, change, reader, intent, request_id, owner)
                .await;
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
        self.execute_mutation_plan(ctx, plan, sql, request_id, owner)
            .await
    }

    pub(super) async fn execute_mutation_plan(
        &self,
        ctx: datafusion::prelude::SessionContext,
        plan: datafusion::logical_expr::LogicalPlan,
        sql: &str,
        request_id: Option<String>,
        owner: Option<String>,
    ) -> Result<i64, Status> {
        let (plan, intent) = lance::prepare_write(plan).await.map_err(internal)?;
        let intent = intent.ok_or_else(|| Status::internal("Cannot track write target"))?;
        let key = crate::control::writes::target(sql)?
            .ok_or_else(|| Status::internal("Missing destination"))?;
        if self.namespace_preview {
            self.app.journal.admit(&key).await?;
        }
        let operation = self
            .app
            .journal
            .begin_request(key, sql, intent, request_id, owner)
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

    pub(super) async fn publish_catalog_update(
        &self,
        sql: &str,
        change: lance::CatalogChange,
        reader: Option<Box<dyn datafusion::arrow::record_batch::RecordBatchReader + Send>>,
        intent: lance::WriteIntent,
        request_id: Option<String>,
        owner: Option<String>,
    ) -> Result<i64, Status> {
        if let lance::CatalogChange::CreateNamespace { path, .. }
        | lance::CatalogChange::CreateOwnedNamespace { path, .. } = &change
        {
            if path
                .first()
                .is_some_and(|name| self.app.extensions.reserves_catalog(name))
            {
                return Err(Status::already_exists(
                    "Namespace name is reserved by an extension catalog",
                ));
            }
        }
        lance::validate_catalog_change(&intent, &change)
            .await
            .map_err(internal)?;
        let key = if self.namespace_preview {
            ["erica".into(), "system".into(), "namespace_ddl".into()]
        } else {
            crate::control::writes::target(sql)?
                .unwrap_or_else(|| ["erica".into(), "system".into(), "namespace_ddl".into()])
        };
        let op = self
            .app
            .journal
            .begin_request(key, sql, intent.clone(), request_id, owner)
            .await?;
        let rows =
            lance::publish_catalog_change(&intent, &change, reader, lance::WriteOptions::default())
                .await
                .map_err(|e| operation_error(&op.id, e))?;
        let rows = i64::try_from(rows).map_err(|e| operation_error(&op.id, e))?;
        self.app
            .journal
            .committed(&op.id, rows)
            .await
            .map_err(|e| operation_error(&op.id, e))?;
        Ok(rows)
    }
}
