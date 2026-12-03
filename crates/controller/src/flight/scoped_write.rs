//! Write admission for catalog-bound sessions. Catalog publication and INSERT
//! both use the session's warehouse, never stock ambient state.
use std::sync::Arc;

use datafusion::{
    arrow::record_batch::RecordBatchReader, catalog::MemoryCatalogProvider,
    common::tree_node::TreeNodeRecursion, datasource::source_as_provider,
    execution::context::SQLOptions, logical_expr::LogicalPlan,
};
use lance::CatalogChange;
use tonic::Status;

use super::{
    relation_access::remove_table_functions,
    status::{internal, operation_error, write_status},
    write::JournaledMutation,
    SqlService,
};
use crate::{
    auth::Caller,
    authorization::{Access, Privilege},
    catalog::management::{
        plan_insert_with_hidden_target, scoped_create_table, scoped_insert_statement,
        ScopedInsertSource,
    },
    warehouse::journals::WarehouseWrite,
};

enum CatalogCreation {
    Namespace,
    Table {
        reader: Box<dyn RecordBatchReader + Send>,
        options: lance::WriteOptions,
    },
}

impl SqlService {
    pub(super) async fn execute_scoped_create_namespace(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: Caller,
        change: CatalogChange,
    ) -> Result<i64, Status> {
        if !self.scoped_create_namespace {
            return Err(Status::unimplemented(
                "Scoped CREATE NAMESPACE is not enabled",
            ));
        }
        self.execute_scoped_catalog_creation(
            caller,
            request_id,
            sql.to_owned(),
            change,
            CatalogCreation::Namespace,
        )
        .await
    }

    pub(super) async fn execute_scoped_create_table(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: Caller,
    ) -> Result<i64, Status> {
        scoped_write_state(&caller)?;
        if !self.scoped_create_table {
            return Err(Status::unimplemented("Scoped CREATE TABLE is not enabled"));
        }
        let catalog = &Self::warehouse_reader(&caller)?.catalog;
        let (change, reader) = tokio::time::timeout(
            self.app.execution_timeout,
            scoped_create_table(catalog, sql),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse CREATE TABLE planning timed out"))??;
        self.execute_scoped_table_creation(
            caller,
            request_id,
            sql.to_owned(),
            change,
            reader,
            lance::WriteOptions::default(),
        )
        .await
    }

    pub(super) async fn execute_scoped_table_creation(
        &self,
        caller: Caller,
        request_id: Option<String>,
        identity: String,
        change: CatalogChange,
        reader: Box<dyn RecordBatchReader + Send>,
        options: lance::WriteOptions,
    ) -> Result<i64, Status> {
        self.execute_scoped_catalog_creation(
            caller,
            request_id,
            identity,
            change,
            CatalogCreation::Table { reader, options },
        )
        .await
    }

    async fn execute_scoped_catalog_creation(
        &self,
        caller: Caller,
        request_id: Option<String>,
        identity: String,
        change: CatalogChange,
        creation: CatalogCreation,
    ) -> Result<i64, Status> {
        let write = scoped_write_state(&caller)?;
        let gate = tokio::time::timeout(
            self.app.execution_timeout,
            write.namespace_gate.clone().write_owned(),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse namespace write gate timed out"))?;
        let (caller, snapshot) = self.current_scoped_write(&caller, &write).await?;
        let access = &Self::warehouse_reader(&caller)?.access;
        let policy = Access::for_snapshot(snapshot.ownership());
        let (key, change) = match (&creation, change) {
            (
                CatalogCreation::Namespace,
                CatalogChange::CreateNamespace {
                    path,
                    if_not_exists,
                    database: false,
                },
            ) => (
                lance::ledger_key(&path),
                policy.bind_scoped_namespace_creation(access, path, if_not_exists)?,
            ),
            (
                CatalogCreation::Table { .. },
                CatalogChange::CreateTable {
                    path,
                    if_not_exists,
                },
            ) => (
                lance::ledger_key(&path),
                policy.bind_catalog(
                    &access.principal,
                    CatalogChange::CreateTable {
                        path,
                        if_not_exists,
                    },
                )?,
            ),
            _ => return Err(Status::internal("Unexpected warehouse creation command")),
        };
        let owner = access.principal.id.to_string();
        if let Some(id) = request_id.as_deref() {
            if let Some(rows) = write
                .journal
                .request_result(id, &identity, Some(&key), Some(&owner))
                .await?
            {
                return Ok(rows);
            }
        }
        write.journal.reconcile(None).await?;
        write.journal.admit_namespace_change().await?;
        let is_namespace = matches!(creation, CatalogCreation::Namespace);
        let intent = tokio::time::timeout(self.app.execution_timeout, async {
            if is_namespace {
                snapshot.prepare_create_namespace(&change).await
            } else {
                snapshot.prepare_create_table(&change).await
            }
        })
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse manifest validation timed out"))?
        .map_err(|_| {
            Status::failed_precondition("Warehouse catalog creation preconditions were not met")
        })?;
        // As with INSERT, a disconnected client cannot release the gate while
        // publication is in flight. The persisted intent precedes all staging.
        tokio::spawn(async move {
            let _gate = gate;
            let op = write
                .journal
                .begin_request(key, &identity, intent.clone(), request_id, Some(owner))
                .await?;
            let result = match creation {
                CatalogCreation::Namespace => {
                    snapshot.publish_create_namespace(&intent, &change).await
                }
                CatalogCreation::Table { reader, options } => {
                    snapshot
                        .publish_create_from_reader(&intent, &change, reader, options)
                        .await
                }
            };
            let rows = match result {
                Ok(rows) => i64::try_from(rows).map_err(|e| operation_error(&op.id, e))?,
                Err(_) => {
                    if let Ok(resolved) = write.journal.recover(&op.id).await {
                        if let Some(rows) = resolved.rows {
                            return Ok(rows);
                        }
                    }
                    return Err(operation_error(
                        &op.id,
                        "Warehouse catalog publication could not be confirmed",
                    ));
                }
            };
            write
                .journal
                .committed(&op.id, rows)
                .await
                .map_err(|e| operation_error(&op.id, e))?;
            Ok(rows)
        })
        .await
        .map_err(write_status)?
    }

    pub(super) async fn execute_scoped_insert(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: Caller,
    ) -> Result<i64, Status> {
        let write = scoped_write_state(&caller)?;
        let (statement, path, source) = scoped_insert_statement(sql)?;
        let select = matches!(source, ScopedInsertSource::Select);
        if (select && !self.scoped_insert_select) || (!select && !self.scoped_insert_values) {
            return Err(Status::unimplemented(
                "This scoped INSERT form is not enabled",
            ));
        }
        let key = lance::ledger_key(&path);
        let gate = tokio::time::timeout(
            self.app.execution_timeout,
            write.namespace_gate.clone().read_owned(),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse namespace write gate timed out"))?;
        let guard =
            tokio::time::timeout(self.app.execution_timeout, write.lanes.acquire(key.clone()))
                .await
                .map_err(|_| Status::deadline_exceeded("Warehouse write lane timed out"))??;
        let (caller, snapshot) = self.current_scoped_write(&caller, &write).await?;
        let reader = Self::warehouse_reader(&caller)?;
        let principal = &reader.access.principal;
        let access = Access::for_snapshot(snapshot.ownership());
        if !access.allows_relation(
            principal,
            &path,
            lance::RelationKind::Table,
            Privilege::Insert,
        ) {
            return Err(Status::permission_denied(
                "Insufficient warehouse privileges",
            ));
        }
        let owner = principal.id.to_string();
        let journal = &write.journal;
        let replay = || async {
            match request_id.as_deref() {
                Some(id) => {
                    journal
                        .request_result(id, sql, Some(&key), Some(&owner))
                        .await
                }
                None => Ok(None),
            }
        };
        if !select {
            if let Some(rows) = replay().await? {
                return Ok(rows);
            }
            journal.admit(&key).await?;
        }
        let (provider, intent) =
            tokio::time::timeout(self.app.execution_timeout, snapshot.prepare_append(&path))
                .await
                .map_err(|_| Status::deadline_exceeded("Warehouse table open timed out"))?
                .map_err(|_| Status::unavailable("Warehouse table unavailable"))?;
        let (ctx, plan) = tokio::time::timeout(self.app.execution_timeout, async {
            let ctx = self.app.remote_session().await.map_err(internal)?;
            remove_table_functions(&ctx);
            if select {
                snapshot
                    .register(
                        &ctx,
                        access.visible_namespaces(principal),
                        &access.table_paths(principal, Privilege::Select),
                    )
                    .await
                    .map_err(|_| Status::unavailable("Warehouse source catalog unavailable"))?;
            } else {
                ctx.register_catalog(lance::ROOT_CATALOG, Arc::new(MemoryCatalogProvider::new()));
            }
            let plan = plan_insert_with_hidden_target(
                &ctx,
                statement,
                lance::table_reference(&path),
                Arc::new(provider),
            )
            .await?;
            if select {
                require_native_sources(&plan)?;
            }
            Ok::<_, Status>((ctx, plan))
        })
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse INSERT planning timed out"))??;
        // Validate all current source grants before even returning a recorded
        // outcome. This plans the source but never executes it on replay.
        if select {
            if let Some(rows) = replay().await? {
                return Ok(rows);
            }
            journal.admit(&key).await?;
        }
        let mutation = JournaledMutation {
            ctx,
            plan,
            intent,
            key,
        };
        let service = self.clone();
        let sql = sql.to_owned();
        // Once submission starts, a dropped client must not release the lane.
        tokio::spawn(async move {
            let (_gate, _lane) = (gate, guard);
            service
                .execute_journaled_mutation(&write.journal, mutation, &sql, request_id, Some(owner))
                .await
        })
        .await
        .map_err(write_status)?
    }

    async fn current_scoped_write(
        &self,
        caller: &Caller,
        write: &WarehouseWrite,
    ) -> Result<(Caller, lance::ScopedCatalogSnapshot), Status> {
        let session = caller
            .session
            .ok_or_else(|| Status::unauthenticated("Session required"))?;
        let auth = self
            .auth
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("Session required"))?;
        // The request could have waited for its payload or a busy lane. Fetch
        // current grants before authorizing both a new write and a replay.
        let caller = auth.recheck_session(session).await?;
        let reader = Self::warehouse_reader(&caller)?;
        let snapshot =
            tokio::time::timeout(self.app.execution_timeout, reader.catalog.scoped_snapshot())
                .await
                .map_err(|_| Status::deadline_exceeded("Warehouse catalog read timed out"))?
                .map_err(|_| Status::unavailable("Warehouse catalog unavailable"))?;
        if snapshot.generation() != write.generation {
            return Err(Status::failed_precondition(
                "Warehouse catalog no longer matches its journal",
            ));
        }
        Ok((caller, snapshot))
    }
}

pub(super) fn scoped_write_state(caller: &Caller) -> Result<Arc<WarehouseWrite>, Status> {
    SqlService::warehouse_reader(caller)?
        .write_state
        .clone()
        .ok_or_else(|| {
            Status::permission_denied("Warehouse writes are not enabled for this session")
        })
}

fn require_native_sources(plan: &LogicalPlan) -> Result<(), Status> {
    let LogicalPlan::Dml(dml) = plan else {
        return Err(Status::internal("Expected INSERT plan"));
    };
    let unsupported = || Status::unimplemented("Scoped INSERT SELECT requires native tables only");
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
        .verify_plan(&dml.input)
        .map_err(|_| unsupported())?;
    if !dml
        .input
        .get_parameter_types()
        .map_err(|_| unsupported())?
        .is_empty()
    {
        return Err(unsupported());
    }
    let mut has_source = false;
    dml.input
        .apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                let provider = source_as_provider(&scan.source)?;
                if !provider
                    .downcast_ref::<lance::LanceProvider>()
                    .is_some_and(|p| p.as_table().is_some())
                {
                    return Err(datafusion::common::DataFusionError::Plan(
                        "Expected native warehouse source".into(),
                    ));
                }
                has_source = true;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(|_| unsupported())?;
    if !has_source {
        return Err(unsupported());
    }
    Ok(())
}
