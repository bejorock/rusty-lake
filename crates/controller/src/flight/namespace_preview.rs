//! Compose the transport gate, catalog intent, and access policy. Role/grant
//! edits and namespace admissions share the same serialization boundary.
use crate::{
    auth::Caller,
    authorization::{self, Access, Change, Privilege, RoleChange},
    catalog::{indexes, management},
    control::{Control, Postgres},
};
use tonic::Status;

use super::{status::internal, SqlService};

#[derive(Clone, Copy)]
enum WarehouseUpdate {
    Ddl,
    Dml(Privilege),
}

// Classify only. The catalog/DML planners still validate the full statement.
fn warehouse_update(sql: &str) -> Option<WarehouseUpdate> {
    use datafusion::sql::{
        parser::{DFParser, Statement},
        sqlparser::ast::{ObjectType, Statement as Ast},
    };
    let statements = DFParser::parse_sql(sql).ok()?;
    if statements.len() != 1 {
        return None;
    }
    let Statement::Statement(ast) = statements.front()? else {
        return None;
    };
    match ast.as_ref() {
        Ast::CreateTable(_)
        | Ast::CreateView(_)
        | Ast::Drop {
            object_type: ObjectType::Table | ObjectType::View,
            ..
        } => Some(WarehouseUpdate::Ddl),
        Ast::Insert(_) => Some(WarehouseUpdate::Dml(Privilege::Insert)),
        Ast::Delete(_) => Some(WarehouseUpdate::Dml(Privilege::Delete)),
        _ => None,
    }
}

impl SqlService {
    pub(super) fn require_warehouse_data(&self) -> Result<(), Status> {
        if self.namespace_preview {
            return Err(authorization::unavailable());
        }
        Ok(())
    }

    pub(super) fn namespace_pg(&self) -> Result<&Postgres, Status> {
        match self.app.fixed()?.journal.as_ref() {
            Control::Postgres(pg) if self.namespace_preview => Ok(pg),
            _ => Err(authorization::unavailable()),
        }
    }

    pub(super) fn stamp(&self, caller: &Caller) -> Result<crate::auth::AccountStamp, Status> {
        self.auth
            .as_ref()
            .ok_or_else(authorization::unavailable)?
            .managed_stamp(caller)
    }

    pub(super) async fn ownership_snapshot(&self) -> Result<(lance::WriteIntent, Access), Status> {
        let intent = lance::prepare_catalog_write(self.app.fixed()?.catalog.root())
            .await
            .map_err(internal)?;
        let access = Access::read(&intent).await?;
        Ok((intent, access))
    }

    pub(super) fn is_preview_update(&self, sql: &str) -> Result<bool, Status> {
        if authorization::parse(sql)?.is_some()
            || management::namespace_change(sql)?.is_some()
            || warehouse_update(sql).is_some()
            || indexes::protected(sql)?.is_some()
        {
            return Ok(true);
        }
        // Recognized but disabled catalog DDL is not a read. Return the same
        // preview error on prepare as on a direct update; never create a handle.
        if management::is_catalog_ddl(sql) {
            return Err(authorization::unavailable());
        }
        Ok(false)
    }

    pub(super) async fn preview_update(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: Caller,
    ) -> Result<i64, Status> {
        let command = authorization::parse(sql)?;
        let catalog = management::namespace_change(sql)?;
        let warehouse = warehouse_update(sql);
        let maintenance = indexes::protected(sql)?;
        if command.is_none() && catalog.is_none() && warehouse.is_none() && maintenance.is_none() {
            return Err(authorization::unavailable());
        }
        if request_id.is_some() && matches!(command, Some(Change::Role(_) | Change::Grant { .. })) {
            return Err(Status::invalid_argument(
                "Role and grant commands do not accept warehouse write request IDs",
            ));
        }
        let gate = self.namespace_gate.clone().write_owned().await;
        let service = self.clone();
        let sql = sql.to_owned();
        // First recheck the caller after acquiring the gate. An admitted
        // catalog publication retains the gate even if its client disconnects.
        tokio::spawn(async move {
            let _gate = gate;
            let pg = service.namespace_pg()?;
            let stamp = service.stamp(&caller)?;
            match command {
                Some(Change::Role(change)) => {
                    let access = if matches!(change, RoleChange::Drop(_)) {
                        service.check_pending_namespace_writes().await?;
                        Some(service.ownership_snapshot().await?.1)
                    } else {
                        None
                    };
                    authorization::role_change(pg, stamp, &change, access.as_ref()).await
                }
                Some(Change::Grant {
                    grant,
                    resource,
                    path,
                    grantee,
                    privileges,
                }) => {
                    service.check_pending_namespace_writes().await?;
                    let (_, access) = service.ownership_snapshot().await?;
                    access
                        .change_grants(pg, stamp, grant, (resource, &path), &grantee, &privileges)
                        .await
                }
                change => {
                    let owner = Some(format!("account:{}", stamp.id));
                    let maintenance = match maintenance {
                        Some(operation) => Some((operation, Access::principal(pg, stamp).await?)),
                        None => None,
                    };
                    if let Some(id) = request_id.as_deref() {
                        // A replay may have waited after RPC authentication. Check
                        // the account before examining any stored outcome, but
                        // don't require current privileges on the former object.
                        service
                            .auth
                            .as_ref()
                            .ok_or_else(authorization::unavailable)?
                            .require_current_account(&caller)
                            .await?;
                        if let Some(rows) = service
                            .app
                            .fixed()?
                            .journal
                            .request_result(id, &sql, None, owner.as_deref())
                            .await?
                        {
                            return Ok(rows);
                        }
                    }
                    if let Some((operation, principal)) = maintenance {
                        service.check_pending_catalog().await?;
                        let (_, access) = service.ownership_snapshot().await?;
                        let path = operation.path()?;
                        access.require_table_owner(&principal, &path)?;
                        // Plan directly from the same authorized path. There is
                        // no broader catalog/function registry in this session.
                        let table = service
                            .app
                            .fixed()?
                            .catalog
                            .table_at(&path)
                            .await
                            .map_err(internal)?;
                        let ctx = service.app.remote_session().await.map_err(internal)?;
                        let plan = operation.plan_on(&ctx, &table).await?;
                        return service
                            .execute_mutation_plan(ctx, plan, &sql, request_id, owner)
                            .await;
                    }
                    if let Some(WarehouseUpdate::Dml(privilege)) = warehouse {
                        service.check_pending_catalog().await?;
                        let (intent, access, principal) = service.scoped_access(&caller).await?;
                        let scope = Self::scope(&intent, &access, &principal);
                        let (ctx, plan) = service
                            .plan_protected_mutation(&sql, scope, &access, &principal)
                            .await?;
                        let datafusion::logical_expr::LogicalPlan::Dml(dml) = &plan else {
                            return Err(authorization::unavailable());
                        };
                        let name = &dml.table_name;
                        let path = management::target(name.table(), name.catalog(), name.schema())?;
                        if !access.allows_relation(
                            &principal,
                            &path,
                            lance::RelationKind::Table,
                            privilege,
                        ) {
                            return Err(Status::permission_denied(
                                "Insufficient warehouse privileges",
                            ));
                        }
                        return service
                            .execute_mutation_plan(ctx, plan, &sql, request_id, owner)
                            .await;
                    }
                    service.check_pending_namespace_writes().await?;
                    let (intent, access) = service.ownership_snapshot().await?;
                    let (change, reader) = match change {
                        Some(Change::Owner {
                            resource,
                            path,
                            owner,
                        }) => (
                            access.transfer(pg, stamp, resource, path, owner).await?,
                            None,
                        ),
                        None if catalog.is_some() => {
                            let principal = Access::principal(pg, stamp).await?;
                            (
                                access.bind_catalog(
                                    &principal,
                                    catalog.expect("checked namespace command"),
                                )?,
                                None,
                            )
                        }
                        None => {
                            let principal = Access::principal(pg, stamp).await?;
                            let scope = Self::scope(&intent, &access, &principal);
                            let ctx = service.scoped_session(&scope, false, false).await?;
                            let (change, reader) = management::catalog_change_in(
                                &service.app.fixed()?.catalog,
                                &sql,
                                Some(&ctx),
                            )
                            .await?;
                            (access.bind_catalog(&principal, change)?, reader)
                        }
                        _ => unreachable!(),
                    };
                    service
                        .publish_catalog_update(&sql, change, reader, intent, request_id, owner)
                        .await
                }
            }
        })
        .await
        .map_err(internal)?
    }

    async fn check_pending_namespace_writes(&self) -> Result<(), Status> {
        let journal = &self.app.fixed()?.journal;
        journal.reconcile(None).await?;
        journal.admit_namespace_change().await
    }

    pub(super) async fn preview_drop_user(
        &self,
        caller: &Caller,
        name: &str,
        if_exists: bool,
    ) -> Result<i64, Status> {
        let gate = self.namespace_gate.clone().write_owned().await;
        let service = self.clone();
        let (caller, name) = (caller.clone(), name.to_owned());
        // A disconnect must not race an in-flight PostgreSQL account drop
        // against the target of a subsequent ownership transfer.
        tokio::spawn(async move {
            let _gate = gate;
            let pg = service.namespace_pg()?;
            let stamp = service.stamp(&caller)?;
            service.check_pending_namespace_writes().await?;
            let (_, access) = service.ownership_snapshot().await?;
            authorization::drop_user(&access, pg, stamp, &name, if_exists).await
        })
        .await
        .map_err(internal)?
    }
}
