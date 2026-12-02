//! Admit an INSERT destination with native grants, then resolve its query
//! source using the caller's narrower read catalog.
use datafusion::{logical_expr::LogicalPlan, prelude::SessionContext, sql::parser::Statement};
use tonic::Status;

use super::{relation_access::ReadScope, status::internal, SqlService};
use crate::{
    authorization::{Access, Principal, Privilege},
    catalog::management,
};

impl SqlService {
    pub(super) async fn plan_protected_mutation(
        &self,
        sql: &str,
        scope: ReadScope,
        access: &Access,
        principal: &Principal,
    ) -> Result<(SessionContext, LogicalPlan), Status> {
        let statement = management::mutation_statement(sql)?;
        if self.app.extensions.warehouse_read_policy().is_none()
            || !management::has_insert_query_source(&statement)
        {
            let ctx = self.scoped_session(&scope, true, true).await?;
            let plan = management::plan_mutation(&ctx, statement).await?;
            return Ok((ctx, plan));
        }
        self.plan_restricted_insert(statement, scope, access, principal)
            .await
    }

    async fn plan_restricted_insert(
        &self,
        statement: Statement,
        native: ReadScope,
        access: &Access,
        principal: &Principal,
    ) -> Result<(SessionContext, LogicalPlan), Status> {
        let scope = self
            .apply_read_policy(native.clone(), access, principal)
            .await?;
        let ctx = self.scoped_session(&scope, true, true).await?;
        let name = management::insert_target(&ctx, &statement)?;
        let path = management::target(name.table(), name.catalog(), name.schema())?;
        // Preserve the native SELECT prerequisite and INSERT grant even when
        // the downstream policy would hide the target as a *source*.
        if !native.includes_table(&path)
            || !access.allows_relation(
                principal,
                &path,
                lance::RelationKind::Table,
                Privilege::Insert,
            )
        {
            return Err(Status::permission_denied(
                "Insufficient warehouse privileges",
            ));
        }
        let plan = if scope.includes_table(&path) {
            management::plan_mutation(&ctx, statement).await?
        } else {
            let table = self
                .app
                .fixed()?
                .catalog
                .table_at(&path)
                .await
                .map_err(internal)?;
            let provider = std::sync::Arc::new(lance::LanceProvider::table(table));
            management::plan_insert_with_hidden_target(&ctx, statement, name, provider).await?
        };
        Ok((ctx, plan))
    }
}
