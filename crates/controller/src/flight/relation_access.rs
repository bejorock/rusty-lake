//! Build the only warehouse catalog visible to a caller in protected mode.
//! Both SQL lookup and search table functions use this same allow-list.
use std::{collections::BTreeSet, sync::Arc};

use datafusion::prelude::{SessionConfig, SessionContext};
use lance::{ObjectPath, WriteKind};
use tonic::Status;

use super::{status::internal, SqlService};
use crate::{
    auth::Caller,
    authorization::{Access, Principal, Privilege},
    control::postgres::OPAQUE_URI,
};

#[derive(Clone)]
pub(super) struct ReadScope {
    pub(super) namespaces: BTreeSet<ObjectPath>,
    tables: BTreeSet<ObjectPath>,
    relations: BTreeSet<ObjectPath>,
    generation: String,
    version: u64,
}

impl ReadScope {
    pub(super) fn includes_table(&self, path: &[String]) -> bool {
        self.tables.contains(path)
    }

    pub(super) fn still_admitted(&self, current: &Self) -> bool {
        self.generation == current.generation
            && self.version == current.version
            && self.namespaces.is_subset(&current.namespaces)
            && self.relations.is_subset(&current.relations)
            && self.tables.is_subset(&current.tables)
    }
}

impl SqlService {
    pub(super) async fn scoped_access(
        &self,
        caller: &Caller,
    ) -> Result<(lance::WriteIntent, Access, Principal), Status> {
        let (intent, access) = self.ownership_snapshot().await?;
        let principal = Access::principal(self.namespace_pg()?, self.stamp(caller)?).await?;
        Ok((intent, access, principal))
    }

    /// Caller must hold the namespace gate. Unresolved catalog publication
    /// could change ownership after this check; don't admit a read on stale ACLs.
    pub(super) async fn check_pending_catalog(&self) -> Result<(), Status> {
        if self.app.journal.operations().await?.iter().any(|op| {
            op.state == "pending"
                && (op.intent.kind == WriteKind::Catalog || op.intent.uri == OPAQUE_URI)
        }) {
            return Err(Status::failed_precondition(
                "Unresolved catalog operation blocks protected access",
            ));
        }
        Ok(())
    }

    pub(super) async fn read_scope(&self, caller: &Caller) -> Result<ReadScope, Status> {
        self.check_pending_catalog().await?;
        let (intent, access, principal) = self.scoped_access(caller).await?;
        self.apply_read_policy(
            Self::scope(&intent, &access, &principal),
            &access,
            &principal,
        )
        .await
    }

    pub(super) async fn apply_read_policy(
        &self,
        mut scope: ReadScope,
        access: &Access,
        principal: &Principal,
    ) -> Result<ReadScope, Status> {
        if let Some(policy) = self.app.extensions.warehouse_read_policy() {
            let readable = access.readable_relation_identities(&scope.relations);
            let denied = tokio::time::timeout(
                self.app.execution_timeout,
                policy.denied_relations(principal.id, &readable),
            )
            .await
            .map_err(|_| Status::deadline_exceeded("Warehouse read policy timed out"))?
            .map_err(|_| Status::unavailable("Warehouse read policy unavailable"))?;
            for relation in readable {
                if denied.contains(&relation.id) {
                    scope.relations.remove(&relation.path);
                    scope.tables.remove(&relation.path);
                }
            }
        }
        Ok(scope)
    }

    pub(super) fn scope(
        intent: &lance::WriteIntent,
        access: &Access,
        principal: &Principal,
    ) -> ReadScope {
        ReadScope {
            namespaces: access.visible_namespaces(principal),
            tables: access.table_paths(principal, Privilege::Select),
            relations: access.readable_relations(principal),
            generation: intent.creation_transaction.clone(),
            version: intent.read_version,
        }
    }

    pub(super) async fn scoped_session(
        &self,
        scope: &ReadScope,
        remote: bool,
        include_views: bool,
    ) -> Result<SessionContext, Status> {
        let ctx = if remote {
            self.app.remote_session().await.map_err(internal)?
        } else {
            SessionContext::new_with_config(
                SessionConfig::new()
                    .with_default_catalog_and_schema(lance::ROOT_CATALOG, lance::ROOT_SCHEMA)
                    .with_create_default_catalog_and_schema(false),
            )
        };
        // Default DataFusion table functions include external data sources.
        // In the preview the only functions that can open tables are ours.
        for name in ctx.state().table_functions().keys() {
            ctx.deregister_udtf(name);
        }
        self.app
            .catalog
            .register_scoped(&ctx, scope.namespaces.iter().cloned(), Some(&scope.tables))
            .await
            .map_err(internal)?;
        if include_views {
            let mut definitions = lance::view_definitions(self.app.catalog.root())
                .await
                .map_err(internal)?;
            definitions.retain(|path, view| {
                scope.relations.contains(path) && view.dependencies.is_subset(&scope.tables)
            });
            crate::catalog::views::register(&ctx, definitions, |_| false, false)
                .await
                .map_err(internal)?;
        }
        if remote {
            let mut tables = Vec::with_capacity(scope.tables.len());
            for path in &scope.tables {
                let table = self.app.catalog.table_at(path).await.map_err(internal)?;
                tables.push((lance::quoted_path(path), Arc::new(table)));
            }
            lance::register_vector(&ctx, tables.clone());
            lance::register_fts(&ctx, tables);
        }
        Ok(ctx)
    }
}
