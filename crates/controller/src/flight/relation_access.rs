//! Build the only warehouse catalog visible to a caller in protected mode.
//! Both SQL lookup and search table functions use this same allow-list.
use std::{collections::BTreeSet, sync::Arc};

use datafusion::{
    prelude::{SessionConfig, SessionContext},
    sql::parser::Statement,
};
use lance::{ObjectPath, ScopedCatalogSnapshot, WriteKind};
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
        if self
            .app
            .fixed()?
            .journal
            .operations()
            .await?
            .iter()
            .any(|op| {
                op.state == "pending"
                    && (op.intent.kind == WriteKind::Catalog || op.intent.uri == OPAQUE_URI)
            })
        {
            return Err(Status::failed_precondition(
                "Unresolved catalog operation blocks protected access",
            ));
        }
        Ok(())
    }

    pub(super) async fn read_scope(&self, caller: &Caller) -> Result<ReadScope, Status> {
        if self.app.is_scoped() {
            return Ok(self.warehouse_scope(caller).await?.1);
        }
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

    pub(super) async fn warehouse_scope(
        &self,
        caller: &Caller,
    ) -> Result<(ScopedCatalogSnapshot, ReadScope), Status> {
        let reader = Self::warehouse_reader(caller)?;
        let snapshot =
            tokio::time::timeout(self.app.execution_timeout, reader.catalog.scoped_snapshot())
                .await
                .map_err(|_| Status::deadline_exceeded("Warehouse catalog read timed out"))?
                .map_err(|_| Status::unavailable("Warehouse catalog unavailable"))?;
        let access = Access::for_snapshot(snapshot.ownership());
        let principal = &reader.access.principal;
        let tables = access.table_paths(principal, Privilege::Select);
        let mut relations = tables.clone();
        relations.extend(
            access
                .readable_relations(principal)
                .into_iter()
                .filter(|path| {
                    snapshot
                        .views()
                        .get(path)
                        .is_some_and(|view| view.dependencies.is_subset(&tables))
                }),
        );
        let scope = ReadScope {
            namespaces: access.visible_namespaces(principal),
            relations,
            tables,
            generation: snapshot.generation().to_owned(),
            version: snapshot.version(),
        };
        Ok((snapshot, scope))
    }

    pub(super) async fn warehouse_session(
        &self,
        caller: &Caller,
        remote: bool,
    ) -> Result<(SessionContext, ScopedCatalogSnapshot, ReadScope), Status> {
        let (snapshot, scope) = self.warehouse_scope(caller).await?;
        let ctx = self.read_session(remote).await?;
        snapshot
            .register(&ctx, scope.namespaces.iter().cloned(), &scope.tables)
            .await
            .map_err(internal)?;
        Ok((ctx, snapshot, scope))
    }

    pub(super) async fn register_warehouse_views(
        &self,
        ctx: &SessionContext,
        snapshot: &ScopedCatalogSnapshot,
        scope: &ReadScope,
        statement: Option<&Statement>,
    ) -> Result<(), Status> {
        use crate::catalog::views;
        if snapshot.views().is_empty() {
            return Ok(());
        }
        let (referenced, discover_all) = match statement {
            Some(statement) => views::referenced_views(ctx, statement)
                .map_err(|err| Status::invalid_argument(err.to_string()))?,
            None => (BTreeSet::new(), true),
        };
        if !discover_all && referenced.is_empty() {
            return Ok(());
        }
        let definitions = snapshot
            .views()
            .iter()
            .filter(|(path, _)| {
                scope.relations.contains(*path) && (discover_all || referenced.contains(*path))
            })
            .map(|(path, view)| (path.clone(), view.clone()))
            .collect();
        // Compile against the base-only context before registering any search
        // functions or views. Never publish stored SQL in scoped metadata.
        tokio::time::timeout(
            self.app.execution_timeout,
            views::register(ctx, definitions, |_| false, false),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse view setup timed out"))?
        .map_err(|_| Status::unavailable("Warehouse views unavailable"))
    }

    pub(super) async fn register_warehouse_search(
        &self,
        ctx: &SessionContext,
        scope: &ReadScope,
        statement: &Statement,
    ) -> Result<(), Status> {
        use crate::catalog::names::uses_table_function;
        let fts = uses_table_function(statement, "fts_search");
        let fts_indexes = uses_table_function(statement, "fts_indexes");
        let vector_indexes = uses_table_function(statement, "vector_indexes");
        let vector = ["vector_search", "vector_search_ann"]
            .iter()
            .any(|name| uses_table_function(statement, name));
        if !fts && !fts_indexes && !vector && !vector_indexes {
            return Ok(());
        }
        let tables = tokio::time::timeout(
            self.app.execution_timeout,
            warehouse_search_sources(ctx, &scope.tables),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse search setup timed out"))?
        .map_err(|_| Status::unavailable("Warehouse search sources unavailable"))?;
        if fts {
            lance::register_fts_search(ctx, tables.clone());
        }
        if vector {
            lance::register_vector(ctx, tables.clone());
        }
        if fts_indexes {
            lance::register_scoped_fts_indexes(ctx, tables.clone());
        }
        if vector_indexes {
            lance::register_scoped_vector_indexes(ctx, tables);
        }
        Ok(())
    }

    pub(super) async fn scoped_session(
        &self,
        scope: &ReadScope,
        remote: bool,
        include_views: bool,
    ) -> Result<SessionContext, Status> {
        let ctx = self.read_session(remote).await?;
        let catalog = &self.app.fixed()?.catalog;
        catalog
            .register_scoped(&ctx, scope.namespaces.iter().cloned(), Some(&scope.tables))
            .await
            .map_err(internal)?;
        if include_views {
            let mut definitions = lance::view_definitions(catalog.root())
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
                let table = catalog.table_at(path).await.map_err(internal)?;
                tables.push((lance::quoted_path(path), Arc::new(table)));
            }
            lance::register_vector(&ctx, tables.clone());
            lance::register_fts(&ctx, tables);
        }
        Ok(ctx)
    }

    async fn read_session(&self, remote: bool) -> Result<SessionContext, Status> {
        let ctx = if remote {
            self.app.remote_session().await.map_err(internal)?
        } else {
            SessionContext::new_with_config(
                SessionConfig::new()
                    .with_default_catalog_and_schema(lance::ROOT_CATALOG, lance::ROOT_SCHEMA)
                    .with_create_default_catalog_and_schema(false),
            )
        };
        // Default DataFusion table functions can open external data sources.
        remove_table_functions(&ctx);
        Ok(ctx)
    }
}

async fn warehouse_search_sources(
    ctx: &SessionContext,
    tables: &BTreeSet<ObjectPath>,
) -> datafusion::common::Result<Vec<(String, Arc<lance::LanceTable>)>> {
    // UDTF planning is synchronous. Load the admitted providers through the
    // query's catalog, so search and ordinary SQL share the same pinned tables.
    let mut sources = Vec::with_capacity(tables.len());
    for path in tables {
        let provider = ctx.table_provider(lance::table_reference(path)).await?;
        let table = provider
            .downcast_ref::<lance::LanceProvider>()
            .and_then(lance::LanceProvider::as_table)
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Internal(
                    "Expected native warehouse table".into(),
                )
            })?;
        sources.push((lance::quoted_path(path), Arc::new(table.clone())));
    }
    Ok(sources)
}

pub(super) fn remove_table_functions(ctx: &SessionContext) {
    for name in ctx.state().table_functions().keys() {
        ctx.deregister_udtf(name);
    }
}
