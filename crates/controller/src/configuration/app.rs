//! Application state and the DataFusion session each request is served from.
use ballista::extension::{SessionConfigExt, SessionContextExt};
use datafusion::{
    execution::SessionStateBuilder,
    prelude::{SessionConfig, SessionContext},
};
use lance::LanceCatalog;
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct App {
    pub(crate) scheduler: String,
    pub(crate) fixed: Option<FixedWarehouse>,
    pub(crate) max_upload_bytes: u64,
    pub(crate) execution_timeout: std::time::Duration,
    pub(crate) extensions: crate::QueryExtensions,
}

#[derive(Clone)]
pub(crate) struct FixedWarehouse {
    pub(crate) catalog: Arc<LanceCatalog>,
    pub(crate) journal: Arc<crate::control::Control>,
}

impl App {
    pub(crate) fn fixed(&self) -> Result<&FixedWarehouse, tonic::Status> {
        self.fixed.as_ref().ok_or_else(|| {
            tonic::Status::permission_denied("Operation unavailable in a scoped warehouse session")
        })
    }

    pub(crate) fn is_scoped(&self) -> bool {
        self.fixed.is_none()
    }

    pub(crate) async fn remote_session(&self) -> anyhow::Result<SessionContext> {
        let config = SessionConfig::new_with_ballista()
            .with_default_catalog_and_schema(lance::ROOT_CATALOG, lance::ROOT_SCHEMA)
            .with_create_default_catalog_and_schema(false)
            .with_information_schema(true)
            .with_target_partitions(4)
            .with_ballista_logical_extension_codec(self.extensions.execution().logical_codec())
            .with_ballista_physical_extension_codec(self.extensions.execution().physical_codec());
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .build();
        Ok(SessionContext::remote_with_state(&self.scheduler, state).await?)
    }

    pub(crate) async fn session(&self) -> anyhow::Result<SessionContext> {
        let fixed = self.fixed()?;
        let ctx = self.remote_session().await?;
        fixed.catalog.register(&ctx).await?;
        // Storage details have no standard Flight SQL metadata fields. Expose
        // them as a normal SQL-readable system table, not a custom RPC.
        use datafusion::{catalog::MemorySchemaProvider, datasource::ViewTable};
        let mut fts_tables = Vec::new();
        let mut storage_rows = std::collections::BTreeMap::<String, Vec<String>>::new();
        let operations = fixed.journal.operations().await?;
        for namespace in fixed.catalog.namespace_paths().await? {
            let (database, schema) = lance::sql_namespace(&namespace);
            let rows = storage_rows.entry(database.into()).or_default();
            for name in fixed.catalog.table_names_at(&namespace).await? {
                let mut path = namespace.clone();
                path.push(name.clone());
                let table = fixed.catalog.table_at(&path).await?;
                // Catalogs can be shared with another Lance implementation.
                // Do not interpolate externally registered names into SQL.
                let schema = schema.replace('\'', "''");
                let name = name.replace('\'', "''");
                rows.push(format!(
                    "('{schema}', '{name}', {}, {})",
                    table.version(),
                    table.fragment_count()
                ));
                fts_tables.push((lance::quoted_path(&path), Arc::new(table)));
            }
        }
        let all_storage_rows = storage_rows.values().flatten().cloned().collect::<Vec<_>>();
        for (database, rows) in storage_rows {
            let root_catalog = database == lance::ROOT_CATALOG;
            let rows = if root_catalog {
                &all_storage_rows
            } else {
                &rows
            };
            let sql = if rows.is_empty() {
                "SELECT CAST(NULL AS VARCHAR) AS table_schema, CAST(NULL AS VARCHAR) AS table_name, CAST(NULL AS BIGINT) AS version, CAST(NULL AS BIGINT) AS fragments WHERE false".to_owned()
            } else {
                format!(
                "SELECT * FROM (VALUES {}) AS storage_tables(table_schema, table_name, version, fragments)",
                rows.join(",")
            )
            };
            // Values/ViewTable have built-in DataFusion protobuf support; MemTable
            // would require a custom distributed provider codec.
            let plan = SessionContext::new()
                .sql(&sql)
                .await?
                .into_unoptimized_plan();
            use datafusion::catalog::SchemaProvider;
            let system = Arc::new(MemorySchemaProvider::new());
            system.register_table("tables".into(), Arc::new(ViewTable::new(plan, None)))?;
            let rows = operations
                .iter()
                .filter(|op| root_catalog || op.key[0] == database)
                .map(|op| {
                    format!(
                        "('{}','{}','{}','{}','{}','{}',{},'{}',{})",
                        op.id,
                        op.key[1],
                        op.key[2],
                        op.state,
                        op.intent.uri.replace('\'', "''"),
                        op.intent.mutation_id,
                        op.intent.read_version,
                        op.intent.creation_transaction.replace('\'', "''"),
                        op.rows
                            .map_or("CAST(NULL AS BIGINT)".into(), |n| n.to_string())
                    )
                })
                .collect::<Vec<_>>();
            let sql = if rows.is_empty() {
                "SELECT CAST(NULL AS VARCHAR) AS operation_id, CAST(NULL AS VARCHAR) AS table_schema, CAST(NULL AS VARCHAR) AS table_name, CAST(NULL AS VARCHAR) AS state, CAST(NULL AS VARCHAR) AS dataset_uri, CAST(NULL AS VARCHAR) AS mutation_id, CAST(NULL AS BIGINT) AS read_version, CAST(NULL AS VARCHAR) AS creation_transaction, CAST(NULL AS BIGINT) AS affected_rows WHERE false".to_owned()
            } else {
                format!("SELECT * FROM (VALUES {}) AS operations(operation_id,table_schema,table_name,state,dataset_uri,mutation_id,read_version,creation_transaction,affected_rows)", rows.join(","))
            };
            let plan = SessionContext::new()
                .sql(&sql)
                .await?
                .into_unoptimized_plan();
            system.register_table(
                "write_operations".into(),
                Arc::new(ViewTable::new(plan, None)),
            )?;
            ctx.catalog(&database)
                .ok_or_else(|| anyhow::anyhow!("Database disappeared during discovery"))?
                .register_schema("system", system)?;
        }
        lance::register_vector(&ctx, fts_tables.clone());
        lance::register_fts(&ctx, fts_tables);
        rusty_lake_embedding::register(&ctx)?;
        Ok(ctx)
    }
}
pub(crate) async fn read_query(
    ctx: &SessionContext,
    sql: &str,
) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    let statement = crate::catalog::names::statement(ctx, sql)?;
    read_statement(ctx, statement).await
}

pub(crate) async fn read_statement(
    ctx: &SessionContext,
    statement: datafusion::sql::parser::Statement,
) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    use datafusion::execution::context::SQLOptions;
    let plan = ctx.state().statement_to_plan(statement).await?;
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
        .verify_plan(&plan)?;
    Ok(ctx.execute_logical_plan(plan).await?)
}
