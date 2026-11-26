//! Frontend configuration and runtime composition: CLI arguments, the shared
//! application state, and the DataFusion session each request is served from.
use ballista::extension::{SessionConfigExt, SessionContextExt};
use clap::Parser;
use datafusion::{
    execution::SessionStateBuilder,
    prelude::{SessionConfig, SessionContext},
};
use lance::LanceCatalog;
use std::{net::SocketAddr, sync::Arc};

#[derive(Parser)]
#[command(about = "Lance catalog and SQL service over Arrow Flight SQL")]
pub(crate) struct Args {
    #[arg(
        long,
        env = "BALLISTA_SCHEDULER",
        default_value = "df://127.0.0.1:51050"
    )]
    pub(crate) scheduler: String,
    #[arg(long, env = "LANCE_CATALOG_ROOT")]
    pub(crate) catalog_root: String,
    #[arg(long, default_value = "127.0.0.1:50060")]
    pub(crate) flight_bind: SocketAddr,
    /// Maximum cumulative Arrow Flight payload bytes per ingestion.
    #[arg(long, default_value_t = 4 * 1024 * 1024 * 1024u64)]
    pub(crate) max_upload_bytes: u64,
    /// Durable local write journal; preserve this directory across restarts.
    #[arg(long, default_value = ".erica-state")]
    pub(crate) state_dir: std::path::PathBuf,
    /// Bound remote query/write execution so a lost scheduler cannot hang a request indefinitely.
    #[arg(long, default_value_t = 60)]
    pub(crate) execution_timeout_seconds: u64,
    /// PostgreSQL control database (PG_HOST/PG_PORT/PG_USER/PG_PASSWORD).
    /// Omit only for explicitly local, single-host development.
    #[arg(long, env = "ERICA_CONTROL_DATABASE")]
    pub(crate) control_database: Option<String>,
    /// Offline import of --state-dir into an EMPTY PostgreSQL ledger, then exit.
    /// Stop the old frontend first. The local journal is retained unchanged.
    #[arg(long, requires = "control_database", conflicts_with = "recover_write")]
    pub(crate) import_local_state: bool,
    /// Offline recovery of one journaled DML/index/catalog write; fence or recover its
    /// result, then exit without starting the SQL server. Same state/root required.
    #[arg(long)]
    pub(crate) recover_write: Option<uuid::Uuid>,
    /// Offline cleanup preview for database.schema.table; stop the frontend first.
    #[arg(long, conflicts_with_all = ["recover_write", "import_local_state"])]
    pub(crate) cleanup_table: Option<String>,
    #[arg(long, default_value_t = 30)]
    pub(crate) retain_days: u32,
    /// Only consider orphan files; retain every manifest version.
    #[arg(long, requires = "cleanup_table")]
    pub(crate) orphans_only: bool,
    /// Delete candidates instead of previewing. Requires explicit quiescence confirmation.
    #[arg(long, requires_all = ["cleanup_table", "confirm_quiescent"])]
    pub(crate) execute_cleanup: bool,
    /// Operator confirms all readers/writers/old workers are stopped, including external SDK clients.
    #[arg(long, requires = "cleanup_table")]
    pub(crate) confirm_quiescent: bool,
}
#[derive(Clone)]
pub(crate) struct App {
    pub(crate) scheduler: String,
    pub(crate) catalog: Arc<LanceCatalog>,
    pub(crate) max_upload_bytes: u64,
    pub(crate) execution_timeout: std::time::Duration,
    pub(crate) journal: Arc<crate::control::Control>,
}
impl App {
    pub(crate) async fn session(&self) -> anyhow::Result<SessionContext> {
        let config = SessionConfig::new_with_ballista()
            .with_default_catalog_and_schema(lance::ROOT_CATALOG, lance::ROOT_SCHEMA)
            .with_create_default_catalog_and_schema(false)
            .with_information_schema(true)
            .with_target_partitions(4)
            .with_ballista_logical_extension_codec(lance::logical_codec())
            .with_ballista_physical_extension_codec(lance::physical_codec());
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .build();
        let ctx = SessionContext::remote_with_state(&self.scheduler, state).await?;
        self.catalog.register(&ctx).await?;
        // Storage details have no standard Flight SQL metadata fields. Expose
        // them as a normal SQL-readable system table, not a custom RPC.
        use datafusion::{catalog::MemorySchemaProvider, datasource::ViewTable};
        let mut fts_tables = Vec::new();
        let mut storage_rows = std::collections::BTreeMap::<String, Vec<String>>::new();
        let operations = self.journal.operations().await?;
        for namespace in self.catalog.namespace_paths().await? {
            let (database, schema) = lance::sql_namespace(&namespace);
            let rows = storage_rows.entry(database.into()).or_default();
            for name in self.catalog.table_names_at(&namespace).await? {
                let mut path = namespace.clone();
                path.push(name.clone());
                let table = self.catalog.table_at(&path).await?;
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
        erica_embedding::register(&ctx)?;
        Ok(ctx)
    }
}
pub(crate) async fn read_query(
    ctx: &SessionContext,
    sql: &str,
) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    use datafusion::execution::context::SQLOptions;
    let statement = crate::catalog::names::statement(ctx, sql)?;
    let plan = ctx.state().statement_to_plan(statement).await?;
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
        .verify_plan(&plan)?;
    Ok(ctx.execute_logical_plan(plan).await?)
}
