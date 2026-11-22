use ballista::extension::{SessionConfigExt, SessionContextExt};
use clap::Parser;
use datafusion::{
    execution::SessionStateBuilder,
    prelude::{SessionConfig, SessionContext},
};
use lance::LanceCatalog;
use std::{net::SocketAddr, sync::Arc};
mod control;
mod environment;
mod flight;
mod fts;
mod journal;
#[cfg(test)]
mod journal_tests;
mod management;
mod postgres;
#[cfg(test)]
mod postgres_extra_tests;
#[cfg(test)]
mod postgres_tests;

#[derive(Parser)]
#[command(about = "Lance catalog and SQL service over Arrow Flight SQL")]
struct Args {
    #[arg(
        long,
        env = "BALLISTA_SCHEDULER",
        default_value = "df://127.0.0.1:51050"
    )]
    scheduler: String,
    #[arg(long, env = "LANCE_CATALOG_ROOT")]
    catalog_root: String,
    #[arg(long, default_value = "127.0.0.1:50060")]
    flight_bind: SocketAddr,
    /// Maximum cumulative Arrow Flight payload bytes per ingestion.
    #[arg(long, default_value_t = 4 * 1024 * 1024 * 1024u64)]
    max_upload_bytes: u64,
    /// Durable local write journal; preserve this directory across restarts.
    #[arg(long, default_value = ".erica-state")]
    state_dir: std::path::PathBuf,
    /// Bound remote query/write execution so a lost scheduler cannot hang a request indefinitely.
    #[arg(long, default_value_t = 60)]
    execution_timeout_seconds: u64,
    /// PostgreSQL control database (PG_HOST/PG_PORT/PG_USER/PG_PASSWORD).
    /// Omit only for explicitly local, single-host development.
    #[arg(long, env = "ERICA_CONTROL_DATABASE")]
    control_database: Option<String>,
    /// Offline import of --state-dir into an EMPTY PostgreSQL ledger, then exit.
    /// Stop the old frontend first. The local journal is retained unchanged.
    #[arg(long, requires = "control_database", conflicts_with = "recover_write")]
    import_local_state: bool,
    /// Offline recovery of one journaled DML/index/catalog write; fence or recover its
    /// result, then exit without starting the SQL server. Same state/root required.
    #[arg(long)]
    recover_write: Option<uuid::Uuid>,
}
#[derive(Clone)]
struct App {
    scheduler: String,
    catalog: Arc<LanceCatalog>,
    max_upload_bytes: u64,
    execution_timeout: std::time::Duration,
    journal: Arc<control::Control>,
}
impl App {
    async fn session(&self) -> anyhow::Result<SessionContext> {
        let config = SessionConfig::new_with_ballista()
            .with_default_catalog_and_schema(lance::DATABASE, lance::DEFAULT_SCHEMA)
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
        for database in self.catalog.database_names().await? {
            let scoped = self.catalog.for_database(&database).await?;
            let mut rows = Vec::new();
            for schema in scoped.schema_names().await? {
                for name in scoped.table_names_in(&schema).await? {
                    let table = scoped.table_in(&schema, &name).await?;
                    fts_tables.push((
                        format!("{database}.{schema}.{name}"),
                        Arc::new(table.clone()),
                    ));
                    rows.push(format!(
                        "('{}', '{}', {}, {})",
                        schema.replace('\'', "''"),
                        name.replace('\'', "''"),
                        table.version(),
                        table.fragment_count()
                    ));
                }
            }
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
            let operations = self.journal.operations().await?;
            let rows = operations
                .iter()
                .filter(|op| op.key[0] == database)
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
async fn read_query(
    ctx: &SessionContext,
    sql: &str,
) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    use datafusion::execution::context::SQLOptions;
    Ok(ctx
        .sql_with_options(
            sql,
            SQLOptions::new()
                .with_allow_ddl(false)
                .with_allow_dml(false)
                .with_allow_statements(false),
        )
        .await?)
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    environment::load()?;
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let journal = Arc::new(match &args.control_database {
        Some(database) => control::Control::Postgres(
            postgres::Postgres::open(database, &args.catalog_root).await?,
        ),
        None => {
            control::Control::Local(journal::Journal::open(&args.state_dir, &args.catalog_root)?)
        }
    });
    if args.import_local_state {
        let local = journal::Journal::open(&args.state_dir, &args.catalog_root)?;
        if let control::Control::Postgres(pg) = journal.as_ref() {
            pg.import(local.operations()?).await?;
        }
        println!("Local operation ledger imported; keep the original state backup. Run only PostgreSQL-backed frontends for this root.");
        return Ok(());
    }
    journal.reconcile(None).await?;
    if let Some(id) = args.recover_write {
        let operation = journal.recover(&id.to_string()).await?;
        println!(
            "operation={} state={} affected_rows={:?}",
            operation.id, operation.state, operation.rows
        );
        return Ok(());
    }
    let app = App {
        journal,
        scheduler: args.scheduler,
        catalog: Arc::new(LanceCatalog::open(&args.catalog_root).await?),
        max_upload_bytes: args.max_upload_bytes,
        execution_timeout: std::time::Duration::from_secs(args.execution_timeout_seconds.max(1)),
    };
    app.session().await?;
    let flight =
        arrow_flight::flight_service_server::FlightServiceServer::new(flight::SqlService::new(app))
            .max_decoding_message_size(64 * 1024 * 1024);
    let listener = tokio::net::TcpListener::bind(args.flight_bind).await?;
    eprintln!(
        "Arrow Flight SQL available at grpc://{}",
        listener.local_addr()?
    );
    let incoming = futures::stream::unfold(listener, |listener| async {
        Some((listener.accept().await.map(|(socket, _)| socket), listener))
    });
    tonic::transport::Server::builder()
        .add_service(flight)
        .serve_with_incoming_shutdown(incoming, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
#[cfg(test)]
mod database_tests;
#[cfg(test)]
mod flight_tests;
#[cfg(test)]
mod fts_tests;
#[cfg(test)]
mod management_tests;
#[cfg(test)]
mod namespace_tests;
mod writes;
