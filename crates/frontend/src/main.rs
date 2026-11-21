use ballista::extension::{SessionConfigExt, SessionContextExt};
use clap::Parser;
use datafusion::{
    execution::SessionStateBuilder,
    prelude::{SessionConfig, SessionContext},
};
use lance::LanceCatalog;
use std::{net::SocketAddr, sync::Arc};
mod flight;
mod management;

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
}
#[derive(Clone)]
struct App {
    scheduler: String,
    catalog: Arc<LanceCatalog>,
    max_upload_bytes: u64,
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
        for database in self.catalog.database_names().await? {
            let scoped = self.catalog.for_database(&database).await?;
            let mut rows = Vec::new();
            for schema in scoped.schema_names().await? {
                for name in scoped.table_names_in(&schema).await? {
                    let table = scoped.table_in(&schema, &name).await?;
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
            ctx.catalog(&database)
                .ok_or_else(|| anyhow::anyhow!("Database disappeared during discovery"))?
                .register_schema("system", system)?;
        }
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
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let app = App {
        scheduler: args.scheduler,
        catalog: Arc::new(LanceCatalog::open(&args.catalog_root).await?),
        max_upload_bytes: args.max_upload_bytes,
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
mod management_tests;
#[cfg(test)]
mod namespace_tests;
