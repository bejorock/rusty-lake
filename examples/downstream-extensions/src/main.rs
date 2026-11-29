//! Separate Cargo consumer: all server and worker APIs used here are public.
mod aggregate;
mod embedding;
mod functions;
mod identity;
mod planning;
mod read_policy;
mod source;
mod window;

use std::{path::PathBuf, sync::Arc};

use anyhow::{bail, Context, Result};
use controller::{
    FrontendAuth, FrontendConfig, FrontendServer, FrontendTls, QueryExtensions, SourceSnapshot,
};
use datafusion::{
    catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider},
    datasource::{
        file_format::parquet::ParquetFormat,
        listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
    },
    object_store::local::LocalFileSystem,
};
use query_runtime::{
    start_executor, start_executor_with_embeddings, start_scheduler, ExecutionExtensions,
    ExecutorProcessConfig, SchedulerConfig,
};
use source::{PartnerCodec, PartnerRows, PartnerTable};

fn fixture_parquet(path: &std::path::Path) -> Result<()> {
    use datafusion::{
        arrow::{array::Int64Array, record_batch::RecordBatch},
        parquet::arrow::ArrowWriter,
    };
    let batch = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![3, 7])) as _)])?;
    let mut writer = ArrowWriter::try_new(std::fs::File::create_new(path)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let mode = args
        .next()
        .context("Usage: demo MODE FIXTURE_DIR [VISIBLE_PRINCIPAL]")?;
    let root = PathBuf::from(args.next().context("Provide a fixture directory")?).canonicalize()?;
    if mode == "seed" {
        std::fs::create_dir(root.join("parquet"))?;
        return fixture_parquet(&root.join("parquet/ids.parquet"));
    }
    let store = root.join("parquet");
    let execution = ExecutionExtensions::new()
        .with_scalar_udf(functions::scalar())?
        .with_scalar_udf(functions::asynchronous())?
        .with_aggregate_udf(aggregate::weighted_avg())?
        .with_window_udf(window::rising_count())?
        .with_connector_codec("demo_v1", PartnerCodec)?
        .with_object_store("partner://fixture/", move || {
            Ok(Arc::new(LocalFileSystem::new_with_prefix(&store)?))
        })?;
    match mode.as_str() {
        "scheduler" => {
            start_scheduler(SchedulerConfig::default().with_port(59850), execution).await
        }
        "executor" | "executor-b" => {
            let (port, grpc_port, shuffle) = if mode == "executor" {
                (59861, 59862, "shuffle")
            } else {
                (59871, 59872, "shuffle-b")
            };
            let config = ExecutorProcessConfig {
                scheduler_host: "127.0.0.1".into(),
                scheduler_port: 59850,
                port,
                grpc_port,
                concurrent_tasks: 1,
                work_dir: Some(root.join(shuffle).to_string_lossy().into_owned()),
                ..Default::default()
            };
            if std::env::var_os("DEMO_EMBEDDINGS").is_some() {
                start_executor_with_embeddings(config, execution, embedding::runtime()?).await
            } else {
                start_executor(config, execution).await
            }
        }
        "frontend"
        | "frontend-with-optimizer"
        | "frontend-with-identity"
        | "frontend-with-read-policy" => {
            let visible = args.next().context("Provide the visible principal")?;
            let catalog_root = root.join("catalog");
            let marker = root.join("visible");
            let table = ListingTable::try_new(
                ListingTableConfig::new(ListingTableUrl::parse("partner://fixture/ids.parquet")?)
                    .with_listing_options(
                        ListingOptions::new(Arc::new(ParquetFormat::default()))
                            .with_file_extension(".parquet"),
                    )
                    .with_schema(Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                        datafusion::arrow::datatypes::Field::new(
                            "id",
                            datafusion::arrow::datatypes::DataType::Int64,
                            false,
                        ),
                    ]))),
            )?;
            let catalog = Arc::new(MemoryCatalogProvider::new());
            let schema = Arc::new(MemorySchemaProvider::new());
            schema.register_table("items".into(), Arc::new(PartnerTable(2)))?;
            schema.register_table("files".into(), Arc::new(table))?;
            catalog.register_schema("sales", schema)?;
            let catalog_factory_marker = marker.clone();
            let catalog_factory_visible = visible.clone();
            let queries = QueryExtensions::new()
                .with_execution(execution)
                .with_catalog("partner", move |caller| {
                    let visible = caller.principal() == Some(catalog_factory_visible.as_str())
                        && catalog_factory_marker.is_file();
                    let catalog = catalog.clone();
                    async move {
                        Ok(visible.then(|| {
                            SourceSnapshot::new(catalog as Arc<dyn CatalogProvider>, "fixture-v1")
                        }))
                    }
                })?
                .with_table_function("partner_rows", move |caller| {
                    let visible = caller.principal() == Some(visible.as_str()) && marker.is_file();
                    async move {
                        Ok(visible.then(|| {
                            SourceSnapshot::new(
                                Arc::new(PartnerRows)
                                    as Arc<dyn datafusion::catalog::TableFunctionImpl>,
                                "fixture-v1",
                            )
                        }))
                    }
                })?;
            let queries = if mode == "frontend-with-optimizer" {
                queries.with_read_optimizer_rule(planning::PartnerFilter)
            } else {
                queries
            };
            let queries = if std::env::var_os("DEMO_EMBEDDINGS").is_some() {
                queries.with_embedding_profile(embedding::profile())?
            } else {
                queries
            };
            let queries = if mode == "frontend-with-read-policy" {
                let reader = std::fs::read_to_string(root.join("identity-reader"))?;
                queries.with_warehouse_read_policy(read_policy::FixtureReadPolicy::new(
                    root.join("read-policy"),
                    reader.trim().parse()?,
                ))
            } else {
                queries
            };
            let mut config = FrontendConfig::new(catalog_root.to_string_lossy());
            config.flight_bind = "127.0.0.1:59860".parse()?;
            config.scheduler = "df://127.0.0.1:59850".into();
            config.control_database = Some("postgres".into());
            config.auth = FrontendAuth::Managed;
            config.namespace_authorization_preview = true;
            config.tls = Some(FrontendTls {
                cert: root.join("tls/server.crt"),
                key: root.join("tls/server.key"),
            });
            let server = if mode == "frontend-with-identity" {
                FrontendServer::start_with_identity_provider(
                    config,
                    queries,
                    identity::FixtureIdentity::load(&root)?,
                )
                .await?
            } else {
                FrontendServer::start_with_extensions(config, queries).await?
            };
            server
                .serve(async {
                    let _ = tokio::signal::ctrl_c().await;
                })
                .await
        }
        _ => bail!("Unknown demo mode"),
    }
}
