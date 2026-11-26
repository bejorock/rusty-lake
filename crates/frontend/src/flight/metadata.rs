//! Flight SQL catalog/metadata reads. Storage details have no standard Flight
//! SQL metadata fields, so these only expose SQL-standard catalogs, schemas,
//! tables, table types and server SQL info.
use arrow_flight::sql::{metadata::SqlInfoDataBuilder, *};
use tonic::Status;

use super::{handles::ResultPlan, status::internal, SqlService};

impl SqlService {
    pub(super) async fn catalogs(&self, query: CommandGetCatalogs) -> Result<ResultPlan, Status> {
        let _catalog = self.namespace_gate.read().await;
        let mut builder = query.into_builder();
        let paths = self.app.catalog.namespace_paths().await.map_err(internal)?;
        for catalog in paths
            .iter()
            .map(|path| lance::sql_namespace(path).0)
            .collect::<std::collections::BTreeSet<_>>()
        {
            builder.append(catalog);
        }
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }

    pub(super) async fn schemas(&self, query: CommandGetDbSchemas) -> Result<ResultPlan, Status> {
        let _catalog = self.namespace_gate.read().await;
        let mut builder = query.into_builder();
        for path in self.app.catalog.namespace_paths().await.map_err(internal)? {
            let (catalog, schema) = lance::sql_namespace(&path);
            builder.append(catalog, schema);
        }
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }

    pub(super) async fn tables(&self, query: CommandGetTables) -> Result<ResultPlan, Status> {
        use datafusion::logical_expr::TableType;
        let _catalog = self.namespace_gate.read().await;
        let ctx = crate::catalog::views::metadata_context(&self.app.catalog)
            .await
            .map_err(internal)?;
        let mut builder = query.into_builder();
        for database in ctx.catalog_names() {
            let catalog = ctx
                .catalog(&database)
                .ok_or_else(|| Status::internal("Missing SQL catalog"))?;
            for schema in catalog.schema_names() {
                let display_schema = lance::display_schema(&schema);
                let provider = catalog
                    .schema(&schema)
                    .ok_or_else(|| Status::internal("Missing SQL schema"))?;
                for name in provider.table_names() {
                    let table =
                        provider
                            .table(&name)
                            .await
                            .map_err(internal)?
                            .ok_or_else(|| {
                                Status::internal("Relation changed during metadata discovery")
                            })?;
                    let kind = if table.table_type() == TableType::View {
                        "VIEW"
                    } else {
                        "TABLE"
                    };
                    builder
                        .append(&database, &display_schema, name, kind, &table.schema())
                        .map_err(internal)?;
                }
            }
        }
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }

    pub(super) async fn table_types(
        &self,
        query: CommandGetTableTypes,
    ) -> Result<ResultPlan, Status> {
        let mut builder = query.into_builder();
        builder.append("TABLE");
        builder.append("VIEW");
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }

    pub(super) async fn sql_info(&self, query: CommandGetSqlInfo) -> Result<ResultPlan, Status> {
        let mut builder = SqlInfoDataBuilder::new();
        builder.append(SqlInfo::FlightSqlServerName, "erica-lake");
        builder.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
        builder.append(SqlInfo::FlightSqlServerArrowVersion, "1.3");
        builder.append(SqlInfo::FlightSqlServerReadOnly, false);
        builder.append(SqlInfo::FlightSqlServerBulkIngestion, true);
        builder.append(SqlInfo::FlightSqlServerIngestTransactionsSupported, false);
        builder.append(SqlInfo::SqlDdlTable, true);
        builder.append(SqlInfo::SqlDdlSchema, true);
        builder.append(SqlInfo::SqlDdlCatalog, true);
        builder.append(SqlInfo::FlightSqlServerSql, true);
        builder.append(SqlInfo::FlightSqlServerSubstrait, false);
        builder.append(SqlInfo::FlightSqlServerTransaction, 0i32);
        let data = builder.build().map_err(internal)?;
        Ok(ResultPlan::Metadata(
            query.into_builder(&data).build().map_err(internal)?,
        ))
    }
}
