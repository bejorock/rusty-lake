//! Flight SQL catalog/metadata reads. Storage details have no standard Flight
//! SQL metadata fields, so these only expose SQL-standard catalogs, schemas,
//! tables, table types and server SQL info.
use arrow_flight::sql::{metadata::SqlInfoDataBuilder, *};
use tonic::Status;

use super::{handles::ResultPlan, status::internal, SqlService};

impl SqlService {
    pub(super) async fn catalogs(&self, query: CommandGetCatalogs) -> Result<ResultPlan, Status> {
        let mut builder = query.into_builder();
        for database in self.app.catalog.database_names().await.map_err(internal)? {
            builder.append(database);
        }
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }

    pub(super) async fn schemas(&self, query: CommandGetDbSchemas) -> Result<ResultPlan, Status> {
        let mut builder = query.into_builder();
        for database in self.app.catalog.database_names().await.map_err(internal)? {
            let scoped = self
                .app
                .catalog
                .for_database(&database)
                .await
                .map_err(internal)?;
            for schema in scoped.schema_names().await.map_err(internal)? {
                builder.append(&database, schema);
            }
        }
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }

    pub(super) async fn tables(&self, query: CommandGetTables) -> Result<ResultPlan, Status> {
        use datafusion::catalog::TableProvider;
        let mut builder = query.into_builder();
        for database in self.app.catalog.database_names().await.map_err(internal)? {
            let scoped = self
                .app
                .catalog
                .for_database(&database)
                .await
                .map_err(internal)?;
            for schema in scoped.schema_names().await.map_err(internal)? {
                for name in scoped.table_names_in(&schema).await.map_err(internal)? {
                    let table = scoped.table_in(&schema, &name).await.map_err(internal)?;
                    builder
                        .append(&database, &schema, name, "TABLE", &table.schema())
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
