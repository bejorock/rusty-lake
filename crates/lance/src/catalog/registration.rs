use std::{collections::HashMap, sync::Arc};

use async_trait::async_trait;
use datafusion::{
    catalog::{CatalogProvider, MemoryCatalogProvider, SchemaProvider, TableProvider},
    common::Result,
    prelude::SessionContext,
};
use tokio::sync::Mutex;

use super::LanceCatalog;

impl LanceCatalog {
    /// Fresh per-query view; providers are cached within each schema for pinning.
    pub async fn register(self: &Arc<Self>, ctx: &SessionContext) -> Result<()> {
        for database in self.database_names().await? {
            self.for_database(&database)
                .await?
                .register_database(ctx)
                .await?;
        }
        Ok(())
    }
    async fn register_database(self: &Arc<Self>, ctx: &SessionContext) -> Result<()> {
        let catalog = Arc::new(MemoryCatalogProvider::new());
        for name in self.schema_names().await? {
            let schema = Arc::new(CatalogSchema {
                catalog: self.clone(),
                namespace: name.clone(),
                names: self.table_names_in(&name).await?,
                tables: Mutex::new(HashMap::new()),
            });
            catalog.register_schema(&name, schema)?;
        }
        ctx.register_catalog(&self.database, catalog);
        Ok(())
    }
}

#[derive(Debug)]
struct CatalogSchema {
    catalog: Arc<LanceCatalog>,
    namespace: String,
    names: Vec<String>,
    tables: Mutex<HashMap<String, Arc<dyn TableProvider>>>,
}
#[async_trait]
impl SchemaProvider for CatalogSchema {
    fn table_names(&self) -> Vec<String> {
        self.names.clone()
    }
    fn table_exist(&self, name: &str) -> bool {
        self.names.iter().any(|n| n == name)
    }
    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if !self.table_exist(name) {
            return Ok(None);
        }
        let mut tables = self.tables.lock().await;
        if let Some(table) = tables.get(name) {
            return Ok(Some(table.clone()));
        }
        let table: Arc<dyn TableProvider> = Arc::new(crate::LanceProvider::table(
            self.catalog.table_in(&self.namespace, name).await?,
        ));
        tables.insert(name.to_owned(), table.clone());
        Ok(Some(table))
    }
}
