use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, RwLock},
};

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
        self.register_scoped(ctx, self.namespace_paths().await?, None)
            .await
    }

    /// Register only explicitly admitted namespace and relation paths. An
    /// omitted table cannot be resolved even inside a CTE or subquery.
    pub async fn register_scoped(
        self: &Arc<Self>,
        ctx: &SessionContext,
        paths: impl IntoIterator<Item = super::ObjectPath>,
        tables: Option<&BTreeSet<super::ObjectPath>>,
    ) -> Result<()> {
        self.register_tables(ctx, paths, tables, None).await
    }

    pub(super) async fn register_tables(
        self: &Arc<Self>,
        ctx: &SessionContext,
        paths: impl IntoIterator<Item = super::ObjectPath>,
        tables: Option<&BTreeSet<super::ObjectPath>>,
        locations: Option<Arc<BTreeMap<super::ObjectPath, String>>>,
    ) -> Result<()> {
        let mut catalogs = BTreeMap::<String, Arc<MemoryCatalogProvider>>::new();
        for path in paths {
            let names = if let Some(tables) = tables {
                tables
                    .iter()
                    .filter_map(|table| {
                        let (name, parent) = table.split_last()?;
                        (parent == path).then(|| name.clone())
                    })
                    .collect()
            } else {
                self.table_names_at(&path).await?
            };
            let (database, name) = super::planning_namespace(&path);
            let catalog = catalogs.entry(database.to_owned()).or_default();
            let schema = Arc::new(CatalogSchema {
                catalog: self.clone(),
                names,
                namespace: path,
                locations: locations.clone(),
                tables: Mutex::new(HashMap::new()),
                views: RwLock::new(BTreeMap::new()),
            });
            catalog.register_schema(&name, schema)?;
        }
        for (name, catalog) in catalogs {
            ctx.register_catalog(&name, catalog);
        }
        Ok(())
    }
}

#[derive(Debug)]
struct CatalogSchema {
    catalog: Arc<LanceCatalog>,
    namespace: super::ObjectPath,
    locations: Option<Arc<BTreeMap<super::ObjectPath, String>>>,
    names: Vec<String>,
    tables: Mutex<HashMap<String, Arc<dyn TableProvider>>>,
    views: RwLock<BTreeMap<String, Arc<dyn TableProvider>>>,
}
#[async_trait]
impl SchemaProvider for CatalogSchema {
    fn table_names(&self) -> Vec<String> {
        self.names
            .iter()
            .cloned()
            .chain(self.views.read().unwrap().keys().cloned())
            .collect()
    }
    fn table_exist(&self, name: &str) -> bool {
        self.names.iter().any(|n| n == name) || self.views.read().unwrap().contains_key(name)
    }
    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        let mut views = self.views.write().unwrap();
        if !table.is::<datafusion::datasource::ViewTable>()
            || self.names.contains(&name)
            || views.contains_key(&name)
        {
            return Err(crate::invalid(
                "Only a new view can be registered in a query catalog",
            ));
        }
        views.insert(name, table);
        Ok(None)
    }
    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if let Some(view) = self.views.read().unwrap().get(name).cloned() {
            return Ok(Some(view));
        }
        if !self.names.iter().any(|n| n == name) {
            return Ok(None);
        }
        let mut tables = self.tables.lock().await;
        if let Some(table) = tables.get(name) {
            return Ok(Some(table.clone()));
        }
        let mut path = self.namespace.clone();
        path.push(name.to_owned());
        let table = if let Some(locations) = &self.locations {
            let location = locations
                .get(&path)
                .ok_or_else(|| crate::invalid("Missing table location in scoped snapshot"))?;
            self.catalog.table_from_relative_location(location).await?
        } else {
            self.catalog.table_at(&path).await?
        };
        let table: Arc<dyn TableProvider> = Arc::new(crate::LanceProvider::table(table));
        tables.insert(name.to_owned(), table.clone());
        Ok(Some(table))
    }
}
