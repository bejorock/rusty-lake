use std::{collections::HashMap, sync::Arc};

use crate::{external, invalid, storage_options, validate_uri, LanceTable};
use async_trait::async_trait;
use datafusion::arrow::{ipc::reader::StreamReader, record_batch::RecordBatchReader};
use datafusion::{
    catalog::{MemoryCatalogProvider, SchemaProvider, TableProvider},
    common::Result,
    prelude::SessionContext,
};
use lance_namespace::{
    models::{
        CreateNamespaceRequest, DescribeTableRequest, DropNamespaceRequest, DropTableRequest,
        ListNamespacesRequest, ListTablesRequest,
    },
    LanceNamespace,
};
use lance_namespace_impls::ConnectBuilder;
use lance_sdk::{
    dataset::{Dataset, WriteParams},
    io::{ObjectStoreParams, StorageOptionsAccessor},
};
use tokio::sync::Mutex;

pub const DATABASE: &str = "erica";
pub const DEFAULT_SCHEMA: &str = "public";

/// Writer limits are independent of query execution partition counts.
#[derive(Clone, Copy, Debug, Default, serde::Deserialize)]
pub struct WriteOptions {
    pub max_rows_per_file: Option<usize>,
    pub max_bytes_per_file: Option<usize>,
}
impl WriteOptions {
    pub(crate) fn params(self) -> Result<WriteParams> {
        let mut params = WriteParams::default();
        if let Some(rows) = self.max_rows_per_file {
            if rows == 0 {
                return Err(invalid("max_rows_per_file must be positive"));
            }
            params.max_rows_per_file = rows;
            params.max_rows_per_group = params.max_rows_per_group.min(rows);
        }
        if let Some(bytes) = self.max_bytes_per_file {
            if bytes == 0 {
                return Err(invalid("max_bytes_per_file must be positive"));
            }
            params.max_bytes_per_file = bytes;
        }
        params.store_params = Some(ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                storage_options(),
            ))),
            ..Default::default()
        });
        Ok(params)
    }
}

/// SQL schemas map to real Lance child namespaces, never inferred prefixes.
#[derive(Debug)]
pub struct LanceCatalog {
    namespace: Arc<dyn LanceNamespace>,
    database: String,
    root: String,
}
impl LanceCatalog {
    pub async fn open(root: &str) -> Result<Self> {
        validate_uri(root)?;
        let mut builder = ConnectBuilder::new("dir").property("root", root);
        for (key, value) in storage_options() {
            builder = builder.property(format!("storage.{key}"), value);
        }
        let catalog = Self {
            namespace: builder.connect().await.map_err(external)?,
            database: DATABASE.to_owned(),
            root: root.to_owned(),
        };
        // ExistOk is idempotent and never overwrites an existing namespace.
        catalog.create_database(DATABASE, true).await?;
        Ok(catalog)
    }
    pub fn root(&self) -> &str {
        &self.root
    }
    pub fn database(&self) -> &str {
        &self.database
    }
    pub async fn database_names(&self) -> Result<Vec<String>> {
        self.list_namespaces(vec![]).await
    }
    pub async fn for_database(&self, database: &str) -> Result<Arc<Self>> {
        validate_schema(database)?;
        if !self
            .database_names()
            .await?
            .iter()
            .any(|name| name == database)
        {
            return Err(invalid(
                "Database does not exist; use CREATE DATABASE first",
            ));
        }
        Ok(Arc::new(Self {
            namespace: self.namespace.clone(),
            database: database.to_owned(),
            root: self.root.clone(),
        }))
    }
    pub async fn create_database(&self, database: &str, if_not_exists: bool) -> Result<()> {
        validate_schema(database)?;
        self.create_namespace(vec![database.to_owned()], if_not_exists)
            .await?;
        let scoped = Self {
            namespace: self.namespace.clone(),
            database: database.to_owned(),
            root: self.root.clone(),
        };
        scoped.create_schema(DEFAULT_SCHEMA, true).await
    }
    pub async fn drop_database(&self, database: &str, if_exists: bool) -> Result<()> {
        validate_schema(database)?;
        if database == DATABASE {
            return Err(invalid("The default erica database cannot be dropped"));
        }
        if !self
            .database_names()
            .await?
            .iter()
            .any(|name| name == database)
        {
            return if if_exists {
                Ok(())
            } else {
                Err(invalid("Database does not exist"))
            };
        }
        let scoped = self.for_database(database).await?;
        let schemas = scoped.schema_names().await?;
        if schemas.iter().any(|s| s != DEFAULT_SCHEMA) || !scoped.table_names().await?.is_empty() {
            return Err(invalid(
                "Database is not empty; drop its tables and user schemas first",
            ));
        }
        if schemas.iter().any(|s| s == DEFAULT_SCHEMA) {
            self.drop_namespace(vec![database.to_owned(), DEFAULT_SCHEMA.to_owned()], false)
                .await?;
        }
        self.drop_namespace(vec![database.to_owned()], false).await
    }
    pub async fn schema_names(&self) -> Result<Vec<String>> {
        self.list_namespaces(vec![self.database.clone()]).await
    }
    async fn list_namespaces(&self, parent: Vec<String>) -> Result<Vec<String>> {
        let mut names = Vec::new();
        let mut token = None;
        loop {
            let mut request = ListNamespacesRequest::new();
            request.id = Some(parent.clone());
            request.page_token = token;
            let response = self
                .namespace
                .list_namespaces(request)
                .await
                .map_err(external)?;
            names.extend(response.namespaces);
            token = response.page_token.filter(|t| !t.is_empty());
            if token.is_none() {
                break;
            }
        }
        names.sort();
        names.dedup();
        Ok(names)
    }
    pub async fn create_schema(&self, schema: &str, if_not_exists: bool) -> Result<()> {
        validate_schema(schema)?;
        if !self.database_names().await?.contains(&self.database) {
            return Err(invalid("Database does not exist"));
        }
        self.create_namespace(
            vec![self.database.clone(), schema.to_owned()],
            if_not_exists,
        )
        .await
    }
    async fn create_namespace(&self, id: Vec<String>, if_not_exists: bool) -> Result<()> {
        let mut request = CreateNamespaceRequest::new();
        request.id = Some(id);
        request.mode = Some(if if_not_exists { "ExistOk" } else { "Create" }.into());
        match self.namespace.create_namespace(request).await {
            Ok(_) => Ok(()),
            // The pinned SDK ignores ExistOk. Handle only the typed duplicate
            // error, including a concurrent initializer, never storage errors.
            Err(lance_namespace::Error::Namespace { source, .. })
                if if_not_exists
                    && matches!(
                        source.downcast_ref::<lance_namespace::NamespaceError>(),
                        Some(lance_namespace::NamespaceError::NamespaceAlreadyExists { .. })
                    ) =>
            {
                Ok(())
            }
            Err(error) => Err(external(error)),
        }
    }
    pub async fn drop_schema(&self, schema: &str, if_exists: bool) -> Result<()> {
        validate_schema(schema)?;
        if schema == DEFAULT_SCHEMA {
            return Err(invalid("The default public schema cannot be dropped"));
        }
        self.drop_namespace(vec![self.database.clone(), schema.to_owned()], if_exists)
            .await
    }
    async fn drop_namespace(&self, id: Vec<String>, if_exists: bool) -> Result<()> {
        let mut request = DropNamespaceRequest::new();
        request.id = Some(id);
        request.mode = Some(if if_exists { "Skip" } else { "Fail" }.into());
        request.behavior = Some("Restrict".into());
        match self.namespace.drop_namespace(request).await {
            Ok(_) => Ok(()),
            Err(lance_namespace::Error::Namespace { source, .. })
                if if_exists
                    && matches!(
                        source.downcast_ref::<lance_namespace::NamespaceError>(),
                        Some(lance_namespace::NamespaceError::NamespaceNotFound { .. })
                    ) =>
            {
                Ok(())
            }
            Err(error) => Err(external(error)),
        }
    }
    pub async fn table_names_in(&self, schema: &str) -> Result<Vec<String>> {
        validate_schema(schema)?;
        let mut names = Vec::new();
        let mut token = None;
        loop {
            let mut request = ListTablesRequest::new();
            request.id = Some(vec![self.database.clone(), schema.to_owned()]);
            request.page_token = token;
            request.include_declared = Some(false);
            let response = self
                .namespace
                .list_tables(request)
                .await
                .map_err(external)?;
            names.extend(response.tables);
            token = response.page_token.filter(|t| !t.is_empty());
            if token.is_none() {
                break;
            }
        }
        names.sort();
        names.dedup();
        Ok(names)
    }
    pub async fn table_names(&self) -> Result<Vec<String>> {
        self.table_names_in(DEFAULT_SCHEMA).await
    }
    pub async fn table_in(&self, schema: &str, name: &str) -> Result<LanceTable> {
        validate_schema(schema)?;
        validate_name(name)?;
        let mut request = DescribeTableRequest::new();
        request.id = Some(vec![
            self.database.clone(),
            schema.to_owned(),
            name.to_owned(),
        ]);
        request.vend_credentials = Some(false);
        let response = self
            .namespace
            .describe_table(request)
            .await
            .map_err(external)?;
        if response.managed_versioning == Some(true) {
            return Err(invalid(
                "Externally managed table versions are not supported by this scan codec",
            ));
        }
        let location = response
            .location
            .ok_or_else(|| invalid("Catalog table has no storage location"))?;
        LanceTable::open(&location, None).await
    }
    pub async fn table(&self, name: &str) -> Result<LanceTable> {
        self.table_in(DEFAULT_SCHEMA, name).await
    }
    pub async fn create_table(&self, name: &str, ipc: Vec<u8>) -> Result<()> {
        let reader = StreamReader::try_new(std::io::Cursor::new(ipc), None).map_err(external)?;
        self.create_from_reader(name, reader, WriteOptions::default())
            .await
    }
    pub async fn create_from_reader(
        &self,
        name: &str,
        reader: impl RecordBatchReader + Send + 'static,
        options: WriteOptions,
    ) -> Result<()> {
        self.create_in(DEFAULT_SCHEMA, name, reader, options).await
    }
    pub async fn create_in(
        &self,
        schema: &str,
        name: &str,
        reader: impl RecordBatchReader + Send + 'static,
        options: WriteOptions,
    ) -> Result<()> {
        validate_schema(schema)?;
        validate_name(name)?;
        let params = options.params()?;
        if !self.schema_names().await?.iter().any(|name| name == schema) {
            return Err(invalid(
                "SQL schema does not exist; use CREATE SCHEMA first",
            ));
        }
        Dataset::write_into_namespace(
            reader,
            self.namespace.clone(),
            vec![self.database.clone(), schema.to_owned(), name.to_owned()],
            Some(params),
        )
        .await
        .map_err(external)?;
        Ok(())
    }
    pub async fn drop_table(&self, name: &str) -> Result<()> {
        self.drop_table_in(DEFAULT_SCHEMA, name).await
    }
    pub async fn drop_table_in(&self, schema: &str, name: &str) -> Result<()> {
        validate_schema(schema)?;
        validate_name(name)?;
        let mut request = DropTableRequest::new();
        request.id = Some(vec![
            self.database.clone(),
            schema.to_owned(),
            name.to_owned(),
        ]);
        self.namespace.drop_table(request).await.map_err(external)?;
        Ok(())
    }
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
        use datafusion::catalog::CatalogProvider;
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
pub fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(invalid(
            "Names must contain only letters, digits, and underscores",
        ));
    }
    Ok(())
}
pub fn validate_schema(name: &str) -> Result<()> {
    validate_name(name)?;
    if name.eq_ignore_ascii_case("system") || name.eq_ignore_ascii_case("information_schema") {
        return Err(invalid("Reserved SQL schema name"));
    }
    Ok(())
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
        let table: Arc<dyn TableProvider> =
            Arc::new(self.catalog.table_in(&self.namespace, name).await?);
        tables.insert(name.to_owned(), table.clone());
        Ok(Some(table))
    }
}
