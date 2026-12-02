use crate::{external, invalid, LanceTable, WriteOptions};
use datafusion::{
    arrow::{ipc::reader::StreamReader, record_batch::RecordBatchReader},
    common::Result,
};
use lance_namespace::models::{DescribeTableRequest, DropTableRequest, ListTablesRequest};
use lance_sdk::dataset::{builder::DatasetBuilder, Dataset};

use super::{options, validate_name, validate_schema, LanceCatalog};

impl LanceCatalog {
    pub async fn table_names_in(&self, schema: &str) -> Result<Vec<String>> {
        self.table_names_at(&[self.database.clone(), schema.to_owned()])
            .await
    }
    pub async fn table_names_at(&self, path: &[String]) -> Result<Vec<String>> {
        let mut names = Vec::new();
        let mut token = None;
        loop {
            let mut request = ListTablesRequest::new();
            request.id = Some(path.to_vec());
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
        self.table_names_in(super::DEFAULT_SCHEMA).await
    }
    pub async fn table_in(&self, schema: &str, name: &str) -> Result<LanceTable> {
        self.table_at(&[self.database.clone(), schema.to_owned(), name.to_owned()])
            .await
    }
    pub async fn table_at(&self, path: &[String]) -> Result<LanceTable> {
        let location = self.table_location(path).await?;
        match &self.storage {
            Some(storage) => self.open_scoped_table(&location, storage).await,
            None => LanceTable::open(&location, None).await,
        }
    }

    pub(super) async fn table_from_relative_location(&self, relative: &str) -> Result<LanceTable> {
        let storage = self
            .storage
            .as_ref()
            .ok_or_else(|| invalid("Expected scoped catalog"))?;
        let location = self.resolve_relative_location(relative)?;
        self.open_scoped_table(&location, storage).await
    }

    pub(super) fn resolve_relative_location(&self, relative: &str) -> Result<String> {
        let path = object_store::path::Path::parse(relative).map_err(external)?;
        if relative.is_empty() || path.as_ref() != relative || relative.contains(['%', '\\', ':']) {
            return Err(invalid("Invalid relative location in scoped catalog"));
        }
        Ok(format!(
            "{}/{}",
            self.root().trim_end_matches('/'),
            relative
        ))
    }

    async fn open_scoped_table(
        &self,
        location: &str,
        storage: &options::ScopedStorage,
    ) -> Result<LanceTable> {
        let dataset = self.load_scoped_dataset(location, storage).await?;
        LanceTable::from_open_dataset(&dataset)?.with_scan_storage_scope(&storage.scope)
    }

    pub(super) async fn load_scoped_dataset(
        &self,
        location: &str,
        storage: &options::ScopedStorage,
    ) -> Result<Dataset> {
        options::ScopedStorage::check_location(self.root(), location).await?;
        let dataset = DatasetBuilder::from_uri(location)
            .with_storage_options(storage.options())
            .load()
            .await
            .map_err(external)?;
        if !dataset.manifest().base_paths.is_empty() {
            return Err(invalid(
                "Scoped catalog tables do not support external base paths",
            ));
        }
        Ok(dataset)
    }

    async fn table_location(&self, path: &[String]) -> Result<String> {
        super::validate_path(path)?;
        let mut request = DescribeTableRequest::new();
        request.id = Some(path.to_vec());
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
        response
            .location
            .ok_or_else(|| invalid("Catalog table has no storage location"))
    }
    pub async fn table(&self, name: &str) -> Result<LanceTable> {
        self.table_in(super::DEFAULT_SCHEMA, name).await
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
        self.create_in(super::DEFAULT_SCHEMA, name, reader, options)
            .await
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
        let params = match &self.storage {
            Some(storage) => options.params_with_storage(storage.options())?,
            None => options.params()?,
        };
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
        self.drop_table_in(super::DEFAULT_SCHEMA, name).await
    }
    pub async fn drop_table_in(&self, schema: &str, name: &str) -> Result<()> {
        validate_schema(schema)?;
        validate_name(name)?;
        let path = vec![self.database.clone(), schema.to_owned(), name.to_owned()];
        if self.storage.is_some() {
            let location = self.table_location(&path).await?;
            options::ScopedStorage::check_location(self.root(), &location).await?;
        }
        let mut request = DropTableRequest::new();
        request.id = Some(path);
        self.namespace.drop_table(request).await.map_err(external)?;
        Ok(())
    }
}
