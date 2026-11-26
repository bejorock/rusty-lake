use crate::{external, invalid, LanceTable, WriteOptions};
use datafusion::{
    arrow::{ipc::reader::StreamReader, record_batch::RecordBatchReader},
    common::Result,
};
use lance_namespace::models::{DescribeTableRequest, DropTableRequest, ListTablesRequest};
use lance_sdk::dataset::Dataset;

use super::{validate_name, validate_schema, LanceCatalog};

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
        let location = response
            .location
            .ok_or_else(|| invalid("Catalog table has no storage location"))?;
        LanceTable::open(&location, None).await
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
        self.drop_table_in(super::DEFAULT_SCHEMA, name).await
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
}
