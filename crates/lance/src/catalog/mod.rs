mod change;
mod options;
mod registration;
mod tables;
mod views;
pub(crate) mod write;

pub use views::{view_definitions, ViewDefinition, ViewPath};

use std::sync::Arc;

use crate::{external, invalid, storage_options, validate_uri};
use datafusion::common::Result;
use lance_namespace::{
    models::{CreateNamespaceRequest, DropNamespaceRequest, ListNamespacesRequest},
    LanceNamespace,
};
use lance_namespace_impls::ConnectBuilder;

pub const DATABASE: &str = "erica";
pub const DEFAULT_SCHEMA: &str = "public";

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
pub use options::WriteOptions;
