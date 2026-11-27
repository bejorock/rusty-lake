mod change;
mod options;
mod ownership;
mod path;
pub use ownership::{
    catalog_ownership, namespace_ownership, CatalogOwnership, NamespaceIdentity, NamespaceOwner,
    RelationKind,
};
pub use path::*;
mod registration;
mod tables;
mod views;
pub(crate) mod write;

pub use views::{view_definitions, ViewDefinition, ViewPath};

use std::sync::Arc;

use crate::{external, invalid, storage_options, validate_uri};
use datafusion::common::Result;
use lance_namespace::{
    models::{CreateNamespaceRequest, ListNamespacesRequest},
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
        let mut builder = ConnectBuilder::new("dir")
            .property("root", root)
            .property("dir_listing_enabled", "false");
        for (key, value) in storage_options() {
            builder = builder.property(format!("storage.{key}"), value);
        }
        let catalog = Self {
            namespace: builder.connect().await.map_err(external)?,
            database: DATABASE.to_owned(),
            root: root.to_owned(),
        };
        // The pinned Directory Catalog initializes its empty V2 manifest on
        // the write path. It then reports that the implicit root already
        // exists; this creates no namespace row or user object.
        catalog.create_namespace(vec![], true).await?;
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
    pub async fn schema_names(&self) -> Result<Vec<String>> {
        self.list_namespaces(vec![self.database.clone()]).await
    }
    pub async fn namespace_paths(&self) -> Result<Vec<ObjectPath>> {
        let mut paths = vec![vec![]];
        let mut i = 0;
        while i < paths.len() {
            let parent = paths[i].clone();
            i += 1;
            for name in self.list_namespaces(parent.clone()).await? {
                let mut path = parent.clone();
                path.push(name);
                if path::validate_namespace_path(&path).is_ok() {
                    paths.push(path);
                }
            }
        }
        Ok(paths)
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
    if [
        "system",
        "information_schema",
        ROOT_CATALOG,
        ROOT_SCHEMA,
        "__manifest",
    ]
    .iter()
    .any(|reserved| name.eq_ignore_ascii_case(reserved))
        || name.to_ascii_lowercase().starts_with(path::ENCODED_SCHEMA)
    {
        return Err(invalid("Reserved SQL schema name"));
    }
    Ok(())
}
pub use options::WriteOptions;
