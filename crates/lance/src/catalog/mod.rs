mod change;
pub(crate) mod options;
mod ownership;
mod path;
pub use ownership::{
    catalog_ownership, namespace_ownership, CatalogOwnership, NamespaceIdentity, NamespaceOwner,
    OwnedObjectKind, RelationKind,
};
pub use path::*;
mod registration;
mod scoped_snapshot;
pub use scoped_snapshot::ScopedCatalogSnapshot;
mod tables;
mod views;
pub(crate) mod write;

pub use views::{view_definitions, ViewDefinition, ViewPath};

use std::{collections::HashMap, fmt, sync::Arc};

use crate::{external, invalid, storage_options, validate_uri, ScopedObjectStore};
use datafusion::common::Result;
use lance_namespace::{
    models::{CreateNamespaceRequest, ListNamespacesRequest},
    LanceNamespace,
};
use lance_namespace_impls::{dir::DirectoryNamespaceBuilder, ConnectBuilder};

#[cfg(test)]
mod credential_refresh_tests;
#[cfg(test)]
mod explicit_store_tests;
#[cfg(test)]
mod scoped_owner_tests;

pub const DATABASE: &str = "erica";
pub const DEFAULT_SCHEMA: &str = "public";

/// SQL schemas map to real Lance child namespaces, never inferred prefixes.
pub struct LanceCatalog {
    namespace: Arc<dyn LanceNamespace>,
    database: String,
    root: String,
    storage: Option<Arc<options::ScopedStorage>>,
    // Source for future scoped snapshots only. Existing queries keep their pinned connection.
    snapshot_source: std::sync::RwLock<Option<Arc<Self>>>,
}

impl fmt::Debug for LanceCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceCatalog")
            .field("database", &self.database)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl LanceCatalog {
    pub async fn open(root: &str) -> Result<Self> {
        Self::open_catalog(root, None).await
    }

    /// Open one catalog with explicit storage settings and attach the scope to
    /// its tables. For S3, supply `aws_region`, `aws_endpoint_url_s3`,
    /// `aws_access_key_id`, and `aws_secret_access_key` (optionally
    /// `aws_session_token`). Local catalogs take no options. The scope is a
    /// non-secret lookup key supported by the execution storage resolver.
    /// This does not configure root-based publication or maintenance APIs, or
    /// route frontend sessions. Do not use those stock APIs for scoped catalogs.
    pub async fn open_scoped(
        root: &str,
        scope: &str,
        storage_options: HashMap<String, String>,
    ) -> Result<Self> {
        validate_uri(root)?;
        let storage = options::ScopedStorage::new(root, scope, storage_options)?;
        Self::open_catalog(root, Some(Arc::new(storage))).await
    }

    /// Connect to and read an existing scoped catalog without calling any initializing catalog
    /// operation. A missing or unreadable manifest is an error, never an instruction to create it.
    pub async fn open_existing_scoped(
        root: &str,
        scope: &str,
        storage_options: HashMap<String, String>,
    ) -> Result<(Arc<Self>, ScopedCatalogSnapshot)> {
        validate_uri(root)?;
        let storage = options::ScopedStorage::new(root, scope, storage_options)?;
        Self::open_existing(root, storage).await
    }

    /// Initialize a scoped catalog using only the supplied object store.
    pub async fn open_scoped_with_store(
        root: &str,
        scope: &str,
        store: ScopedObjectStore,
    ) -> Result<Self> {
        let storage = options::ScopedStorage::with_store(root, scope, store)?;
        Self::open_catalog(root, Some(Arc::new(storage))).await
    }

    /// Read a scoped catalog through the supplied store without initializing it.
    pub async fn open_existing_scoped_with_store(
        root: &str,
        scope: &str,
        store: ScopedObjectStore,
    ) -> Result<(Arc<Self>, ScopedCatalogSnapshot)> {
        let storage = options::ScopedStorage::with_store(root, scope, store)?;
        Self::open_existing(root, storage).await
    }

    async fn open_existing(
        root: &str,
        storage: options::ScopedStorage,
    ) -> Result<(Arc<Self>, ScopedCatalogSnapshot)> {
        let catalog = Arc::new(Self::connect_catalog(root, Some(Arc::new(storage))).await?);
        let snapshot = catalog.scoped_snapshot().await?;
        Ok((catalog, snapshot))
    }

    async fn open_catalog(
        root: &str,
        storage: Option<Arc<options::ScopedStorage>>,
    ) -> Result<Self> {
        let catalog = Self::connect_catalog(root, storage).await?;
        // The directory catalog initializes its empty V2 manifest on this write path.
        catalog.create_namespace(vec![], true).await?;
        Ok(catalog)
    }

    async fn connect_catalog(
        root: &str,
        storage: Option<Arc<options::ScopedStorage>>,
    ) -> Result<Self> {
        let session = storage.as_deref().and_then(options::ScopedStorage::session);
        let namespace: Arc<dyn LanceNamespace> = if let Some(session) = session {
            Arc::new(
                DirectoryNamespaceBuilder::new(root)
                    .dir_listing_enabled(false)
                    .session(session)
                    .build()
                    .await
                    .map_err(external)?,
            )
        } else {
            validate_uri(root)?;
            let mut builder = ConnectBuilder::new("dir")
                .property("root", root)
                .property("dir_listing_enabled", "false");
            let options = storage
                .as_ref()
                .map_or_else(storage_options, |scoped| scoped.options());
            for (key, value) in options {
                builder = builder.property(format!("storage.{key}"), value);
            }
            builder.connect().await.map_err(external)?
        };
        let catalog = Self {
            namespace,
            database: DATABASE.to_owned(),
            root: root.to_owned(),
            storage,
            snapshot_source: Default::default(),
        };
        Ok(catalog)
    }
    pub fn root(&self) -> &str {
        &self.root
    }
    /// Whether this catalog was opened with an explicit execution storage scope.
    pub fn has_explicit_storage_scope(&self) -> bool {
        self.storage.is_some()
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
        Ok(Arc::new(self.database_handle(database)))
    }
    pub async fn create_database(&self, database: &str, if_not_exists: bool) -> Result<()> {
        validate_schema(database)?;
        self.create_namespace(vec![database.to_owned()], if_not_exists)
            .await?;
        self.database_handle(database)
            .create_schema(DEFAULT_SCHEMA, true)
            .await
    }
    fn database_handle(&self, database: &str) -> Self {
        Self {
            namespace: self.namespace.clone(),
            database: database.to_owned(),
            root: self.root.clone(),
            storage: self.storage.clone(),
            snapshot_source: Default::default(),
        }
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
