use std::{collections::HashMap, fmt, sync::Arc};

use datafusion::common::Result;
use lance_sdk::dataset::builder::DatasetBuilder;
use object_store::aws::AwsCredentialProvider;

mod explicit;
pub(crate) use explicit::cloud_path;
pub use explicit::ScopedObjectStore;

pub(crate) fn cloud_uri(uri: &str) -> bool {
    uri.starts_with("s3://") || uri.starts_with("gs://")
}

/// Worker-local configuration for an authorized dataset read or mutation. This
/// value is never serialized or formatted as part of a query plan.
pub enum ScanStorage {
    Local,
    /// Storage with an explicit client and private session, never loaded from the environment.
    Explicit(ScopedObjectStore),
    S3 {
        /// Object-store options such as endpoint and region. Use a credential
        /// provider, not storage options, for access keys and tokens.
        options: HashMap<String, String>,
        credentials: AwsCredentialProvider,
    },
}

/// Authorize a dataset URI for a storage scope and resolve its configuration.
/// Return `None` when the scope or URI is unauthorized or cannot be resolved.
/// There is no environment fallback on denial.
///
/// The scope is a non-secret lookup key, not proof of identity. A trusted host
/// must assign it before submitting work and keep Ballista RPC private.
#[async_trait::async_trait]
pub trait ScanStorageResolver: Send + Sync + 'static {
    async fn resolve(&self, scope: &str, dataset_uri: &str) -> Option<ScanStorage>;

    /// Authorize exactly this table maintenance operation, independently of reads,
    /// other maintenance kinds and data writes. Older implementations deny all.
    async fn resolve_table_maintenance(
        &self,
        _scope: &str,
        _dataset_uri: &str,
        _kind: crate::MaintenanceKind,
    ) -> Option<ScanStorage> {
        None
    }

    /// Authorize an append independently of reads. Resolvers that only grant
    /// scans deny all appends by default.
    async fn resolve_append(&self, _scope: &str, _dataset_uri: &str) -> Option<ScanStorage> {
        None
    }

    /// Authorize a filtered delete independently of reads and appends.
    async fn resolve_delete(&self, _scope: &str, _dataset_uri: &str) -> Option<ScanStorage> {
        None
    }

    /// Authorize creation of an inverted index independently of other operations.
    async fn resolve_fts_index_create(
        &self,
        _scope: &str,
        _dataset_uri: &str,
    ) -> Option<ScanStorage> {
        None
    }

    /// Authorize optimization of an existing inverted index independently of creation.
    async fn resolve_fts_index_optimize(
        &self,
        _scope: &str,
        _dataset_uri: &str,
    ) -> Option<ScanStorage> {
        None
    }

    /// Authorize removing one inverted index independently of other operations.
    async fn resolve_fts_index_drop(
        &self,
        _scope: &str,
        _dataset_uri: &str,
    ) -> Option<ScanStorage> {
        None
    }
}

pub(crate) fn validate_scan_scope(scope: &str) -> Result<()> {
    if !scope.is_empty()
        && scope.len() <= 128
        && scope
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        Ok(())
    } else {
        Err(crate::invalid("Invalid Lance scan storage scope"))
    }
}

#[derive(Clone)]
pub(crate) struct ScanStorageHook(pub Arc<dyn ScanStorageResolver>);

impl fmt::Debug for ScanStorageHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ScanStorageHook(..)")
    }
}

impl ScanStorageHook {
    pub async fn configure(
        &self,
        builder: DatasetBuilder,
        scope: &str,
        uri: &str,
    ) -> Result<DatasetBuilder> {
        self.0
            .resolve(scope, uri)
            .await
            .and_then(|storage| storage.configure(builder, uri))
            .ok_or_else(|| crate::invalid("Lance scan storage denied"))
    }

    pub(crate) async fn resolve_append(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve_append(scope, uri).await
    }

    pub(crate) async fn resolve_delete(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.0.resolve_delete(scope, uri).await
    }

    pub(crate) async fn resolve_fts_index_create(
        &self,
        scope: &str,
        uri: &str,
    ) -> Option<ScanStorage> {
        self.0.resolve_fts_index_create(scope, uri).await
    }

    pub(crate) async fn resolve_fts_index_optimize(
        &self,
        scope: &str,
        uri: &str,
    ) -> Option<ScanStorage> {
        self.0.resolve_fts_index_optimize(scope, uri).await
    }

    pub(crate) async fn resolve_fts_index_drop(
        &self,
        scope: &str,
        uri: &str,
    ) -> Option<ScanStorage> {
        self.0.resolve_fts_index_drop(scope, uri).await
    }
}

impl ScanStorage {
    pub(crate) fn configure(&self, builder: DatasetBuilder, uri: &str) -> Option<DatasetBuilder> {
        match self {
            Self::Local if !cloud_uri(uri) && crate::validate_uri(uri).is_ok() => Some(builder),
            Self::Explicit(store) if store.permits(uri) && uri != store.root() => {
                Some(builder.with_session(store.session()))
            }
            Self::S3 {
                options,
                credentials,
            } if uri.starts_with("s3://") => Some(
                builder
                    .with_storage_options(options.clone())
                    .with_aws_credentials_provider(credentials.clone()),
            ),
            _ => None,
        }
    }
}

/// Process-local storage settings. Credentials never enter serialized query plans.
/// Set these variables independently on frontend, scheduler and every executor.
pub fn storage_options() -> HashMap<String, String> {
    let mut options = HashMap::new();
    for (env, key) in [
        ("S3_ENDPOINT", "endpoint"),
        ("S3_REGION", "region"),
        ("S3_ACCESS_KEY_ID", "access_key_id"),
        ("S3_SECRET_ACCESS_KEY", "secret_access_key"),
        ("S3_SESSION_TOKEN", "session_token"),
        ("S3_ALLOW_HTTP", "allow_http"),
    ] {
        if let Ok(value) = std::env::var(env) {
            options.insert(key.to_owned(), value);
        }
    }
    options.insert("virtual_hosted_style_request".into(), "false".into());
    options.insert("connect_timeout".into(), "5s".into());
    options.insert("timeout".into(), "30s".into());
    options
}
