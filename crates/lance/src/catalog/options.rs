use std::{collections::HashMap, sync::Arc};

use crate::{external, invalid, storage::validate_scan_scope, storage_options, validate_uri};
use datafusion::common::Result;
use lance_sdk::{
    dataset::WriteParams,
    io::{ObjectStoreParams, StorageOptionsAccessor},
};

/// Settings retained by one catalog and its database handles, never a plan.
pub(crate) struct ScopedStorage {
    pub(super) scope: String,
    options: HashMap<String, String>,
}

impl ScopedStorage {
    pub(super) fn new(
        root: &str,
        scope: &str,
        mut options: HashMap<String, String>,
    ) -> Result<Self> {
        validate_scan_scope(scope)?;
        if root.starts_with("s3://") {
            s3_path(root)?;
            if [
                "aws_access_key_id",
                "aws_secret_access_key",
                "aws_region",
                "aws_endpoint_url_s3",
            ]
            .iter()
            .any(|key| {
                options
                    .get(*key)
                    .is_none_or(|value| value.trim().is_empty())
            }) {
                return Err(invalid(
                    "Scoped S3 catalog requires explicit region, endpoint and static keys",
                ));
            }
            // Use only the supplied credential source, including when the
            // surrounding process has credentials configured for other work.
            options.insert("aws_provider_scheme".into(), "token".into());
            options.insert("aws_skip_signature".into(), "false".into());
            options.insert("use_opendal".into(), "false".into());
            options.entry("aws_session_token".into()).or_default();
        } else {
            local_path(root)?;
            if !options.is_empty() {
                return Err(invalid(
                    "Scoped local catalog does not take storage options",
                ));
            }
        }
        Ok(Self {
            scope: scope.to_owned(),
            options,
        })
    }

    pub(super) fn same_location_and_options(&self, other: &Self) -> bool {
        fn location(s: &ScopedStorage) -> std::collections::BTreeMap<&String, &String> {
            s.options
                .iter()
                .filter(|(k, _)| {
                    !matches!(
                        k.as_str(),
                        "aws_access_key_id" | "aws_secret_access_key" | "aws_session_token"
                    )
                })
                .collect()
        }
        self.scope == other.scope && location(self) == location(other)
    }

    pub(super) fn options(&self) -> HashMap<String, String> {
        self.options.clone()
    }

    pub(super) async fn reserve_stage(root: &str, uri: &str) -> Result<()> {
        if !root.starts_with("s3://") {
            // Atomic mkdir rejects an existing location, including symlinks.
            tokio::fs::create_dir(local_path(uri)?)
                .await
                .map_err(external)?;
        }
        Self::check_location(root, uri).await
    }

    pub(crate) async fn check_location(root: &str, uri: &str) -> Result<()> {
        validate_uri(uri)?;
        let inside = if root.starts_with("s3://") {
            s3_path(uri)?
                .strip_prefix(s3_path(root)?)
                .is_some_and(|suffix| suffix.starts_with('/'))
        } else if uri.starts_with("s3://") {
            false
        } else {
            let root = tokio::fs::canonicalize(local_path(root)?)
                .await
                .map_err(external)?;
            let path = tokio::fs::canonicalize(local_path(uri)?)
                .await
                .map_err(external)?;
            path != root && path.starts_with(root)
        };
        if !inside {
            return Err(invalid(
                "Scoped catalog table location is outside its warehouse root",
            ));
        }
        Ok(())
    }
}

fn s3_path(uri: &str) -> Result<&str> {
    let path = uri
        .strip_prefix("s3://")
        .unwrap_or_default()
        .trim_end_matches('/');
    if path.is_empty()
        || path.starts_with('/')
        || path.contains(['%', '\\', ':'])
        || object_store::path::Path::parse(path).is_err()
    {
        return Err(invalid("Invalid scoped S3 catalog path"));
    }
    Ok(path)
}

fn local_path(uri: &str) -> Result<&str> {
    if let Some(path) = uri.strip_prefix("file://") {
        if !path.starts_with('/') || path.contains('%') {
            return Err(invalid("Invalid scoped local catalog path"));
        }
        return Ok(path);
    }
    Ok(uri)
}

/// Writer limits are independent of query execution partition counts.
#[derive(Clone, Copy, Debug, Default, serde::Deserialize)]
pub struct WriteOptions {
    pub max_rows_per_file: Option<usize>,
    pub max_bytes_per_file: Option<usize>,
}
impl WriteOptions {
    pub(crate) fn params(self) -> Result<WriteParams> {
        self.params_with_storage(storage_options())
    }

    pub(super) fn params_with_storage(
        self,
        options: HashMap<String, String>,
    ) -> Result<WriteParams> {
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
                options,
            ))),
            ..Default::default()
        });
        Ok(params)
    }
}
