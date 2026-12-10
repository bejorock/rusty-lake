use std::{env, sync::Arc};

use async_trait::async_trait;
use datafusion::object_store::ObjectStore;

use crate::{with_file_scans, ExecutionExtensions, FileScan, FileScanResolver, S3FileStore};

const VARIABLES: [&str; 4] = [
    "RUSTY_LAKE_FILE_READ_ENDPOINT",
    "RUSTY_LAKE_FILE_READ_REGION",
    "RUSTY_LAKE_FILE_READ_ACCESS_KEY_ID",
    "RUSTY_LAKE_FILE_READ_SECRET_ACCESS_KEY",
];

/// Opt-in, read-only identity for a single configured warehouse. This never
/// uses the managed catalog's credentials or the ambient AWS credential chain.
pub fn stock_file_reads_from_env() -> anyhow::Result<Option<Arc<dyn FileScanResolver>>> {
    configured(|key| match env::var(key) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(anyhow::anyhow!(
            "Invalid file read environment variable {key}"
        )),
    })
}

/// Use the stock single-warehouse file scan router if configured.
pub fn stock_execution_from_env() -> anyhow::Result<ExecutionExtensions> {
    let extensions = ExecutionExtensions::default();
    match stock_file_reads_from_env()? {
        Some(resolver) => with_file_scans(extensions, resolver),
        None => Ok(extensions),
    }
}

fn configured(
    mut get: impl FnMut(&str) -> anyhow::Result<Option<String>>,
) -> anyhow::Result<Option<Arc<dyn FileScanResolver>>> {
    let [endpoint, region, access_key, secret_key] = VARIABLES.map(&mut get);
    let store = match [endpoint?, region?, access_key?, secret_key?] {
        [None, None, None, None] => return Ok(None),
        [Some(endpoint), Some(region), Some(access_key), Some(secret_key)] => {
            S3FileStore::new(&endpoint, &region, &access_key, &secret_key)?
        }
        _ => anyhow::bail!("Set all four RUSTY_LAKE_FILE_READ_* variables to enable file readers"),
    };
    Ok(Some(Arc::new(SingleWarehouse(store))))
}

struct SingleWarehouse(S3FileStore);

#[async_trait]
impl FileScanResolver for SingleWarehouse {
    async fn resolve(&self, scan: &FileScan) -> anyhow::Result<Arc<dyn ObjectStore>> {
        anyhow::ensure!(
            scan.scope().is_nil(),
            "Invalid single-warehouse storage scope"
        );
        self.0.for_bucket(scan.object().bucket())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[tokio::test]
    async fn stock_configuration_is_all_or_nothing_and_cannot_resolve_a_scoped_plan() {
        assert!(configured(|_| Ok(None)).unwrap().is_none());
        assert!(configured(
            |key| Ok((key == VARIABLES[0]).then(|| "http://localhost:9000".into()))
        )
        .is_err());
        let resolver = configured(|key| {
            Ok(Some(match key {
                "RUSTY_LAKE_FILE_READ_ENDPOINT" => "http://localhost:9000".into(),
                _ => "fixture".into(),
            }))
        })
        .unwrap()
        .unwrap();
        let object: crate::StorageObject = "s3://warehouse-input/sales.csv".parse().unwrap();
        assert!(resolver
            .resolve(&FileScan::new(Uuid::new_v4(), object.clone()))
            .await
            .is_err());
        assert!(resolver
            .resolve(&FileScan::new(Uuid::nil(), object))
            .await
            .is_ok());
    }
}
