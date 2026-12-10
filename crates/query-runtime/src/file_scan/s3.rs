use std::sync::Arc;

use datafusion::object_store::ObjectStore;
use df_object_store::aws::AmazonS3Builder;
use url::Url;

/// Explicit S3-compatible configuration for admitted file reads. Supply an
/// identity restricted to reading the intended buckets/prefixes by storage policy.
/// It does not consult the environment or fall back to instance credentials.
pub struct S3FileStore(AmazonS3Builder);

impl S3FileStore {
    pub fn new(
        endpoint: &str,
        region: &str,
        access_key: &str,
        secret_key: &str,
    ) -> anyhow::Result<Self> {
        let invalid = || anyhow::anyhow!("Invalid file read object storage configuration");
        let endpoint = Url::parse(endpoint).map_err(|_| invalid())?;
        anyhow::ensure!(
            matches!(endpoint.scheme(), "http" | "https")
                && endpoint.has_host()
                && endpoint.path() == "/"
                && endpoint.query().is_none()
                && endpoint.fragment().is_none()
                && endpoint.username().is_empty()
                && endpoint.password().is_none()
                && ![region, access_key, secret_key]
                    .into_iter()
                    .any(|v| v.trim().is_empty()),
            invalid()
        );
        let builder = AmazonS3Builder::new()
            .with_access_key_id(access_key)
            .with_secret_access_key(secret_key)
            .with_region(region)
            .with_allow_http(endpoint.scheme() == "http")
            .with_endpoint(endpoint.as_str().trim_end_matches('/'))
            .with_virtual_hosted_style_request(false);
        Ok(Self(builder))
    }

    pub fn for_bucket(&self, bucket: &str) -> anyhow::Result<Arc<dyn ObjectStore>> {
        let prefix = format!("s3://{bucket}/").parse::<crate::StoragePrefix>()?;
        anyhow::ensure!(
            prefix.bucket() == bucket,
            "Expected an object storage bucket name"
        );
        let store = self
            .0
            .clone()
            .with_bucket_name(bucket)
            .build()
            .map_err(|_| anyhow::anyhow!("File read object storage unavailable"))?;
        Ok(Arc::new(store))
    }
}
