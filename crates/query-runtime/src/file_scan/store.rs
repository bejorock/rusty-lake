use std::{fmt, sync::Arc};

use async_trait::async_trait;
use datafusion::object_store::{
    path::Path, CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use futures::{stream, stream::BoxStream, StreamExt};

use super::{FileScan, FileScanResolver};

pub(super) struct FileStore(pub Arc<dyn FileScanResolver>);

impl fmt::Display for FileStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("read-only file scans")
    }
}

impl fmt::Debug for FileStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

fn unsupported() -> Error {
    Error::NotSupported {
        source: "File scans support only exact object reads".into(),
    }
}

fn read_error(location: &Path, source: &'static str) -> Error {
    Error::PermissionDenied {
        path: location.to_string(),
        source: source.into(),
    }
}

#[async_trait]
impl ObjectStore for FileStore {
    async fn get_opts(&self, location: &Path, opts: GetOptions) -> Result<GetResult> {
        let scan =
            FileScan::from_path(location).map_err(|_| read_error(location, "Invalid file scan"))?;
        let store = self
            .0
            .resolve(&scan)
            .await
            .map_err(|_| read_error(location, "File scan storage unavailable"))?;
        let key = Path::parse(scan.object().key())?;
        let mut result = store.get_opts(&key, opts).await.map_err(|err| match err {
            // Don't allow ListingTable to fall back to treating this as a prefix.
            Error::NotFound { .. } => Error::Generic {
                store: "file scans",
                source: "The file does not exist".into(),
            },
            // Never include a backend response body or configuration in a plan error.
            Error::PermissionDenied { .. } | Error::Unauthenticated { .. } => {
                read_error(location, "File scan rejected by object storage")
            }
            _ => Error::Generic {
                store: "file scans",
                source: "Object storage read failed".into(),
            },
        })?;
        result.meta.location = location.clone();
        Ok(result)
    }

    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(unsupported())
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(unsupported())
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        stream::once(async { Err(unsupported()) }).boxed()
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        stream::once(async { Err(unsupported()) }).boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Err(unsupported())
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(unsupported())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::object_store::{memory::InMemory, ObjectStoreExt};
    use futures::TryStreamExt;
    use uuid::Uuid;

    struct Scope(Uuid, Arc<InMemory>);

    #[async_trait]
    impl FileScanResolver for Scope {
        async fn resolve(&self, scan: &FileScan) -> anyhow::Result<Arc<dyn ObjectStore>> {
            anyhow::ensure!(scan.scope() == self.0 && scan.object().bucket() == "raw-data");
            Ok(self.1.clone())
        }
    }

    #[tokio::test]
    async fn reads_only_the_exact_object_through_the_bound_scope() {
        let scope = Uuid::new_v4();
        let data = Arc::new(InMemory::new());
        data.put(&Path::from("sales/orders.csv"), "1,2,3".into())
            .await
            .unwrap();
        let object: crate::StorageObject = "s3://raw-data/sales/orders.csv".parse().unwrap();
        let valid = Path::parse(FileScan::new(scope, object.clone()).path()).unwrap();
        let invalid = Path::parse(FileScan::new(Uuid::new_v4(), object).path()).unwrap();
        let store = FileStore(Arc::new(Scope(scope, data)));
        assert_eq!(store.head(&valid).await.unwrap().location, valid);
        assert_eq!(store.get_range(&valid, 2..3).await.unwrap().as_ref(), b"2");
        assert!(store.head(&invalid).await.is_err());
        assert!(store.head(&Path::from("sales/orders.csv")).await.is_err());
        assert!(store
            .list(Some(&valid))
            .try_collect::<Vec<_>>()
            .await
            .is_err());
        assert!(store.put(&valid, "overwrite".into()).await.is_err());
        assert!(store.delete(&valid).await.is_err());
    }
}
