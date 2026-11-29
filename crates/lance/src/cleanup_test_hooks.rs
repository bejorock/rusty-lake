//! Test-only interception of real native cleanup deletes on disposable datasets.
use async_trait::async_trait;
use futures::{stream::BoxStream, StreamExt};
use lance_sdk::{io::WrappingObjectStore, Dataset};
use object_store::{list::PaginatedListStore, path::Path, *};
use std::{path::PathBuf, sync::Arc};

#[derive(Debug, serde::Deserialize)]
struct Arm {
    uri: String,
    mode: String,
}
#[derive(Debug)]
struct Wrapper {
    directory: PathBuf,
    mode: String,
}
#[derive(Debug)]
struct FaultStore {
    inner: Arc<DynObjectStore>,
    directory: PathBuf,
    mode: String,
    deleted: Arc<tokio::sync::Mutex<bool>>,
}

pub(super) async fn wrap(ds: Dataset, uri: &str) -> datafusion::common::Result<Dataset> {
    let Some(directory) = std::env::var_os("ERICA_CLEANUP_TEST_CONTROL") else {
        return Ok(ds);
    };
    let directory = PathBuf::from(directory);
    let arm: Arm = serde_json::from_slice(
        &tokio::fs::read(directory.join("arm.json"))
            .await
            .map_err(crate::external)?,
    )
    .map_err(crate::external)?;
    if arm.uri != uri
        || !uri.starts_with("s3://rusty-lake-test/maintenance-fault-verification/run-")
        || !matches!(arm.mode.as_str(), "pause" | "error")
    {
        return Err(crate::invalid(
            "Cleanup test hook requires an exact disposable URI and mode",
        ));
    }
    Ok(ds.with_object_store_wrappers([Arc::new(Wrapper {
        directory,
        mode: arm.mode,
    }) as Arc<dyn WrappingObjectStore>]))
}
impl WrappingObjectStore for Wrapper {
    fn wrap(&self, _: &str, inner: Arc<DynObjectStore>) -> Arc<DynObjectStore> {
        Arc::new(FaultStore {
            inner,
            directory: self.directory.clone(),
            mode: self.mode.clone(),
            deleted: Arc::new(tokio::sync::Mutex::new(false)),
        })
    }
    fn wrap_paginated(
        &self,
        _: &str,
        original: Arc<dyn PaginatedListStore>,
    ) -> Option<Arc<dyn PaginatedListStore>> {
        Some(original)
    }
}
impl std::fmt::Display for FaultStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CleanupFaultStore")
    }
}
fn injected(message: &str) -> Error {
    Error::Generic {
        store: "CleanupFaultStore",
        source: std::io::Error::other(message.to_owned()).into(),
    }
}
#[async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(&self, p: &Path, v: PutPayload, o: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(p, v, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, p: &Path, o: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(p, o).await
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let inner = self.inner.clone();
        let directory = self.directory.clone();
        let mode = self.mode.clone();
        // Native cleanup invokes multiple deletes concurrently. Share this gate
        // across requests so exactly one real delete finishes before interruption.
        let state = self.deleted.clone();
        paths
            .then(move |path| {
                let inner = inner.clone();
                let directory = directory.clone();
                let mode = mode.clone();
                let state = state.clone();
                async move {
                    let path = path?;
                    let mut deleted = state.lock().await;
                    if *deleted && mode == "error" {
                        return Err(injected(
                            "injected deletion failure after real partial cleanup",
                        ));
                    }
                    inner.delete(&path).await?;
                    if !*deleted {
                        *deleted = true;
                        tokio::fs::write(
                            directory.join("arrived.json"),
                            serde_json::to_vec(
                                &serde_json::json!({"deleted":path.as_ref(),"mode":mode}),
                            )
                            .unwrap(),
                        )
                        .await
                        .map_err(|e| injected(&e.to_string()))?;
                        tokio::time::timeout(std::time::Duration::from_secs(300), async {
                            while !directory.join("release").exists() {
                                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                            }
                        })
                        .await
                        .map_err(|_| injected("cleanup gate timed out"))?;
                    }
                    Ok(path)
                }
            })
            .boxed()
    }
}
