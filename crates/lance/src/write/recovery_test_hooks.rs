//! Feature-gated publication controls for an isolated integration test only.
//! No hook code is compiled into a normal service build.
use async_trait::async_trait;
use lance_sdk::io::ObjectStore;
use lance_table::{
    format::{IndexMetadata, Manifest},
    io::commit::{
        CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
    },
};
use std::{path::PathBuf, sync::Arc};

#[derive(Debug)]
struct Gate {
    inner: Arc<dyn CommitHandler>,
    directory: PathBuf,
    uri: String,
}
#[derive(serde::Deserialize)]
struct Arm {
    uri: String,
    mode: String,
}
pub(crate) fn wrap(inner: Arc<dyn CommitHandler>, uri: &str) -> Arc<dyn CommitHandler> {
    match std::env::var_os("ERICA_INDEX_TEST_CONTROL") {
        Some(directory) => Arc::new(Gate {
            inner,
            directory: directory.into(),
            uri: uri.into(),
        }),
        None => inner,
    }
}
impl Gate {
    async fn wait(&self, mode: &str) -> Result<(), CommitError> {
        let arms = tokio::fs::read(self.directory.join("arm.json"))
            .await
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Vec<Arm>>(&bytes).ok())
            .unwrap_or_default();
        let Some(position) = arms
            .iter()
            .position(|arm| arm.uri == self.uri && arm.mode == mode)
        else {
            return Ok(());
        };
        tokio::fs::write(
            self.directory.join(format!("arrived-{position}")),
            &self.uri,
        )
        .await
        .map_err(|e| CommitError::OtherError(e.into()))?;
        let wait = async {
            while !self.directory.join("release").exists() {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(300), wait)
            .await
            .map_err(|_| {
                CommitError::OtherError(lance_sdk::Error::io("test publication gate timed out"))
            })?;
        if mode == "after" {
            return Err(CommitError::OtherError(lance_sdk::Error::io(
                "injected lost index publication reply",
            )));
        }
        Ok(())
    }
}
#[async_trait]
impl CommitHandler for Gate {
    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &object_store::path::Path,
        store: &ObjectStore,
        writer: ManifestWriter,
        naming: ManifestNamingScheme,
        transaction: Option<lance_table::format::Transaction>,
    ) -> Result<ManifestLocation, CommitError> {
        self.wait("before").await?;
        let result = self
            .inner
            .commit(manifest, indices, base, store, writer, naming, transaction)
            .await?;
        self.wait("after").await?;
        Ok(result)
    }
}
