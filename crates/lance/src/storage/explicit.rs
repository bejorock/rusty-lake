use std::{fmt, sync::Arc};

use datafusion::common::Result;
use lance_io::object_store::{
    ObjectStore as LanceStore, ObjectStoreParams, ObjectStoreProvider, ObjectStoreRegistry,
    DEFAULT_CLOUD_IO_PARALLELISM, DEFAULT_DOWNLOAD_RETRY_COUNT,
};
use lance_sdk::{
    dataset::{DEFAULT_INDEX_CACHE_SIZE, DEFAULT_METADATA_CACHE_SIZE},
    session::Session,
};
use object_store::{path::Path, prefix::PrefixStore, ObjectStore};
use url::Url;

/// A process-local object store anchored at one `s3://` or `gs://` directory.
///
/// Supply a client rooted at the bucket, with its own explicit credentials and
/// transport settings. Paths passed to the client are confined to the directory.
/// Clones share a private Lance session; create a new binding for a different
/// authority. This type is not a plan descriptor or a credential resolver.
#[derive(Clone)]
pub struct ScopedObjectStore {
    root: Arc<str>,
    session: Arc<Session>,
}

impl fmt::Debug for ScopedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedObjectStore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl ScopedObjectStore {
    pub fn new(root: &str, store: Arc<dyn ObjectStore>) -> Result<Self> {
        let (scheme, _, path) = cloud_path(root)?;
        let registry = Arc::new(ObjectStoreRegistry::empty());
        let root: Arc<str> = root.into();
        registry.insert(
            scheme,
            Arc::new(ExplicitProvider {
                root: root.clone(),
                store: Arc::new(PrefixStore::new(store, path)),
            }),
        );
        Ok(Self {
            root,
            session: Arc::new(Session::new(
                DEFAULT_INDEX_CACHE_SIZE,
                DEFAULT_METADATA_CACHE_SIZE,
                registry,
            )),
        })
    }

    pub fn root(&self) -> &str {
        &self.root
    }

    pub(super) fn permits(&self, uri: &str) -> bool {
        relative_to(self.root(), uri).is_some()
    }

    pub(crate) fn session(&self) -> Arc<Session> {
        self.session.clone()
    }
}

struct ExplicitProvider {
    root: Arc<str>,
    store: Arc<dyn ObjectStore>,
}

impl fmt::Debug for ExplicitProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ExplicitProvider(..)")
    }
}

#[async_trait::async_trait]
impl ObjectStoreProvider for ExplicitProvider {
    async fn new_store(
        &self,
        url: Url,
        params: &ObjectStoreParams,
    ) -> lance_sdk::Result<LanceStore> {
        self.extract_path(&url)?;
        Ok(LanceStore::new(
            self.store.clone(),
            url,
            params.resolved_block_size()?,
            params.object_store_wrapper.clone(),
            params.use_constant_size_upload_parts,
            // The supplied client need not guarantee lexical order.
            false,
            DEFAULT_CLOUD_IO_PARALLELISM,
            DEFAULT_DOWNLOAD_RETRY_COUNT,
            None,
        ))
    }

    // Lance calls this even on a registry cache hit. Return paths relative to
    // the scoped directory, never bucket-relative paths from raw dataset URIs.
    fn extract_path(&self, url: &Url) -> lance_sdk::Result<Path> {
        relative_to(&self.root, url.as_str())
            .ok_or_else(|| lance_sdk::Error::invalid_input("Object is outside the scoped store"))
    }
}

fn relative_to(root: &str, uri: &str) -> Option<Path> {
    cloud_path(uri).ok()?;
    let tail = uri.strip_prefix(root)?;
    if tail.is_empty() {
        Some(Path::default())
    } else {
        Path::parse(tail.strip_prefix('/')?).ok()
    }
}

/// Reject ambiguous encodings before handing any path to a URL parser or SDK.
pub(crate) fn cloud_path(uri: &str) -> Result<(&str, &str, Path)> {
    let invalid = || crate::invalid("Invalid scoped object-store location");
    let (scheme, rest) = uri.split_once("://").ok_or_else(invalid)?;
    let (bucket, key) = rest.split_once('/').ok_or_else(invalid)?;
    if !matches!(scheme, "s3" | "gs")
        || !(3..=63).contains(&bucket.len())
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_.".contains(&b))
        || !bucket.as_bytes()[0].is_ascii_alphanumeric()
        || !bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric()
        || key.is_empty()
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/_-.~$".contains(&b))
    {
        return Err(invalid());
    }
    let path = Path::parse(key).map_err(|_| invalid())?;
    if path.as_ref() != key {
        return Err(invalid());
    }
    Ok((scheme, bucket, path))
}
