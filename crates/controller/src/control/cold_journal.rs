//! Cold offline capture/restore of a local scoped journal. Never reconcile or create a missing source.
use super::{Journal, Ledger};
use anyhow::{ensure, Context, Result};
use std::{
    collections::HashSet,
    fs::{self, DirBuilder, File, OpenOptions},
    io::{Read, Write},
    path::Path,
};
use uuid::Uuid;

const MAX_BYTES: usize = 64 * 1024 * 1024;

/// An existing journal's server ownership lock and its byte-exact, verified terminal history.
/// The caller must independently verify warehouse/root/generation, stop all clients and workers,
/// secure the directory and bundle, and keep the lock until the whole cold operation is complete.
/// The lock alone cannot fence jobs or external storage clients. The bytes contain sensitive SQL.
#[must_use]
pub struct ColdScopedJournal {
    bytes: Vec<u8>,
    _lock: File,
}

impl ColdScopedJournal {
    /// Capture an existing bound journal. Missing evidence, pending writes, lock contention and
    /// unknown identities are refusals; this never initializes an empty journal as a substitute.
    pub fn open_existing(
        directory: &Path,
        root: &str,
        warehouse: &str,
        generation: Uuid,
    ) -> Result<Self> {
        ensure!(
            fs::symlink_metadata(directory)?.is_dir(),
            "Invalid cold journal directory"
        );
        let lock_path = directory.join("owner.lock");
        regular(&lock_path)?;
        let lock = OpenOptions::new().read(true).write(true).open(&lock_path)?;
        lock.try_lock().context("Cold journal already owned")?;
        let path = directory.join("operations.json");
        regular(&path)?;
        let mut bytes = Vec::new();
        File::open(path)?
            .take(MAX_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        validate(&bytes, root, warehouse, generation)?;
        Ok(Self { bytes, _lock: lock })
    }

    /// Install checked bytes into a *new* directory under an existing trusted parent. Never merge,
    /// overwrite or remove an existing journal. Keep the warehouse unavailable through verification;
    /// interruption can leave an incomplete directory, which a subsequent call refuses to adopt.
    pub fn install_new(
        directory: &Path,
        root: &str,
        warehouse: &str,
        generation: Uuid,
        bytes: &[u8],
    ) -> Result<Self> {
        validate(bytes, root, warehouse, generation)?;
        let parent = directory
            .parent()
            .context("Cold journal requires an existing parent")?;
        ensure!(
            fs::symlink_metadata(parent)?.is_dir(),
            "Invalid cold journal parent"
        );
        let mut dir = DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(directory)?;
        File::open(parent)?.sync_all()?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let lock = options.open(directory.join("owner.lock"))?;
        lock.try_lock()?;
        lock.sync_all()?;
        let mut file = tempfile::NamedTempFile::new_in(directory)?;
        file.write_all(bytes)?;
        file.as_file().sync_all()?;
        file.persist_noclobber(directory.join("operations.json"))?;
        File::open(directory)?.sync_all()?;
        Ok(Self {
            bytes: bytes.to_owned(),
            _lock: lock,
        })
    }

    /// Validate a supplied archive before making any changes to an empty destination. This
    /// checks binding and terminal records, not authenticity, freshness or storage quiescence.
    pub fn validate_archive(
        root: &str,
        warehouse: &str,
        generation: Uuid,
        bytes: &[u8],
    ) -> Result<()> {
        validate(bytes, root, warehouse, generation)
    }

    /// Sensitive archive payload; do not log it. Preserves all original request UUIDs and results.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

fn regular(path: &Path) -> Result<()> {
    let m = fs::symlink_metadata(path)?;
    ensure!(m.is_file(), "Invalid cold journal file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(m.nlink() == 1, "Unexpected cold journal hard link");
    }
    Ok(())
}
fn validate(bytes: &[u8], root: &str, warehouse: &str, generation: Uuid) -> Result<()> {
    ensure!(
        !generation.is_nil()
            && !root.is_empty()
            && !warehouse.is_empty()
            && bytes.len() <= MAX_BYTES,
        "Invalid cold journal identity or size"
    );
    let ledger: Ledger = serde_json::from_slice(bytes)
        .map_err(|_| anyhow::anyhow!("Invalid cold journal format"))?;
    ensure!(
        ledger.format == 2
            && ledger.root == root
            && ledger
                .scoped
                .as_ref()
                .is_some_and(|s| s.warehouse_id == warehouse
                    && s.catalog_generation == generation.to_string()),
        "Cold journal warehouse binding mismatch"
    );
    Journal::validate_records(&ledger)?;
    let prefix = format!("{}/", root.trim_end_matches('/'));
    let mut requests = HashSet::new();
    for op in ledger.operations.values() {
        ensure!(
            op.state == "committed",
            "Cold journal contains noncommitted work"
        );
        ensure!(
            op.request_id.as_ref().is_none_or(|id| requests.insert(id)),
            "Ambiguous cold journal request"
        );
        let relative = op
            .intent
            .uri
            .strip_prefix(&prefix)
            .context("Cold journal intent outside catalog")?;
        ensure!(
            !relative.contains(['%', '\\', '\0', ':'])
                && relative
                    .split('/')
                    .all(|p| !p.is_empty() && p != "." && p != ".."),
            "Invalid cold journal target"
        );
    }
    Ok(())
}
