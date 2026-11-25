//! Offline native cleanup. Never discard the manifests/transactions that form
//! our recovery proof. Caller must hold root ownership and quiesce readers/writers.
#[cfg(feature = "recovery-test-hooks")]
#[path = "cleanup_test_hooks.rs"]
mod cleanup_test_hooks;

use crate::{external, storage_options, LanceTable};
use datafusion::common::Result;
use lance_sdk::{
    dataset::{
        builder::DatasetBuilder,
        cleanup::{CleanupPolicy, RemovalStats},
    },
    Dataset,
};
use serde::Serialize;
use std::collections::HashSet;

/// Identity pinned once, then reused for preview and execution.
#[derive(Debug)]
pub struct CleanupTarget {
    uri: String,
    version: u64,
    creation_transaction: String,
}
pub async fn prepare_cleanup(table: &LanceTable) -> Result<CleanupTarget> {
    let ds = DatasetBuilder::from_uri(&table.snapshot.uri)
        .with_version(table.version())
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
    let creation_transaction = ds
        .read_transaction_by_version(1)
        .await
        .map_err(external)?
        .ok_or_else(|| crate::invalid("Missing dataset creation evidence"))?
        .uuid;
    Ok(CleanupTarget {
        uri: table.snapshot.uri.clone(),
        version: table.version(),
        creation_transaction,
    })
}

#[derive(Debug, Serialize)]
pub struct CleanupReport {
    pub read_version: u64,
    pub protected_versions: Vec<u64>,
    pub eligible_versions: Vec<u64>,
    pub estimated_bytes: u64,
    pub estimated_versions: u64,
    pub candidate_files: Vec<String>,
    pub candidates_truncated: bool,
    pub warnings: Vec<String>,
    pub removed_bytes: Option<u64>,
    pub failed_deletes: Option<u64>,
}

async fn policy(
    ds: &Dataset,
    retain_days: u32,
    orphans_only: bool,
) -> Result<(CleanupPolicy, Vec<u64>, Vec<u64>)> {
    if retain_days < 7 {
        return Err(crate::invalid("Cleanup retention must be at least 7 days"));
    }
    let cutoff = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(external)?
        .as_secs()
        .saturating_sub(u64::from(retain_days) * 86400);
    let versions = ds.versions().await.map_err(external)?;
    let mut protected = HashSet::from([1, ds.version_id()]);
    for tag in ds.tags().list().await.map_err(external)?.values() {
        // Native cleanup also protects tags. Include them in our public report.
        if tag.branch == ds.manifest().branch {
            protected.insert(tag.version);
        }
    }
    for version in &versions {
        // Missing evidence is not permission to delete history.
        let tx = ds
            .read_transaction_by_version(version.version)
            .await
            .map_err(external)?
            .ok_or_else(|| crate::invalid("Cleanup cannot verify a historical transaction"))?;
        if tx
            .transaction_properties
            .as_ref()
            .is_some_and(|p| p.keys().any(|k| k.starts_with("erica.")))
        {
            protected.insert(version.version);
            protected.insert(tx.read_version);
        }
    }
    let eligible: Vec<_> = versions
        .iter()
        .filter(|v| {
            !orphans_only
                && !protected.contains(&v.version)
                && v.timestamp.timestamp() >= 0
                && (v.timestamp.timestamp() as u64) < cutoff
        })
        .map(|v| v.version)
        .collect();
    let policy = CleanupPolicy {
        versions: Some(eligible.iter().copied().collect()),
        // Keep native seven-day protection of potentially in-progress files.
        delete_unverified: false,
        error_if_tagged_old_versions: true,
        clean_referenced_branches: false,
        ..Default::default()
    };
    let mut protected: Vec<_> = protected.into_iter().collect();
    protected.sort_unstable();
    Ok((policy, protected, eligible))
}

/// Preview is read-only; execute re-evaluates native references and is irreversible.
/// Retaining proof versions can significantly limit reclaimable storage.
pub async fn cleanup_table(
    target: &CleanupTarget,
    retain_days: u32,
    orphans_only: bool,
    execute: bool,
) -> Result<CleanupReport> {
    let ds = DatasetBuilder::from_uri(&target.uri)
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
    let generation = ds
        .read_transaction_by_version(1)
        .await
        .map_err(external)?
        .ok_or_else(|| crate::invalid("Missing dataset creation evidence"))?
        .uuid;
    if ds.version_id() != target.version || generation != target.creation_transaction {
        return Err(crate::invalid("Dataset changed before offline cleanup"));
    }
    let (policy, protected_versions, eligible_versions) =
        policy(&ds, retain_days, orphans_only).await?;
    #[cfg(feature = "recovery-test-hooks")]
    let ds = if execute {
        cleanup_test_hooks::wrap(ds, &target.uri).await?
    } else {
        ds
    };
    let cleanup = ds.cleanup(policy);
    let preview = cleanup.explain().await.map_err(external)?;
    let removed: Option<RemovalStats> = if execute {
        Some(cleanup.execute().await.map_err(external)?)
    } else {
        None
    };
    Ok(CleanupReport {
        read_version: preview.read_version,
        protected_versions,
        eligible_versions,
        estimated_bytes: preview.stats.bytes_removed,
        estimated_versions: preview.stats.old_versions,
        candidate_files: preview
            .candidate_files
            .into_iter()
            .map(|f| f.path)
            .collect(),
        candidates_truncated: preview.candidate_files_truncated,
        warnings: preview.warnings,
        removed_bytes: removed.as_ref().map(|s| s.bytes_removed),
        failed_deletes: removed.map(|s| s.failed_deletes),
    })
}
