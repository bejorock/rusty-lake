//! Scoped inverted index creation is a single, fixed-slot table mutation.
use super::*;
use crate::{mutation::FixedVersionCommit, outcome::conflict, recovery, storage::ScanStorageHook};
use lance_sdk::{dataset::write::CommitBuilder, Dataset};
use lance_table::{
    io::commit::{CommitHandler, ConditionalPutCommitHandler, RenameCommitHandler},
    transaction::{Operation as TxOperation, Transaction},
};

pub(crate) async fn require_new_index(ds: &Dataset, name: &str) -> Result<()> {
    if ds
        .load_indices()
        .await
        .map_err(external)?
        .iter()
        .any(|idx| idx.name == name)
    {
        return Err(invalid("Index name already exists"));
    }
    Ok(())
}

pub(super) async fn execute(
    table: &FtsTable,
    storage: Option<&ScanStorageHook>,
    column: &str,
    name: &str,
    handler: Option<Arc<dyn CommitHandler>>,
) -> Result<()> {
    let intent = table.index_intent()?;
    let denied = || invalid("Lance FTS index creation storage denied");
    let scope = table.scan_scope.as_deref().ok_or_else(denied)?;
    let binding = storage
        .ok_or_else(denied)?
        .resolve_fts_index_create(scope, &intent.uri)
        .await
        .ok_or_else(denied)?;
    // Authorize before opening even the retry result, and use exactly the same
    // store for both reads, index staging, and publishing the manifest slot.
    let builder = || {
        binding
            .configure(DatasetBuilder::from_uri(&intent.uri), &intent.uri)
            .ok_or_else(denied)
    };
    let latest = builder()?.load().await.map_err(external)?;
    verify_target(&latest, &intent).await?;
    if latest.version_id() != intent.read_version {
        return match recovery::resolve_scoped_fts_index(&latest, &intent, column, name).await? {
            Some(0) => Ok(()),
            _ => Err(conflict(
                "Table changed; FTS index creation requires replanning",
            )),
        };
    }
    let inner = handler.unwrap_or_else(|| {
        if intent.uri.starts_with("s3://") {
            Arc::new(ConditionalPutCommitHandler)
        } else {
            Arc::new(RenameCommitHandler)
        }
    });
    #[cfg(feature = "recovery-test-hooks")]
    let inner = crate::recovery_test_hooks::wrap(inner, &intent.uri);
    let handler = Arc::new(FixedVersionCommit {
        expected: intent.read_version + 1,
        inner,
    });
    let mut ds = builder()?
        .with_version(intent.read_version)
        .with_commit_handler(handler.clone())
        .load()
        .await
        .map_err(external)?;
    verify_target(&ds, &intent).await?;
    if Schema::from(ds.schema()) != table.snapshot.schema {
        return Err(invalid("FTS snapshot schema mismatch"));
    }
    require_new_index(&ds, name).await?;
    let index = ds
        .create_index_builder(
            &[column],
            IndexType::Inverted,
            &InvertedIndexParams::default().with_position(true),
        )
        .name(name.to_owned())
        .replace(false)
        .execute_uncommitted()
        .await
        .map_err(crate::outcome::write_error)?;
    let mut tx = Transaction::new(
        intent.read_version,
        TxOperation::CreateIndex {
            new_indices: vec![index],
            removed_indices: vec![],
        },
        None,
    );
    tx.transaction_properties = Some(Arc::new(HashMap::from([
        (
            recovery::SCOPED_FTS_INDEX_PROPERTY.to_owned(),
            recovery::scoped_fts_index_marker(&intent.mutation_id, column, name)?,
        ),
        ("erica.rows".to_owned(), "0".to_owned()),
    ])));
    CommitBuilder::new(Arc::new(ds))
        .with_commit_handler(handler)
        .with_max_retries(0)
        .with_skip_auto_cleanup(true)
        .execute(tx)
        .await
        .map_err(crate::outcome::write_error)?;
    Ok(())
}

async fn verify_target(ds: &Dataset, intent: &crate::WriteIntent) -> Result<()> {
    if !ds.manifest().base_paths.is_empty() {
        return Err(invalid(
            "Scoped FTS index creation does not support external base paths",
        ));
    }
    if recovery::creation_transaction(ds).await? != intent.creation_transaction {
        return Err(conflict("Scoped FTS index target was replaced"));
    }
    Ok(())
}
