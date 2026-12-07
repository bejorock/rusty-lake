//! Publish one scoped inverted index operation in the exact next manifest slot.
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
    handler: Option<Arc<dyn CommitHandler>>,
) -> Result<bool> {
    let intent = table.index_intent()?;
    let optimizing = matches!(table.operation, Operation::OptimizeScoped { .. });
    let denied = || {
        invalid(if optimizing {
            "Lance FTS index optimization storage denied"
        } else {
            "Lance FTS index creation storage denied"
        })
    };
    let scope = table.scan_scope.as_deref().ok_or_else(denied)?;
    let storage = storage.ok_or_else(denied)?;
    let binding = if optimizing {
        storage.resolve_fts_index_optimize(scope, &intent.uri).await
    } else {
        storage.resolve_fts_index_create(scope, &intent.uri).await
    }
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
        let committed = match &table.operation {
            Operation::CreateScoped { column, name } => {
                recovery::resolve_scoped_fts_index(&latest, &intent, column, name).await?
            }
            Operation::OptimizeScoped { name } => {
                recovery::resolve_scoped_fts_optimization(&latest, &intent, name).await?
            }
            _ => return Err(invalid("Expected scoped FTS index operation")),
        };
        return match committed {
            Some(0) => Ok(false),
            _ => Err(conflict(
                "Table changed; FTS index operation requires replanning",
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
    let (operation, property, marker) = match &table.operation {
        Operation::CreateScoped { column, name } => (
            stage_creation(&mut ds, column, name).await?,
            recovery::SCOPED_FTS_INDEX_PROPERTY,
            recovery::scoped_fts_index_marker(&intent.mutation_id, column, name)?,
        ),
        Operation::OptimizeScoped { name } => (
            super::scoped_optimize::stage(&ds, name).await?,
            super::scoped_optimize::PROPERTY,
            super::scoped_optimize::marker(&intent.mutation_id, name)?,
        ),
        _ => return Err(invalid("Expected scoped FTS index operation")),
    };
    let mut tx = Transaction::new(intent.read_version, operation, None);
    tx.transaction_properties = Some(Arc::new(HashMap::from([
        (property.to_owned(), marker),
        ("erica.rows".to_owned(), "0".to_owned()),
    ])));
    CommitBuilder::new(Arc::new(ds))
        .with_commit_handler(handler)
        .with_max_retries(0)
        .with_skip_auto_cleanup(true)
        .execute(tx)
        .await
        .map_err(crate::outcome::write_error)?;
    Ok(true)
}

async fn stage_creation(ds: &mut Dataset, column: &str, name: &str) -> Result<TxOperation> {
    require_new_index(ds, name).await?;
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
    Ok(TxOperation::CreateIndex {
        new_indices: vec![index],
        removed_indices: vec![],
    })
}

async fn verify_target(ds: &Dataset, intent: &crate::WriteIntent) -> Result<()> {
    if !ds.manifest().base_paths.is_empty() {
        return Err(invalid(
            "Scoped FTS index operations do not support external base paths",
        ));
    }
    if recovery::creation_transaction(ds).await? != intent.creation_transaction {
        return Err(conflict("Scoped FTS index target was replaced"));
    }
    Ok(())
}
