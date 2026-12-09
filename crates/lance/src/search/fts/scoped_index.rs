//! Publish one scoped inverted index operation in the exact next manifest slot.
use super::*;
use crate::{mutation::FixedVersionCommit, outcome::conflict, recovery, storage::ScanStorageHook};
use lance_index::frag_reuse::FRAG_REUSE_INDEX_NAME;
use lance_sdk::{dataset::write::CommitBuilder, Dataset};
use lance_table::{
    format::IndexMetadata,
    io::{
        commit::{CommitHandler, ConditionalPutCommitHandler, RenameCommitHandler},
        manifest::read_manifest_indexes,
    },
    transaction::{Operation as TxOperation, Transaction},
};

/// Inspect the original manifest, not the filtered, query-facing index listing.
pub(super) struct InvertedTarget {
    pub(super) segments: Vec<IndexMetadata>,
    pub(super) field: i32,
}

impl InvertedTarget {
    pub(super) async fn load(ds: &Dataset, name: &str) -> Result<Self> {
        if !ds.manifest().base_paths.is_empty() {
            return Err(invalid(
                "Scoped FTS index operations do not support external base paths",
            ));
        }
        let store = ds.object_store(None).await.map_err(external)?;
        let indices = read_manifest_indexes(&store, ds.manifest_location(), ds.manifest())
            .await
            .map_err(external)?;
        if indices
            .iter()
            .any(|index| index.name == FRAG_REUSE_INDEX_NAME)
        {
            return Err(invalid(
                "Scoped FTS index operations do not support fragment reuse history",
            ));
        }
        let field = indices
            .iter()
            .find(|index| index.name == name)
            .and_then(|index| index.fields.first().copied())
            .filter(|id| {
                ds.schema().field_by_id(*id).is_some_and(|field| {
                    matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8)
                })
            })
            .ok_or_else(|| invalid("Named inverted index does not exist"))?;
        let mut target_ids = BTreeSet::new();
        for index in indices.iter().filter(|index| index.name == name) {
            if !is_inverted_on(index, name, field) || !target_ids.insert(index.uuid) {
                return Err(invalid(
                    "Expected an unambiguous inverted index on one text column",
                ));
            }
        }
        // Lance removes by UUID, not by name. Reject an ambiguous manifest
        // instead of removing an unrelated index that shares a segment ID.
        if indices
            .iter()
            .any(|index| index.name != name && target_ids.contains(&index.uuid))
        {
            return Err(invalid("Ambiguous inverted index segment identity"));
        }
        Ok(Self {
            field,
            segments: indices
                .into_iter()
                .filter(|index| index.name == name)
                .collect(),
        })
    }

    pub(super) fn segment_ids(&self) -> BTreeSet<uuid::Uuid> {
        self.segments.iter().map(|segment| segment.uuid).collect()
    }
}

pub(super) fn is_inverted_on(index: &IndexMetadata, name: &str, field: i32) -> bool {
    index.name == name
        && index.fields == [field]
        && index.covering_fields.is_empty()
        && index.base_id.is_none()
        && index
            .index_details
            .as_ref()
            .is_some_and(|details| details.type_url.ends_with(".InvertedIndexDetails"))
}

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
    let denied = || {
        invalid(match table.operation {
            Operation::DropScoped { .. } => "Lance FTS index drop storage denied",
            Operation::OptimizeScoped { .. } => "Lance FTS index optimization storage denied",
            Operation::MaintenanceScoped(_) => "Lance table maintenance storage denied",
            _ => "Lance FTS index creation storage denied",
        })
    };
    let scope = table.scan_scope.as_deref().ok_or_else(denied)?;
    let storage = storage.ok_or_else(denied)?;
    let binding = match table.operation {
        Operation::CreateScoped { .. } => {
            storage.resolve_fts_index_create(scope, &intent.uri).await
        }
        Operation::OptimizeScoped { .. } => {
            storage.resolve_fts_index_optimize(scope, &intent.uri).await
        }
        Operation::DropScoped { .. } => storage.resolve_fts_index_drop(scope, &intent.uri).await,
        Operation::MaintenanceScoped(ref action) => {
            storage
                .0
                .resolve_table_maintenance(scope, &intent.uri, action.kind())
                .await
        }
        _ => return Err(invalid("Expected scoped FTS index operation")),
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
            Operation::MaintenanceScoped(action) => action.committed(&latest, &intent).await?,
            Operation::CreateScoped { column, name } => {
                recovery::resolve_scoped_fts_index(&latest, &intent, column, name).await?
            }
            Operation::OptimizeScoped { name } => {
                recovery::resolve_scoped_fts_optimization(&latest, &intent, name).await?
            }
            Operation::DropScoped { name } => {
                recovery::resolve_scoped_fts_drop(&latest, &intent, name).await?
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
        if crate::storage::cloud_uri(&intent.uri) {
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
        Operation::MaintenanceScoped(action) => (
            action.stage(&mut ds, &table.snapshot).await?,
            super::scoped_maintenance::PROPERTY,
            action.marker(&intent.mutation_id)?,
        ),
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
        Operation::DropScoped { name } => (
            super::scoped_drop::stage(&ds, name).await?,
            super::scoped_drop::PROPERTY,
            super::scoped_drop::marker(&intent.mutation_id, name)?,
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
