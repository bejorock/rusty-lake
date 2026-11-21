//! Recoverable catalog publication. Stage immutable table data privately, then
//! publish ONE tagged, fixed-slot overwrite of the official V2 manifest dataset.
//! Drops unregister only: physical reclamation is deliberately separate so a
//! stale process can never delete a replacement table or a reader's snapshot.
use crate::{
    external, invalid, storage_options, WriteIntent, WriteKind, WriteOptions, WriteResolution,
};
use datafusion::{
    arrow::{
        array::{new_null_array, Array, ArrayRef, StringArray, UInt32Array},
        compute::{concat_batches, take},
        record_batch::{RecordBatch, RecordBatchReader},
    },
    common::Result,
};
use lance_sdk::{
    dataset::{
        builder::DatasetBuilder,
        write::{CommitBuilder, InsertBuilder},
        WriteMode, WriteParams,
    },
    Dataset,
};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub enum CatalogChange {
    CreateNamespace {
        path: Vec<String>,
        if_not_exists: bool,
        database: bool,
    },
    DropNamespace {
        path: Vec<String>,
        if_exists: bool,
        database: bool,
    },
    CreateTable {
        path: Vec<String>,
        if_not_exists: bool,
    },
    DropTable {
        path: Vec<String>,
        if_exists: bool,
    },
}

pub async fn prepare_catalog_write(root: &str) -> Result<WriteIntent> {
    let uri = format!("{}/__manifest", root.trim_end_matches('/'));
    let ds = DatasetBuilder::from_uri(&uri)
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
    let creation = ds
        .read_transaction_by_version(1)
        .await
        .map_err(external)?
        .ok_or_else(|| invalid("Missing catalog creation transaction"))?;
    Ok(WriteIntent {
        kind: WriteKind::Catalog,
        uri,
        read_version: ds.version_id(),
        mutation_id: uuid::Uuid::new_v4().to_string(),
        creation_transaction: creation.uuid,
    })
}

/// Validate against the pinned manifest before admitting effects. Returns the
/// rows to retain and new entries; absence/existence is never recovery evidence.
async fn change_rows(
    intent: &WriteIntent,
    change: &CatalogChange,
) -> Result<(RecordBatch, Vec<[Option<String>; 4]>, Vec<u32>, bool)> {
    if intent.kind != WriteKind::Catalog {
        return Err(invalid("Expected catalog write intent"));
    }
    let ds = DatasetBuilder::from_uri(&intent.uri)
        .with_version(intent.read_version)
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
    // Match the pinned Directory Catalog's forward-compatibility contract:
    // no catalog feature bits are understood by this build. Never silently
    // overwrite a newer manifest, even if its Arrow columns look familiar.
    for key in [
        "lance.namespace.manifest.reader_feature_flags",
        "lance.namespace.manifest.writer_feature_flags",
    ] {
        if let Some(raw) = ds.metadata().get(key) {
            if raw.parse::<u64>().map_err(external)? != 0 {
                return Err(invalid(
                    "Unsupported catalog feature flags; upgrade before writing",
                ));
            }
        }
    }
    let batches = ds.scan().try_into_stream().await.map_err(external)?;
    use futures::TryStreamExt;
    let batches: Vec<RecordBatch> = batches.try_collect().await.map_err(external)?;
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::from(ds.schema()));
    let batch = concat_batches(&schema, &batches).map_err(external)?;
    let ids = batch
        .column_by_name("object_id")
        .and_then(|a| a.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| invalid("Unsupported catalog object_id"))?;
    let kinds = batch
        .column_by_name("object_type")
        .and_then(|a| a.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| invalid("Unsupported catalog object_type"))?;
    let (path, create, if_exists, namespace, database) = match change {
        CatalogChange::CreateNamespace {
            path,
            if_not_exists,
            database,
        } => (path, true, *if_not_exists, true, *database),
        CatalogChange::DropNamespace {
            path,
            if_exists,
            database,
        } => (path, false, *if_exists, true, *database),
        CatalogChange::CreateTable {
            path,
            if_not_exists,
        } => (path, true, *if_not_exists, false, false),
        CatalogChange::DropTable { path, if_exists } => (path, false, *if_exists, false, false),
    };
    for part in path {
        crate::catalog::validate_schema(part)?;
    }
    if path.is_empty()
        || (namespace && (path.len() > 2 || (database != (path.len() == 1))))
        || (!namespace && path.len() != 3)
    {
        return Err(invalid("Invalid catalog path"));
    }
    let id = path.join("$");
    let existing = (0..ids.len()).find(|&i| ids.value(i) == id);
    if let Some(i) = existing {
        if kinds.value(i) != if namespace { "namespace" } else { "table" } {
            return Err(invalid("Catalog name held by another object type"));
        }
    }
    let mut additions = Vec::new();
    let mut removed = Vec::new();
    let mut stage = false;
    if create {
        if existing.is_some() {
            if !if_exists {
                return Err(invalid("Catalog object already exists"));
            }
        } else {
            if path.len() > 1 {
                let parent = path[..path.len() - 1].join("$");
                if !(0..ids.len()).any(|i| ids.value(i) == parent && kinds.value(i) == "namespace")
                {
                    return Err(invalid("Parent namespace does not exist"));
                }
            }
            additions.push([
                Some(id.clone()),
                Some(if namespace { "namespace" } else { "table" }.into()),
                None,
                None,
            ]);
            stage = !namespace;
        }
        // Database and its public schema are one atomic catalog transaction.
        if database {
            let public = format!("{id}$public");
            if !(0..ids.len()).any(|i| ids.value(i) == public) {
                additions.push([Some(public), Some("namespace".into()), None, None]);
            }
        }
    } else {
        if (database && path[0] == crate::DATABASE)
            || (namespace && !database && path[1] == crate::DEFAULT_SCHEMA)
        {
            return Err(invalid("Default database/public schema cannot be dropped"));
        }
        if existing.is_none() && !if_exists {
            return Err(invalid("Catalog object does not exist"));
        }
        if let Some(i) = existing {
            removed.push(i);
        }
        if namespace {
            let prefix = format!("{id}$");
            for i in 0..ids.len() {
                if ids.value(i).starts_with(&prefix) {
                    if database
                        && ids.value(i) == format!("{id}$public")
                        && kinds.value(i) == "namespace"
                    {
                        removed.push(i);
                    } else {
                        return Err(invalid("Namespace is not empty"));
                    }
                }
            }
        }
    }
    if ids.len() > u32::MAX as usize {
        return Err(invalid("Catalog too large"));
    }
    let keep = (0..ids.len())
        .filter(|i| !removed.contains(i))
        .map(|i| i as u32)
        .collect();
    Ok((batch, additions, keep, stage))
}

pub async fn validate_catalog_change(intent: &WriteIntent, change: &CatalogChange) -> Result<()> {
    change_rows(intent, change).await.map(|_| ())
}

pub async fn publish_catalog_change(
    intent: &WriteIntent,
    change: &CatalogChange,
    reader: Option<Box<dyn RecordBatchReader + Send>>,
    options: WriteOptions,
) -> Result<u64> {
    publish_with_handler(intent, change, reader, options, None).await
}

async fn publish_with_handler(
    intent: &WriteIntent,
    change: &CatalogChange,
    reader: Option<Box<dyn RecordBatchReader + Send>>,
    options: WriteOptions,
    inner: Option<Arc<dyn lance_table::io::commit::CommitHandler>>,
) -> Result<u64> {
    match crate::resolve_write(intent).await? {
        WriteResolution::Committed(rows) => return Ok(rows),
        WriteResolution::Fenced => return Err(invalid("Catalog operation was fenced")),
        WriteResolution::Unresolved => (),
    }
    if intent.kind != WriteKind::Catalog {
        return Err(invalid("Expected catalog write intent"));
    }
    let latest = DatasetBuilder::from_uri(&intent.uri)
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
    if latest
        .read_transaction_by_version(1)
        .await
        .map_err(external)?
        .is_none_or(|tx| tx.uuid != intent.creation_transaction)
    {
        return Err(invalid("Catalog generation changed"));
    }
    let (batch, mut additions, keep, stage) = change_rows(intent, change).await?;
    let mut count = 0;
    if stage {
        let root = intent
            .uri
            .strip_suffix("/__manifest")
            .ok_or_else(|| invalid("Invalid catalog URI"))?;
        let relative = format!(
            "{}_{}",
            uuid::Uuid::new_v4().simple(),
            additions[0][0].as_ref().unwrap()
        );
        let uri = format!("{root}/{relative}");
        let ds = Dataset::write(
            reader.ok_or_else(|| invalid("Create requires Arrow data/schema"))?,
            &uri,
            Some(options.params()?),
        )
        .await
        .map_err(external)?;
        count = u64::try_from(ds.count_rows(None).await.map_err(external)?).map_err(external)?;
        additions[0][2] = Some(relative);
    }
    let indices = UInt32Array::from(keep);
    let retained = RecordBatch::try_new(
        batch.schema(),
        batch
            .columns()
            .iter()
            .map(|a| take(a.as_ref(), &indices, None).map_err(external))
            .collect::<Result<Vec<_>>>()?,
    )
    .map_err(external)?;
    let mut all = vec![retained];
    if !additions.is_empty() {
        let mut columns: Vec<ArrayRef> = Vec::new();
        for f in batch.schema().fields() {
            let position = match f.name().as_str() {
                "object_id" => Some(0),
                "object_type" => Some(1),
                "location" => Some(2),
                "metadata" => Some(3),
                _ => None,
            };
            columns.push(if let Some(p) = position {
                Arc::new(StringArray::from(
                    additions
                        .iter()
                        .map(|r| r[p].as_deref())
                        .collect::<Vec<_>>(),
                ))
            } else {
                if !f.is_nullable() {
                    return Err(invalid("Unknown nonnullable catalog extension"));
                }
                new_null_array(f.data_type(), additions.len())
            });
        }
        all.push(RecordBatch::try_new(batch.schema(), columns).map_err(external)?);
    }
    let inner: Arc<dyn lance_table::io::commit::CommitHandler> = inner.unwrap_or_else(|| {
        if intent.uri.starts_with("s3://") {
            Arc::new(lance_table::io::commit::ConditionalPutCommitHandler)
        } else {
            Arc::new(lance_table::io::commit::RenameCommitHandler)
        }
    });
    let handler = Arc::new(crate::mutation::FixedVersionCommit {
        expected: intent.read_version + 1,
        inner,
    });
    let ds = Arc::new(
        DatasetBuilder::from_uri(&intent.uri)
            .with_version(intent.read_version)
            .with_storage_options(storage_options())
            .with_commit_handler(handler.clone())
            .load()
            .await
            .map_err(external)?,
    );
    let mut tx = InsertBuilder::new(ds.clone())
        .with_params(&WriteParams {
            mode: WriteMode::Overwrite,
            ..Default::default()
        })
        .execute_uncommitted(all)
        .await
        .map_err(external)?;
    tx.transaction_properties = Some(Arc::new(
        [
            (
                "erica.catalog_operation_id".into(),
                intent.mutation_id.clone(),
            ),
            ("erica.rows".into(), count.to_string()),
        ]
        .into(),
    ));
    let attempt = CommitBuilder::new(ds)
        .with_commit_handler(handler)
        .with_max_retries(0)
        .execute(tx)
        .await;
    match crate::resolve_write(intent).await? {
        WriteResolution::Committed(rows) => Ok(rows),
        _ => Err(attempt
            .err()
            .map(crate::outcome::write_error)
            .unwrap_or_else(|| invalid("Catalog publication unresolved"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{fence_write, fencing_tests::Boundary, resolve_write, LanceCatalog};
    use lance_table::io::commit::RenameCommitHandler;
    async fn fixture() -> (tempfile::TempDir, String, CatalogChange) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("catalog").to_str().unwrap().to_owned();
        LanceCatalog::open(&root).await.unwrap();
        (
            dir,
            root,
            CatalogChange::CreateNamespace {
                path: vec!["analytics".into()],
                if_not_exists: false,
                database: true,
            },
        )
    }
    #[tokio::test]
    async fn catalog_refuses_unknown_feature_flags_without_publication() {
        let (_dir, root, change) = fixture().await;
        let mut ds = DatasetBuilder::from_uri(format!("{root}/__manifest"))
            .load()
            .await
            .unwrap();
        ds.update_metadata([("lance.namespace.manifest.writer_feature_flags", "1")])
            .await
            .unwrap();
        let intent = prepare_catalog_write(&root).await.unwrap();
        assert!(validate_catalog_change(&intent, &change).await.is_err());
        assert!(
            publish_catalog_change(&intent, &change, None, WriteOptions::default())
                .await
                .is_err()
        );
        assert_eq!(
            prepare_catalog_write(&root).await.unwrap().read_version,
            intent.read_version
        );
    }
    #[tokio::test]
    async fn catalog_fence_beats_old_publisher_and_database_public_is_atomic() {
        let (_dir, root, change) = fixture().await;
        let intent = prepare_catalog_write(&root).await.unwrap();
        let boundary = Boundary::with_inner(false, Arc::new(RenameCommitHandler));
        let (i, c, b) = (intent.clone(), change.clone(), boundary.clone());
        let task = tokio::spawn(async move {
            publish_with_handler(&i, &c, None, WriteOptions::default(), Some(b)).await
        });
        boundary.arrived.acquire().await.unwrap().forget();
        assert_eq!(fence_write(&intent).await.unwrap(), WriteResolution::Fenced);
        boundary.release.add_permits(1);
        assert!(task.await.unwrap().is_err());
        let catalog = LanceCatalog::open(&root).await.unwrap();
        assert!(!catalog
            .database_names()
            .await
            .unwrap()
            .contains(&"analytics".into()));
        let next = prepare_catalog_write(&root).await.unwrap();
        assert_eq!(
            publish_catalog_change(&next, &change, None, WriteOptions::default())
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            catalog
                .for_database("analytics")
                .await
                .unwrap()
                .schema_names()
                .await
                .unwrap(),
            vec!["public"]
        );
        assert_eq!(
            publish_catalog_change(&next, &change, None, WriteOptions::default())
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            prepare_catalog_write(&root).await.unwrap().read_version,
            next.read_version + 1
        );
    }
    #[tokio::test]
    async fn lost_catalog_reply_has_positive_evidence_and_drop_does_not_delete_data() {
        let (_dir, root, change) = fixture().await;
        let intent = prepare_catalog_write(&root).await.unwrap();
        let boundary = Boundary::with_inner(true, Arc::new(RenameCommitHandler));
        boundary.release.add_permits(1);
        assert_eq!(
            publish_with_handler(
                &intent,
                &change,
                None,
                WriteOptions::default(),
                Some(boundary)
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            resolve_write(&intent).await.unwrap(),
            WriteResolution::Committed(0)
        );
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "id",
                datafusion::arrow::datatypes::DataType::Int64,
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                42,
            ]))],
        )
        .unwrap();
        let reader = Box::new(datafusion::arrow::record_batch::RecordBatchIterator::new(
            vec![Ok(batch)],
            schema,
        ));
        let create = CatalogChange::CreateTable {
            path: vec!["analytics".into(), "public".into(), "events".into()],
            if_not_exists: false,
        };
        let i = prepare_catalog_write(&root).await.unwrap();
        assert_eq!(
            publish_catalog_change(&i, &create, Some(reader), WriteOptions::default())
                .await
                .unwrap(),
            1
        );
        let catalog = LanceCatalog::open(&root)
            .await
            .unwrap()
            .for_database("analytics")
            .await
            .unwrap();
        let old = catalog.table("events").await.unwrap();
        let drop = CatalogChange::DropTable {
            path: vec!["analytics".into(), "public".into(), "events".into()],
            if_exists: false,
        };
        let i = prepare_catalog_write(&root).await.unwrap();
        publish_catalog_change(&i, &drop, None, WriteOptions::default())
            .await
            .unwrap();
        assert!(catalog.table_names().await.unwrap().is_empty());
        assert_eq!(old.version(), 1);
        // A reader holding the old immutable dataset can still read it.
        let ctx = datafusion::prelude::SessionContext::new();
        assert_eq!(
            ctx.read_table(Arc::new(old))
                .unwrap()
                .collect()
                .await
                .unwrap()[0]
                .num_rows(),
            1
        );
    }
}
