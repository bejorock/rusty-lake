//! Recoverable catalog publication. Stage immutable table data privately, then
//! publish ONE tagged, fixed-slot overwrite of the official V2 manifest dataset.
//! Drops unregister only: physical reclamation is deliberately separate so a
//! stale process can never delete a replacement table or a reader's snapshot.
use super::change::change_rows;
pub use super::change::CatalogChange;
use crate::{
    external, invalid, storage_options, WriteIntent, WriteKind, WriteOptions, WriteResolution,
};
use datafusion::{
    arrow::{
        array::{new_null_array, ArrayRef, StringArray, UInt32Array},
        compute::take,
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
    let (batch, mut additions, keep, stage, updates, root_update) =
        change_rows(intent, change).await?;
    let mut count = 0;
    if stage {
        let root = intent
            .uri
            .strip_suffix("/__manifest")
            .ok_or_else(|| invalid("Invalid catalog URI"))?;
        let object_id = additions[0][0].as_deref().unwrap();
        let generation = uuid::Uuid::new_v4().simple();
        // Logical paths need not fit in a single filesystem component (or
        // the remaining bytes of an object-store key).
        let relative = if object_id.len() <= 180 {
            format!("{generation}_{object_id}")
        } else {
            format!("{generation}_table")
        };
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
            .schema()
            .fields()
            .iter()
            .zip(batch.columns())
            .map(|(field, array)| {
                if field.name() == "metadata" && !updates.is_empty() {
                    let metadata = array
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| invalid("Unsupported catalog metadata"))?;
                    let values = indices.values().iter().map(|&row| {
                        let row = row as usize;
                        updates
                            .get(&row)
                            .map_or_else(|| super::views::text(metadata, row), |v| v.as_deref())
                    });
                    Ok(Arc::new(StringArray::from_iter(values)) as ArrayRef)
                } else {
                    take(array.as_ref(), &indices, None).map_err(external)
                }
            })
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
    let mut tx = if let Some(value) = root_update {
        use lance_table::transaction::{Operation, Transaction, UpdateMap, UpdateMapEntry};
        Transaction::new(
            intent.read_version,
            Operation::UpdateConfig {
                config_updates: None,
                table_metadata_updates: Some(UpdateMap {
                    update_entries: vec![UpdateMapEntry {
                        key: super::views::PROPERTY.into(),
                        value,
                    }],
                    replace: false,
                }),
                schema_metadata_updates: None,
                field_metadata_updates: Default::default(),
            },
            None,
        )
    } else {
        InsertBuilder::new(ds.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Overwrite,
                ..Default::default()
            })
            .execute_uncommitted(all)
            .await
            .map_err(external)?
    };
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
#[path = "publication_tests.rs"]
mod tests;
