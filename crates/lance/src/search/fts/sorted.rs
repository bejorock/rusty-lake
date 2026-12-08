//! Whole-table native sort followed by one guarded rewrite publication.
use super::*;

pub(super) async fn rewrite(
    ds: &mut lance_sdk::Dataset,
    snapshot: &Snapshot,
    column: &str,
    target_rows: u64,
    properties: HashMap<String, String>,
) -> Result<()> {
    use lance_table::transaction::Transaction;
    let operation = stage(ds, snapshot, column, target_rows).await?;
    let mut tx = Transaction::new(snapshot.version, operation, None);
    tx.transaction_properties = Some(Arc::new(properties));
    lance_sdk::dataset::write::CommitBuilder::new(Arc::new(ds.clone()))
        .with_max_retries(0)
        .execute(tx)
        .await
        .map_err(crate::outcome::write_error)?;
    Ok(())
}

pub(super) async fn stage(
    ds: &lance_sdk::Dataset,
    snapshot: &Snapshot,
    column: &str,
    target_rows: u64,
) -> Result<lance_table::transaction::Operation> {
    use lance_sdk::dataset::{
        scanner::ColumnOrdering, write::InsertBuilder, WriteMode, WriteParams,
    };
    use lance_table::transaction::{Operation, RewriteGroup};
    if ds.manifest().uses_stable_row_ids()
        || ds.manifest().index_section.is_some()
        || !ds.load_indices().await.map_err(external)?.is_empty()
    {
        return Err(invalid(
            "Sorted rewrite requires a table without indexes or stable row IDs",
        ));
    }
    let old_fragments = ds.manifest().fragments.as_ref().clone();
    let mut fragments = Vec::new();
    if ds.count_rows(None).await.map_err(external)? > 0 {
        let mut scanner = ds.scan();
        scanner
            .order_by(Some(vec![ColumnOrdering::asc_nulls_last(
                column.to_owned(),
            )]))
            .map_err(external)?;
        let stream = scanner.try_into_stream().await.map_err(external)?;
        use futures::StreamExt;
        let source: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(snapshot.schema.clone()),
            stream.map(|batch| batch.map_err(external)),
        ));
        let params = WriteParams {
            mode: WriteMode::Append,
            max_rows_per_file: usize::try_from(target_rows).map_err(external)?,
            ..Default::default()
        };
        let staged = InsertBuilder::new(Arc::new(ds.clone()))
            .with_params(&params)
            .execute_uncommitted_stream(source)
            .await
            .map_err(crate::outcome::write_error)?;
        let Operation::Append {
            fragments: staged_fragments,
        } = staged.operation
        else {
            return Err(invalid("Unexpected sorted rewrite staging operation"));
        };
        fragments = staged_fragments;
    }
    let operation = if old_fragments.is_empty() {
        if !fragments.is_empty() {
            return Err(invalid("Rewrite produced rows for an empty table"));
        }
        Operation::Append { fragments: vec![] }
    } else {
        Operation::Rewrite {
            groups: vec![RewriteGroup {
                old_fragments,
                new_fragments: fragments,
            }],
            rewritten_indices: vec![],
            frag_reuse_index: None,
        }
    };
    Ok(operation)
}
