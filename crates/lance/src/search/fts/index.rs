#[allow(unused_imports)]
use super::*;

pub(super) enum IndexCoverage {
    All,
    Inverted,
    Vector,
}

impl IndexCoverage {
    fn matches(&self, type_url: Option<&str>) -> bool {
        match self {
            Self::All => true,
            Self::Inverted => type_url.is_some_and(|url| url.ends_with(".InvertedIndexDetails")),
            Self::Vector => type_url.is_some_and(super::scoped_vector_admin::is_vector_details),
        }
    }
}

/// Snapshot-local, read-only coverage. Union segment bitmaps so optimized/delta
/// indexes produce one row per logical name and never count a fragment twice.
/// Avoid index_statistics: its legacy-metadata fallback can commit a migration.
pub(super) async fn index_coverage(
    ds: &lance_sdk::Dataset,
    schema: SchemaRef,
    kind: IndexCoverage,
) -> Result<RecordBatch> {
    let mut indices = BTreeMap::<String, (BTreeSet<String>, BTreeSet<u32>)>::new();
    for index in ds.load_indices().await.map_err(external)?.iter() {
        if !kind.matches(index.index_details.as_ref().map(|d| d.type_url.as_str())) {
            continue;
        }
        let (columns, covered) = indices.entry(index.name.clone()).or_default();
        for id in &index.fields {
            let field = ds
                .schema()
                .field_by_id(*id)
                .ok_or_else(|| invalid("Index references an unknown column"))?;
            columns.insert(field.name.clone());
        }
        let fragments = index
            .fragment_bitmap
            .as_ref()
            .ok_or_else(|| invalid("Index coverage unavailable: missing fragment metadata"))?;
        covered.extend(fragments.iter());
    }
    // count_rows(None) subtracts deletion vectors, including deleted indexed rows.
    let mut fragments = Vec::new();
    if !indices.is_empty() {
        for fragment in ds.get_fragments() {
            let id = u32::try_from(fragment.id()).map_err(external)?;
            let rows = fragment.count_rows(None).await.map_err(external)? as u64;
            fragments.push((id, rows));
        }
    }
    let mut names = Vec::new();
    let mut columns = Vec::new();
    let mut indexed_rows = Vec::new();
    let mut unindexed_rows = Vec::new();
    let mut indexed_fragments = Vec::new();
    let mut unindexed_fragments = Vec::new();
    for (name, (fields, covered)) in indices {
        names.push(name);
        columns.push(fields.into_iter().collect::<Vec<_>>().join(","));
        let (mut ir, mut ur, mut inf, mut unf) = (0u64, 0u64, 0u64, 0u64);
        for (id, rows) in &fragments {
            if covered.contains(id) {
                ir += rows;
                inf += 1;
            } else {
                ur += rows;
                unf += 1;
            }
        }
        indexed_rows.push(ir);
        unindexed_rows.push(ur);
        indexed_fragments.push(inf);
        unindexed_fragments.push(unf);
    }
    let versions = vec![ds.version_id(); names.len()];
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(names)),
            Arc::new(StringArray::from(columns)),
            Arc::new(UInt64Array::from(versions)),
            Arc::new(UInt64Array::from(indexed_rows)),
            Arc::new(UInt64Array::from(unindexed_rows)),
            Arc::new(UInt64Array::from(indexed_fragments)),
            Arc::new(UInt64Array::from(unindexed_fragments)),
        ],
    )?)
}

pub(super) async fn run_operation(
    ds: &mut lance_sdk::Dataset,
    snapshot: &Snapshot,
    op: &Operation,
) -> Result<()> {
    if let Operation::DropVector { name } | Operation::OptimizeVector { name } = op {
        if !ds.load_indices().await.map_err(external)?.iter().any(|i| {
            &i.name == name
                && i.index_details
                    .as_ref()
                    .is_some_and(|d| d.type_url.ends_with("VectorIndexDetails"))
        }) {
            Err(invalid("Named vector index does not exist"))?;
        }
    }
    let properties = HashMap::from([
        (
            if matches!(
                op,
                Operation::Compact { .. } | Operation::SortedRewrite { .. }
            ) {
                "erica.compaction_operation_id"
            } else {
                "erica.index_operation_id"
            }
            .to_owned(),
            snapshot.mutation_id.clone(),
        ),
        ("erica.rows".to_owned(), "0".to_owned()),
    ]);
    match op {
        Operation::SortedRewrite {
            column,
            target_rows,
        } => {
            super::sorted::rewrite(ds, snapshot, column, *target_rows, properties).await?;
        }
        Operation::Compact { target_rows } => {
            super::compaction::compact(ds, snapshot, *target_rows, properties).await?;
        }
        Operation::CreateVector {
            column,
            name,
            partitions,
            metric,
        } => {
            // Lance 14 selects the first column index, even when another
            // has the requested metric. Segment pinning would suppress
            // uncovered-row fallback, so allow one vector index per column.
            let id = ds
                .schema()
                .field(column)
                .ok_or_else(|| invalid("Missing vector column"))?
                .id;
            if ds.load_indices().await.map_err(external)?.iter().any(|i| {
                i.fields.first() == Some(&id)
                    && i.index_details
                        .as_ref()
                        .is_some_and(|d| d.type_url.ends_with("VectorIndexDetails"))
            }) {
                Err(invalid(
                    "This column already has a vector index; drop it before creating another",
                ))?;
            }
            let params = lance_sdk::index::vector::VectorIndexParams::ivf_flat(
                *partitions,
                metric.as_str().try_into().map_err(external)?,
            );
            ds.create_index_builder(&[column.as_str()], IndexType::Vector, &params)
                .name(name.clone())
                .replace(false)
                .transaction_properties(properties.clone())
                .await
                .map_err(crate::outcome::write_error)?;
        }
        Operation::Create { column, name } => {
            ds.create_index_builder(
                &[column.as_str()],
                IndexType::Inverted,
                &InvertedIndexParams::default().with_position(true),
            )
            .name(name.clone())
            .replace(false)
            .transaction_properties(properties.clone())
            .await
            .map_err(crate::outcome::write_error)?;
        }
        Operation::Drop { name } | Operation::DropVector { name } => {
            use lance_table::transaction::{Operation as TxOperation, Transaction};
            let indices = ds
                .load_indices()
                .await
                .map_err(external)?
                .iter()
                .filter(|index| &index.name == name)
                .cloned()
                .collect::<Vec<_>>();
            if indices.is_empty() {
                Err(invalid("Index does not exist"))?;
            }
            let mut tx = Transaction::new(
                snapshot.version,
                TxOperation::CreateIndex {
                    new_indices: vec![],
                    removed_indices: indices,
                },
                None,
            );
            tx.transaction_properties = Some(Arc::new(properties.clone()));
            lance_sdk::dataset::write::CommitBuilder::new(Arc::new(ds.clone()))
                .with_max_retries(0)
                .execute(tx)
                .await
                .map_err(crate::outcome::write_error)?;
        }
        Operation::Optimize { name } | Operation::OptimizeVector { name } => {
            if !ds
                .load_indices()
                .await
                .map_err(external)?
                .iter()
                .any(|i| &i.name == name)
            {
                Err(invalid("Index does not exist"))?;
            }
            ds.optimize_indices(
                &OptimizeOptions::new()
                    .index_names(vec![name.clone()])
                    .transaction_properties(properties.clone()),
            )
            .await
            .map_err(crate::outcome::write_error)?;
            // Native optimization can succeed without a commit. Record that
            // success in the SAME guarded slot so it too is recoverable.
            if ds.version_id() == snapshot.version {
                use lance_table::transaction::{Operation as TxOperation, Transaction};
                let mut tx = Transaction::new(
                    snapshot.version,
                    TxOperation::Append { fragments: vec![] },
                    None,
                );
                tx.transaction_properties = Some(Arc::new(properties));
                lance_sdk::dataset::write::CommitBuilder::new(Arc::new(ds.clone()))
                    .with_max_retries(0)
                    .execute(tx)
                    .await
                    .map_err(crate::outcome::write_error)?;
            }
        }
        _ => unreachable!(),
    }
    Ok(())
}
