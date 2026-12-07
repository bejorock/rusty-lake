//! Use Lance's native index builder, but publish only the named inverted
//! index in a recoverable fixed slot, with auto-cleanup and rebases disabled.
use super::*;
use lance_index::{frag_reuse::FRAG_REUSE_INDEX_NAME, scalar::inverted::builder::is_staged_path};
use lance_sdk::{index::optimize::plan_optimize_indices, Dataset};
use lance_table::{
    format::IndexMetadata, io::manifest::read_manifest_indexes,
    transaction::Operation as TxOperation,
};

pub(crate) const PROPERTY: &str = "erica.scoped_fts_index_optimize";

pub(crate) fn marker(mutation: &str, name: &str) -> Result<String> {
    serde_json::to_string(&(mutation, name)).map_err(external)
}

struct Target {
    segments: Vec<IndexMetadata>,
    field: i32,
    needs_coverage: bool,
}

impl Target {
    async fn load(ds: &Dataset, name: &str) -> Result<Self> {
        if !ds.manifest().base_paths.is_empty() {
            return Err(invalid(
                "Scoped FTS optimization does not support external base paths",
            ));
        }
        let store = ds.object_store(None).await.map_err(external)?;
        // Use the pinned manifest itself. A query's derived listing can omit
        // unreadable segments or derive different coverage after fragment reuse.
        let mut segments = read_manifest_indexes(&store, ds.manifest_location(), ds.manifest())
            .await
            .map_err(external)?;
        if segments
            .iter()
            .any(|index| index.name == FRAG_REUSE_INDEX_NAME)
        {
            return Err(invalid(
                "Scoped FTS optimization does not support fragment reuse history",
            ));
        }
        segments.retain(|index| index.name == name);
        let field = segments
            .first()
            .and_then(|index| index.fields.first().copied())
            .filter(|id| {
                ds.schema().field_by_id(*id).is_some_and(|field| {
                    matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8)
                })
            })
            .ok_or_else(|| invalid("Named inverted index does not exist"))?;
        if !segments
            .iter()
            .all(|index| is_inverted_on(index, name, field))
        {
            return Err(invalid("Expected an inverted index on one text column"));
        }
        let mut uncovered = ds.fragment_bitmap().as_ref().clone();
        for index in &segments {
            uncovered -= index.fragment_bitmap.as_ref().expect("validated coverage");
        }
        let needs_coverage = !uncovered.is_empty();
        Ok(Self {
            segments,
            field,
            needs_coverage,
        })
    }

    fn segment_ids(&self) -> BTreeSet<uuid::Uuid> {
        self.segments.iter().map(|segment| segment.uuid).collect()
    }

    fn matches(&self, ds: &Dataset, name: &str, operation: &TxOperation) -> bool {
        match operation {
            TxOperation::Append { fragments } => !self.needs_coverage && fragments.is_empty(),
            TxOperation::CreateIndex {
                new_indices,
                removed_indices,
            } if self.needs_coverage => {
                // Lance uses the oldest absorbed segment's version when it
                // merges postings, or the pinned version when it rebuilds.
                let oldest = self
                    .segments
                    .iter()
                    .map(|index| index.dataset_version)
                    .min();
                matches!(new_indices.as_slice(), [index] if
                    is_inverted_on(index, name, self.field)
                    && (index.dataset_version == ds.version_id() || Some(index.dataset_version) == oldest)
                    && !self.segments.iter().any(|old| old.uuid == index.uuid)
                    && index.fragment_bitmap.as_ref().is_some_and(|covered| ds.fragment_bitmap().is_subset(covered)))
                    && removed_indices.len() == self.segments.len()
                    && removed_indices
                        .iter()
                        .all(|index| is_inverted_on(index, name, self.field))
                    && removed_indices
                        .iter()
                        .map(|index| index.uuid)
                        .collect::<BTreeSet<_>>()
                        == self.segment_ids()
            }
            _ => false,
        }
    }
}

fn is_inverted_on(index: &IndexMetadata, name: &str, field: i32) -> bool {
    index.name == name
        && index.fields == [field]
        && index.covering_fields.is_empty()
        && index.base_id.is_none()
        && index.fragment_bitmap.is_some()
        && index
            .index_details
            .as_ref()
            .is_some_and(|details| details.type_url.ends_with(".InvertedIndexDetails"))
}

pub(crate) async fn preflight(ds: &Dataset, name: &str) -> Result<()> {
    Target::load(ds, name).await.map(|_| ())
}

pub(crate) async fn matches_commit(
    ds: &Dataset,
    read_version: u64,
    name: &str,
    operation: &TxOperation,
) -> Result<bool> {
    let original = ds.checkout_version(read_version).await.map_err(external)?;
    Ok(Target::load(&original, name)
        .await?
        .matches(&original, name, operation))
}

pub(super) async fn stage(ds: &Dataset, name: &str) -> Result<TxOperation> {
    let target = Target::load(ds, name).await?;
    // Even a covered index gets a durable zero-row receipt so its request ID
    // cannot pick up a future append. No index files are built in this case.
    if !target.needs_coverage {
        return Ok(TxOperation::Append { fragments: vec![] });
    }
    let options = OptimizeOptions::new()
        .index_names(vec![name.to_owned()])
        .num_indices_to_merge(Some(target.segments.len()));
    let plan = plan_optimize_indices(ds, &options)
        .await
        .map_err(crate::outcome::write_error)?;
    let ([task], [merge]) = (plan.tasks.as_slice(), plan.merges.as_slice()) else {
        return Err(invalid(
            "Lance could not plan optimization of the named inverted index",
        ));
    };
    if task.reference.name != name
        || task
            .old_segments
            .iter()
            .map(|index| index.uuid)
            .collect::<BTreeSet<_>>()
            != target.segment_ids()
    {
        return Err(invalid("Unexpected Lance index optimization target"));
    }
    let built = task
        .execute(ds)
        .await
        .map_err(crate::outcome::write_error)?
        .ok_or_else(|| invalid("Lance did not build an inverted index segment"))?;
    let mut merged = merge
        .execute(ds, &[built])
        .await
        .map_err(crate::outcome::write_error)?
        .ok_or_else(|| invalid("Lance did not produce an inverted index segment"))?;
    if merged.replaces.len() != target.segments.len()
        || merged.replaces.iter().copied().collect::<BTreeSet<_>>() != target.segment_ids()
    {
        return Err(invalid(
            "Lance did not replace exactly the original index segments",
        ));
    }
    // Match Lance's SDK publication step; staging file names aren't visible index files.
    if let Some(files) = merged.segment.files.as_mut() {
        files.retain(|file| !is_staged_path(&file.path));
    }
    let operation = TxOperation::CreateIndex {
        new_indices: vec![merged.segment],
        removed_indices: target.segments.clone(),
    };
    if !target.matches(ds, name, &operation) {
        return Err(invalid(
            "Lance did not produce full coverage for the named inverted index",
        ));
    }
    Ok(operation)
}
