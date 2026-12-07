//! Use Lance's native index builder, but publish only the named inverted
//! index in a recoverable fixed slot, with auto-cleanup and rebases disabled.
use super::{
    scoped_index::{is_inverted_on, InvertedTarget},
    *,
};
use lance_index::scalar::inverted::builder::is_staged_path;
use lance_sdk::{index::optimize::plan_optimize_indices, Dataset};
use lance_table::transaction::Operation as TxOperation;

pub(crate) const PROPERTY: &str = "erica.scoped_fts_index_optimize";

pub(crate) fn marker(mutation: &str, name: &str) -> Result<String> {
    serde_json::to_string(&(mutation, name)).map_err(external)
}

struct Target {
    inverted: InvertedTarget,
    needs_coverage: bool,
}

impl Target {
    async fn load(ds: &Dataset, name: &str) -> Result<Self> {
        let inverted = InvertedTarget::load(ds, name).await?;
        let mut uncovered = ds.fragment_bitmap().as_ref().clone();
        for index in &inverted.segments {
            uncovered -= index
                .fragment_bitmap
                .as_ref()
                .ok_or_else(|| invalid("Missing inverted index coverage"))?;
        }
        Ok(Self {
            inverted,
            needs_coverage: !uncovered.is_empty(),
        })
    }

    fn matches(&self, ds: &Dataset, name: &str, operation: &TxOperation) -> bool {
        match operation {
            TxOperation::Append { fragments } => !self.needs_coverage && fragments.is_empty(),
            TxOperation::CreateIndex {
                new_indices,
                removed_indices,
            } if self.needs_coverage => {
                let InvertedTarget { segments, field } = &self.inverted;
                // Lance uses the oldest absorbed segment's version when it
                // merges postings, or the pinned version when it rebuilds.
                let oldest = segments.iter().map(|index| index.dataset_version).min();
                matches!(new_indices.as_slice(), [index] if
                    is_inverted_on(index, name, *field)
                    && (index.dataset_version == ds.version_id() || Some(index.dataset_version) == oldest)
                    && !segments.iter().any(|old| old.uuid == index.uuid)
                    && index.fragment_bitmap.as_ref().is_some_and(|covered| ds.fragment_bitmap().is_subset(covered)))
                    && removed_indices.len() == segments.len()
                    && removed_indices.iter().all(|index| {
                        is_inverted_on(index, name, *field) && index.fragment_bitmap.is_some()
                    })
                    && removed_indices
                        .iter()
                        .map(|index| index.uuid)
                        .collect::<BTreeSet<_>>()
                        == self.inverted.segment_ids()
            }
            _ => false,
        }
    }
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
    let segments = &target.inverted.segments;
    let expected = target.inverted.segment_ids();
    let options = OptimizeOptions::new()
        .index_names(vec![name.to_owned()])
        .num_indices_to_merge(Some(segments.len()));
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
            != expected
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
    if merged.replaces.len() != segments.len()
        || merged.replaces.iter().copied().collect::<BTreeSet<_>>() != expected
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
        removed_indices: segments.clone(),
    };
    if !target.matches(ds, name, &operation) {
        return Err(invalid(
            "Lance did not produce full coverage for the named inverted index",
        ));
    }
    Ok(operation)
}
