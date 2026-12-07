//! Metadata-only removal of all original segments of one named inverted index.
use super::{
    scoped_index::{is_inverted_on, InvertedTarget},
    *,
};
use lance_sdk::Dataset;
use lance_table::transaction::Operation as TxOperation;

pub(crate) const PROPERTY: &str = "erica.scoped_fts_index_drop";

pub(crate) fn marker(mutation: &str, name: &str) -> Result<String> {
    serde_json::to_string(&(mutation, name)).map_err(external)
}

pub(crate) async fn preflight(ds: &Dataset, name: &str) -> Result<()> {
    InvertedTarget::load(ds, name).await.map(|_| ())
}

pub(super) async fn stage(ds: &Dataset, name: &str) -> Result<TxOperation> {
    let target = InvertedTarget::load(ds, name).await?;
    Ok(TxOperation::CreateIndex {
        new_indices: vec![],
        removed_indices: target.segments,
    })
}

pub(crate) async fn matches_commit(
    ds: &Dataset,
    read_version: u64,
    name: &str,
    operation: &TxOperation,
) -> Result<bool> {
    let TxOperation::CreateIndex {
        new_indices,
        removed_indices,
    } = operation
    else {
        return Ok(false);
    };
    if !new_indices.is_empty() || removed_indices.is_empty() {
        return Ok(false);
    }
    // Absence from the current index listing doesn't prove a drop. Read the
    // original manifest and require the full set of removed segment identities.
    let original = ds.checkout_version(read_version).await.map_err(external)?;
    let target = InvertedTarget::load(&original, name).await?;
    Ok(removed_indices.len() == target.segments.len()
        && removed_indices
            .iter()
            .all(|index| is_inverted_on(index, name, target.field))
        && removed_indices
            .iter()
            .map(|index| index.uuid)
            .collect::<BTreeSet<_>>()
            == target.segment_ids())
}
