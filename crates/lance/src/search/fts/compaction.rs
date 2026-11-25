//! Native rewrite tasks with one guarded publication. Native commit_compaction
//! reserves fragment IDs in a separate commit even without indexes. Here IDs
//! are allocated by the final Rewrite transaction, which is safe ONLY when no
//! indexes or stable row identities need address remapping.
use super::*;

pub(super) async fn compact(
    ds: &mut lance_sdk::Dataset,
    snapshot: &Snapshot,
    target_rows: u64,
    properties: HashMap<String, String>,
) -> Result<()> {
    if ds.manifest().uses_stable_row_ids() {
        return Err(invalid(
            "Compaction with stable row IDs is not yet supported",
        ));
    }
    // load_indices() can hide unsupported segments. The manifest section
    // check also refuses those, rather than mistaking them for no indexes.
    if ds.manifest().index_section.is_some()
        || !ds.load_indices().await.map_err(external)?.is_empty()
    {
        return Err(invalid("Compaction currently requires a table without indexes; indexed compaction needs a multi-publication recovery protocol"));
    }
    use lance_sdk::dataset::optimize::{plan_compaction, CompactionOptions};
    use lance_table::transaction::{Operation, RewriteGroup, Transaction};
    let options = CompactionOptions {
        target_rows_per_fragment: usize::try_from(target_rows).map_err(external)?,
        materialize_deletions: true,
        materialize_deletions_threshold: 0.0,
        ..Default::default()
    };
    let plan = plan_compaction(ds, &options).await.map_err(external)?;
    let mut groups = Vec::new();
    for task in plan.compaction_tasks() {
        let result = task
            .execute(ds)
            .await
            .map_err(crate::outcome::write_error)?;
        if result.row_addrs.is_some() || result.read_version != snapshot.version {
            return Err(invalid(
                "Compaction requires address remapping or a different snapshot",
            ));
        }
        groups.push(RewriteGroup {
            old_fragments: result.original_fragments,
            new_fragments: result.new_fragments,
        });
    }
    let operation = if groups.is_empty() {
        Operation::Append { fragments: vec![] }
    } else {
        Operation::Rewrite {
            groups,
            rewritten_indices: vec![],
            frag_reuse_index: None,
        }
    };
    let mut tx = Transaction::new(snapshot.version, operation, None);
    tx.transaction_properties = Some(Arc::new(properties));
    // Dataset carries FixedVersionCommit. Never reserve a version or publish
    // outside that handler. Unknown outcomes leave staged files for safe GC.
    lance_sdk::dataset::write::CommitBuilder::new(Arc::new(ds.clone()))
        .with_max_retries(0)
        .execute(tx)
        .await
        .map_err(crate::outcome::write_error)?;
    Ok(())
}
