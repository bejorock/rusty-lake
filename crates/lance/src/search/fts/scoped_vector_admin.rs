//! Inspect raw manifest metadata, then build or remove only the named vector segments.
//! No catalog changes, eager file deletion, index migration or ambient storage.
use super::{TableMaintenance as M, *};
use lance_sdk::{index::optimize::plan_optimize_indices, Dataset};
use lance_table::{
    format::IndexMetadata, io::manifest::read_manifest_indexes, transaction::Operation as Tx,
};

fn vector(index: &IndexMetadata) -> bool {
    index
        .index_details
        .as_ref()
        .is_some_and(|d| is_vector_details(&d.type_url))
}
pub(super) fn is_vector_details(url: &str) -> bool {
    matches!(
        url.rsplit('/').next(),
        Some("lance.index.pb.VectorIndexDetails" | "lance.index.VectorIndexDetails")
    )
}
async fn raw(ds: &Dataset) -> Result<Vec<IndexMetadata>> {
    if !ds.manifest().base_paths.is_empty() {
        return Err(invalid("External base paths not supported"));
    }
    let store = ds.object_store(None).await.map_err(external)?;
    let indices = read_manifest_indexes(&store, ds.manifest_location(), ds.manifest())
        .await
        .map_err(external)?;
    if indices
        .iter()
        .any(|i| i.name == lance_index::frag_reuse::FRAG_REUSE_INDEX_NAME || i.base_id.is_some())
    {
        return Err(invalid("Unsupported index history or external index base"));
    }
    Ok(indices)
}
fn vector_field(ds: &Dataset, field: i32) -> bool {
    ds.schema().field_by_id(field).is_some_and(|f| matches!(f.data_type(),DataType::FixedSizeList(item,d) if d>0 && item.data_type()==&DataType::Float32))
}
fn on(index: &IndexMetadata, name: &str, field: i32) -> bool {
    index.name == name
        && index.fields == [field]
        && vector(index)
        && index.covering_fields.is_empty()
        && index.base_id.is_none()
        && index.fragment_bitmap.is_some()
}
struct Target {
    field: i32,
    old: Vec<IndexMetadata>,
    ids: BTreeSet<uuid::Uuid>,
    covered: bool,
}
impl Target {
    async fn load(ds: &Dataset, name: &str) -> Result<Self> {
        let indices = raw(ds).await?;
        let (old, other): (Vec<_>, Vec<_>) = indices.into_iter().partition(|i| i.name == name);
        let field = old
            .first()
            .and_then(|i| i.fields.first())
            .copied()
            .filter(|f| vector_field(ds, *f))
            .ok_or_else(|| invalid("Named vector index does not exist"))?;
        let ids: BTreeSet<_> = old.iter().map(|i| i.uuid).collect();
        if old.iter().any(|i| !on(i, name, field))
            || ids.len() != old.len()
            || other.iter().any(|i| ids.contains(&i.uuid))
        {
            return Err(invalid("Ambiguous vector index metadata"));
        }
        let mut missing = ds.fragment_bitmap().as_ref().clone();
        for i in &old {
            missing -= i.fragment_bitmap.as_ref().unwrap();
        }
        Ok(Self {
            field,
            old,
            ids,
            covered: missing.is_empty(),
        })
    }
    fn removed(&self, indices: &[IndexMetadata], name: &str) -> bool {
        indices.len() == self.ids.len()
            && indices.iter().all(|i| on(i, name, self.field))
            && indices.iter().map(|i| i.uuid).collect::<BTreeSet<_>>() == self.ids
    }
}
async fn new_field(ds: &Dataset, column: &str, name: &str) -> Result<i32> {
    let field = ds
        .schema()
        .field(column)
        .map(|f| f.id)
        .filter(|f| vector_field(ds, *f))
        .ok_or_else(|| invalid("Invalid vector column"))?;
    if raw(ds).await?.iter().any(|i| {
        i.name == name || (i.fields.contains(&field) && (vector(i) || i.index_details.is_none()))
    }) {
        return Err(invalid(
            "Index name exists or vector column already indexed",
        ));
    }
    Ok(field)
}
pub(super) async fn preflight(ds: &Dataset, action: &M) -> Result<()> {
    match action {
        M::CreateVectorIndex { column, name, .. } => {
            new_field(ds, column, name).await?;
        }
        M::OptimizeVectorIndex { name } | M::DropVectorIndex { name } => {
            Target::load(ds, name).await?;
        }
        _ => return Err(invalid("Expected vector index operation")),
    }
    Ok(())
}
pub(super) async fn stage(ds: &mut Dataset, action: &M) -> Result<Tx> {
    match action {
        M::CreateVectorIndex {
            column,
            name,
            partitions,
            metric,
        } => {
            let params = lance_sdk::index::vector::VectorIndexParams::ivf_flat(
                *partitions,
                metric.as_str().try_into().map_err(external)?,
            );
            let index = ds
                .create_index_builder(&[column.as_str()], IndexType::Vector, &params)
                .name(name.clone())
                .replace(false)
                .execute_uncommitted()
                .await
                .map_err(crate::outcome::write_error)?;
            Ok(Tx::CreateIndex {
                new_indices: vec![index],
                removed_indices: vec![],
            })
        }
        M::DropVectorIndex { name } => Ok(Tx::CreateIndex {
            new_indices: vec![],
            removed_indices: Target::load(ds, name).await?.old,
        }),
        M::OptimizeVectorIndex { name } => {
            let target = Target::load(ds, name).await?;
            if target.covered && target.old.len() == 1 {
                return Ok(Tx::Append { fragments: vec![] });
            }
            let options = OptimizeOptions::new()
                .index_names(vec![name.clone()])
                .num_indices_to_merge(Some(target.old.len()));
            let plan = plan_optimize_indices(ds, &options)
                .await
                .map_err(external)?;
            let ([task], [merge]) = (plan.tasks.as_slice(), plan.merges.as_slice()) else {
                return Err(invalid(
                    "Cannot optimize the named vector index in one publication",
                ));
            };
            if task.read_version != ds.version_id()
                || task.reference.name != *name
                || !target.removed(&task.old_segments, name)
            {
                return Err(invalid("Unexpected vector optimization target"));
            }
            let built = task
                .execute(ds)
                .await
                .map_err(crate::outcome::write_error)?
                .ok_or_else(|| invalid("No vector segment built"))?;
            let output = merge
                .execute(ds, &[built])
                .await
                .map_err(crate::outcome::write_error)?
                .ok_or_else(|| invalid("No vector segment produced"))?;
            if output.replaces.len() != target.ids.len()
                || output.replaces.iter().copied().collect::<BTreeSet<_>>() != target.ids
            {
                return Err(invalid("Unexpected replaced vector segments"));
            }
            Ok(Tx::CreateIndex {
                new_indices: vec![output.segment],
                removed_indices: target.old,
            })
        }
        _ => Err(invalid("Expected vector index operation")),
    }
}
pub(super) async fn matches_commit(ds: &Dataset, action: &M, op: &Tx) -> Result<bool> {
    let full = |idx: &IndexMetadata| {
        idx.fragment_bitmap
            .as_ref()
            .is_some_and(|b| ds.fragment_bitmap().is_subset(b))
    };
    Ok(match action {
        M::CreateVectorIndex { column, name, .. } => {
            let field = new_field(ds, column, name).await?;
            matches!(op,Tx::CreateIndex{new_indices,removed_indices} if removed_indices.is_empty() && matches!(new_indices.as_slice(),[idx] if on(idx,name,field) && idx.dataset_version==ds.version_id() && full(idx)))
        }
        M::DropVectorIndex { name } => {
            let target = Target::load(ds, name).await?;
            matches!(op,Tx::CreateIndex{new_indices,removed_indices} if new_indices.is_empty() && target.removed(removed_indices,name))
        }
        M::OptimizeVectorIndex { name } => {
            let target = Target::load(ds, name).await?;
            if target.covered && target.old.len() == 1 {
                matches!(op,Tx::Append{fragments} if fragments.is_empty())
            } else {
                matches!(op,Tx::CreateIndex{new_indices,removed_indices} if target.removed(removed_indices,name) && matches!(new_indices.as_slice(),[idx] if on(idx,name,target.field) && !target.ids.contains(&idx.uuid) && full(idx)))
            }
        }
        _ => false,
    })
}
