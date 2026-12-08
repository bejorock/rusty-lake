//! Access identities and owners live in the catalog publication that creates
//! or transfers a resource, not in a separate PostgreSQL transaction.
use std::{collections::BTreeMap, sync::Arc};

use datafusion::{
    arrow::{array::StringArray, compute::concat_batches, record_batch::RecordBatch},
    common::Result,
};
use lance_sdk::dataset::builder::DatasetBuilder;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::views::{self, properties};
use crate::{external, invalid, storage_options, WriteIntent, WriteKind};

const PROPERTY: &str = "erica.namespace_access.v1";
const TABLE_PROPERTY: &str = "erica.table_access.v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationKind {
    Table,
    View,
}

/// An exact kind in the native catalog. An ownership receipt never applies to a different kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnedObjectKind {
    Namespace,
    Table,
    View,
}

impl OwnedObjectKind {
    pub fn relation(self) -> Option<RelationKind> {
        match self {
            Self::Table => Some(RelationKind::Table),
            Self::View => Some(RelationKind::View),
            Self::Namespace => None,
        }
    }
}
impl From<RelationKind> for OwnedObjectKind {
    fn from(k: RelationKind) -> Self {
        match k {
            RelationKind::Table => Self::Table,
            RelationKind::View => Self::View,
        }
    }
}

pub type OwnershipMap = BTreeMap<Vec<String>, Option<NamespaceIdentity>>;

pub struct CatalogOwnership {
    pub namespaces: OwnershipMap,
    pub relations: BTreeMap<Vec<String>, (RelationKind, Option<NamespaceIdentity>)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NamespaceOwner {
    User(Uuid),
    Role(Uuid),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceIdentity {
    pub id: Uuid,
    pub owner: NamespaceOwner,
}

impl NamespaceIdentity {
    pub fn new(owner: NamespaceOwner) -> Self {
        Self {
            id: Uuid::new_v4(),
            owner,
        }
    }
}

fn read(raw: Option<&str>, key: &str) -> Result<Option<NamespaceIdentity>> {
    let properties = properties(raw)?;
    let family = key.strip_suffix("v1").expect("versioned access property");
    if properties
        .keys()
        .any(|candidate| candidate.starts_with(family) && candidate != key)
    {
        return Err(invalid("Unsupported authorization metadata version"));
    }
    properties
        .get(key)
        .map(|value| serde_json::from_str(value).map_err(external))
        .transpose()
}

fn write_property(raw: Option<&str>, key: &str, identity: NamespaceIdentity) -> Result<String> {
    read(raw, key)?;
    let mut properties = properties(raw)?;
    properties.insert(
        key.into(),
        serde_json::to_string(&identity).map_err(external)?,
    );
    serde_json::to_string(&properties).map_err(external)
}

pub(super) fn read_namespace(raw: Option<&str>) -> Result<Option<NamespaceIdentity>> {
    read(raw, PROPERTY)
}

pub(super) fn write(raw: Option<&str>, identity: NamespaceIdentity) -> Result<String> {
    write_property(raw, PROPERTY, identity)
}

pub(super) fn read_table(raw: Option<&str>) -> Result<Option<NamespaceIdentity>> {
    read(raw, TABLE_PROPERTY)
}

pub(super) fn write_table(raw: Option<&str>, identity: NamespaceIdentity) -> Result<String> {
    write_property(raw, TABLE_PROPERTY, identity)
}

pub(super) fn namespaces(
    batch: &RecordBatch,
) -> Result<BTreeMap<Vec<String>, Option<NamespaceIdentity>>> {
    let string = |name| {
        batch
            .column_by_name(name)
            .and_then(|array| array.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| invalid("Invalid namespace catalog schema"))
    };
    let (ids, kinds, metadata) = (
        string("object_id")?,
        string("object_type")?,
        string("metadata")?,
    );
    let mut namespaces = BTreeMap::new();
    let mut identities = std::collections::BTreeSet::new();
    for row in 0..batch.num_rows() {
        if kinds.value(row) == "namespace" {
            let path = views::namespace_path(ids.value(row));
            let identity = read_namespace(views::text(metadata, row))?;
            if identity.is_some_and(|identity| !identities.insert(identity.id))
                || namespaces.insert(path, identity).is_some()
            {
                return Err(invalid("Duplicate namespace identity or path"));
            }
        }
    }
    Ok(namespaces)
}

/// Read identities from the same pinned manifest used to validate a catalog
/// change. A legacy namespace is present with no owner until explicitly assigned.
pub async fn namespace_ownership(intent: &WriteIntent) -> Result<OwnershipMap> {
    Ok(catalog_ownership(intent).await?.namespaces)
}

/// Read namespaces, base tables and views from exactly one catalog generation/version.
pub async fn catalog_ownership(intent: &WriteIntent) -> Result<CatalogOwnership> {
    if intent.kind != WriteKind::Catalog {
        return Err(invalid("Expected catalog write intent"));
    }
    let ds = DatasetBuilder::from_uri(&intent.uri)
        .with_version(intent.read_version)
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
    if ds
        .read_transaction_by_version(1)
        .await
        .map_err(external)?
        .is_none_or(|creation| creation.uuid != intent.creation_transaction)
    {
        return Err(invalid("Catalog generation changed"));
    }
    read_identities(&ds, &read_batch(&ds).await?)
}

pub(super) async fn read_batch(ds: &lance_sdk::Dataset) -> Result<RecordBatch> {
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::from(ds.schema()));
    use futures::TryStreamExt;
    let batches: Vec<RecordBatch> = ds
        .scan()
        .try_into_stream()
        .await
        .map_err(external)?
        .try_collect()
        .await
        .map_err(external)?;
    concat_batches(&schema, &batches).map_err(external)
}

pub(super) fn read_identities(
    ds: &lance_sdk::Dataset,
    batch: &RecordBatch,
) -> Result<CatalogOwnership> {
    identities(batch, &read_view_rows(ds, batch)?)
}

pub(super) fn read_view_rows(ds: &lance_sdk::Dataset, batch: &RecordBatch) -> Result<ViewRows> {
    let ids = strings(batch, "object_id")?;
    let kinds = strings(batch, "object_type")?;
    let metadata = strings(batch, "metadata")?;
    let mut view_rows = BTreeMap::new();
    for row in 0..batch.num_rows() {
        if kinds.value(row) == "namespace" {
            view_rows.insert(
                views::namespace_path(ids.value(row)),
                (Some(row), views::decode(views::text(metadata, row))?),
            );
        }
    }
    view_rows.insert(
        vec![],
        (
            None,
            views::decode_views(ds.metadata().get(views::PROPERTY).map(String::as_str))?,
        ),
    );
    Ok(view_rows)
}

pub(super) fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| invalid("Invalid catalog schema"))
}

pub(super) type ViewRows = BTreeMap<Vec<String>, (Option<usize>, views::Views)>;

pub(super) fn identities(batch: &RecordBatch, view_rows: &ViewRows) -> Result<CatalogOwnership> {
    let namespaces = namespaces(batch)?;
    let mut seen: std::collections::BTreeSet<_> =
        namespaces.values().flatten().map(|id| id.id).collect();
    let mut relations = BTreeMap::new();
    let mut put = |path, kind, identity: Option<NamespaceIdentity>| {
        if identity.is_some_and(|entry| !seen.insert(entry.id))
            || namespaces.contains_key(&path)
            || relations.insert(path, (kind, identity)).is_some()
        {
            return Err(invalid("Duplicate protected resource identity or path"));
        }
        Ok(())
    };
    let (ids, kinds, metadata) = (
        strings(batch, "object_id")?,
        strings(batch, "object_type")?,
        strings(batch, "metadata")?,
    );
    for row in 0..batch.num_rows() {
        if kinds.value(row) == "table" {
            put(
                views::namespace_path(ids.value(row)),
                RelationKind::Table,
                read_table(views::text(metadata, row))?,
            )?;
        }
    }
    for (path, (_, definitions)) in view_rows {
        for (name, definition) in definitions {
            let mut child = path.clone();
            child.push(name.clone());
            put(child, RelationKind::View, definition.identity)?;
        }
    }
    Ok(CatalogOwnership {
        namespaces,
        relations,
    })
}
