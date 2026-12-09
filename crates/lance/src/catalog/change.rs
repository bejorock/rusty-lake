//! Admission of catalog mutations against the pinned manifest. Absence or
//! existence in the manifest is never recovery evidence; only the validated
//! rows and keep set produced here are published.
use crate::{external, invalid, recovery::ScopedCatalogOperation, WriteIntent, WriteKind};
use datafusion::{
    arrow::{
        array::{Array, StringArray},
        compute::concat_batches,
        record_batch::RecordBatch,
    },
    common::Result,
};
use lance_sdk::dataset::builder::DatasetBuilder;
use std::{collections::BTreeMap, sync::Arc};

use super::{
    ownership,
    views::{self, ViewDefinition},
    NamespaceIdentity, NamespaceOwner,
};

type Changes = (
    RecordBatch,
    Vec<[Option<String>; 4]>,
    Vec<u32>,
    bool,
    BTreeMap<usize, Option<String>>,
    Option<Option<String>>,
);

#[derive(Debug, Clone)]
pub enum CatalogChange {
    CreateNamespace {
        path: Vec<String>,
        if_not_exists: bool,
        database: bool,
    },
    /// Create with identity already bound by the controller.
    CreateOwnedNamespace {
        path: Vec<String>,
        if_not_exists: bool,
        identity: NamespaceIdentity,
    },
    /// Explicit adoption of a legacy namespace, or transfer of an owned one.
    SetNamespaceOwner {
        path: Vec<String>,
        expected: Option<NamespaceIdentity>,
        identity: NamespaceIdentity,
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
    CreateOwnedTable {
        path: Vec<String>,
        if_not_exists: bool,
        identity: NamespaceIdentity,
    },
    SetRelationOwner {
        path: Vec<String>,
        kind: ownership::RelationKind,
        expected: Option<NamespaceIdentity>,
        identity: NamespaceIdentity,
    },
    DropTable {
        path: Vec<String>,
        if_exists: bool,
    },
    /// Publish a definition already validated by the SQL planner. Low-level
    /// callers must supply the complete resolved base-table dependency set;
    /// the catalog verifies existence but does not interpret SQL.
    CreateView {
        path: Vec<String>,
        definition: ViewDefinition,
    },
    DropView {
        path: Vec<String>,
        if_exists: bool,
    },
}

impl CatalogChange {
    pub(super) fn scoped_view_path(&self) -> Option<&[String]> {
        match self {
            Self::CreateView { path, definition }
                if path.len() > 1
                    && definition.root_resolution
                    && definition.identity.is_some() =>
            {
                Some(path)
            }
            _ => None,
        }
    }

    pub(super) fn scoped_owned_change(
        &self,
        expected: NamespaceIdentity,
    ) -> Option<(ScopedCatalogOperation, &[String])> {
        let transfer = match self {
            Self::SetRelationOwner {
                path,
                kind,
                expected: Some(old),
                identity,
            } if path.len() > 1 => Some((path, (*kind).into(), old, identity)),
            Self::SetNamespaceOwner {
                path,
                expected: Some(old),
                identity,
            } if !path.is_empty() => Some((path, crate::OwnedObjectKind::Namespace, old, identity)),
            _ => None,
        };
        if let Some((path, kind, old, identity)) = transfer {
            if let NamespaceOwner::User(recipient) = identity.owner {
                if *old == expected
                    && identity.id == expected.id
                    && !recipient.is_nil()
                    && identity.owner != expected.owner
                {
                    return Some((
                        ScopedCatalogOperation::OwnerTransfer {
                            kind,
                            original: expected,
                            recipient,
                        },
                        path,
                    ));
                }
            }
            return None;
        }
        match self {
            Self::DropView {
                path,
                if_exists: false,
            } if path.len() > 1 => Some((ScopedCatalogOperation::ViewDrop(expected), path)),
            Self::DropTable {
                path,
                if_exists: false,
            } if path.len() > 1 => Some((ScopedCatalogOperation::TableDrop(expected), path)),
            Self::DropNamespace {
                path,
                if_exists: false,
                database: false,
            } if !path.is_empty() => Some((ScopedCatalogOperation::NamespaceDrop(expected), path)),
            _ => None,
        }
    }
}

/// Validate against the pinned manifest before admitting effects. Returns the
/// rows to retain and new entries; absence/existence is never recovery evidence.
pub(super) async fn change_rows(
    intent: &WriteIntent,
    change: &CatalogChange,
    storage: Option<&super::options::ScopedStorage>,
    expected_owner: Option<NamespaceIdentity>,
) -> Result<Changes> {
    let scoped = storage.is_some();
    match (scoped, change, expected_owner) {
        (true, _, Some(expected)) if change.scoped_owned_change(expected).is_some() => {}
        (
            true,
            CatalogChange::DropView { .. }
            | CatalogChange::DropTable { .. }
            | CatalogChange::DropNamespace { .. }
            | CatalogChange::SetRelationOwner { .. }
            | CatalogChange::SetNamespaceOwner { .. },
            _,
        )
        | (_, _, Some(_)) => {
            return Err(invalid(
                "Expected a supported scoped change to an owned object",
            ))
        }
        _ => {}
    }
    if intent.kind != WriteKind::Catalog {
        return Err(invalid("Expected catalog write intent"));
    }
    let builder = DatasetBuilder::from_uri(&intent.uri).with_version(intent.read_version);
    let builder = match storage {
        Some(storage) => storage.configure(builder),
        None => builder.with_storage_options(crate::storage_options()),
    };
    let ds = builder.load().await.map_err(external)?;
    if scoped
        && (!ds.manifest().base_paths.is_empty()
            || crate::recovery::creation_transaction(&ds).await? != intent.creation_transaction)
    {
        return Err(invalid("Scoped catalog manifest changed"));
    }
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
    let metadata = batch
        .column_by_name("metadata")
        .and_then(|a| a.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| invalid("Unsupported catalog metadata"))?;
    let mut view_rows = BTreeMap::new();
    for row in 0..ids.len() {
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
    if let CatalogChange::SetNamespaceOwner {
        path,
        expected,
        identity,
    } = change
    {
        super::path::validate_namespace_path(path)?;
        let existing = ownership::identities(&batch, &view_rows)?;
        if existing.namespaces.get(path) != Some(expected)
            || expected.is_some_and(|previous| previous.id != identity.id)
            || identity_used(&existing, identity.id, Some(path))
        {
            return Err(invalid("Namespace missing or identity changed"));
        }
        let id = path.join("$");
        let row = (0..ids.len())
            .find(|&i| ids.value(i) == id && kinds.value(i) == "namespace")
            .ok_or_else(|| invalid("Namespace does not exist"))?;
        if ids.len() > u32::MAX as usize {
            return Err(invalid("Catalog too large"));
        }
        let value = ownership::write(views::text(metadata, row), *identity)?;
        let keep = (0..ids.len()).map(|i| i as u32).collect();
        return Ok((
            batch,
            vec![],
            keep,
            false,
            BTreeMap::from([(row, Some(value))]),
            None,
        ));
    }
    let mut updates = BTreeMap::new();
    let mut root_update = None;
    use ownership::RelationKind;
    if let CatalogChange::SetRelationOwner {
        path,
        kind,
        expected,
        identity,
    } = change
    {
        super::validate_path(path)?;
        if expected.is_some_and(|old| old.id != identity.id) || ids.len() > u32::MAX as usize {
            return Err(invalid("Relation identity changed"));
        }
        let existing = ownership::identities(&batch, &view_rows)?;
        let old = existing.relations.get(path);
        if old != Some(&(*kind, *expected)) || identity_used(&existing, identity.id, Some(path)) {
            return Err(invalid("Relation does not exist or identity changed"));
        }
        match kind {
            RelationKind::Table => {
                let id = path.join("$");
                let row = (0..ids.len())
                    .find(|&i| ids.value(i) == id && kinds.value(i) == "table")
                    .ok_or_else(|| invalid("Table does not exist"))?;
                updates.insert(
                    row,
                    Some(ownership::write_table(
                        views::text(metadata, row),
                        *identity,
                    )?),
                );
            }
            RelationKind::View => {
                let (name, parent) = path.split_last().unwrap();
                let (row, definitions) =
                    view_rows.get_mut(parent).expect("validated view namespace");
                definitions
                    .get_mut(name)
                    .expect("validated view definition")
                    .identity = Some(*identity);
                if let Some(row) = *row {
                    updates.insert(row, views::encode(views::text(metadata, row), definitions)?);
                } else {
                    root_update = Some(views::encode_views(definitions)?);
                }
            }
        }
        let keep = (0..ids.len()).map(|i| i as u32).collect();
        return Ok((batch, vec![], keep, false, updates, root_update));
    }
    let proposed = match change {
        CatalogChange::CreateOwnedTable { identity, .. }
        | CatalogChange::CreateOwnedNamespace { identity, .. } => Some(*identity),
        CatalogChange::CreateView { definition, .. } => definition.identity,
        _ => None,
    };
    if let Some(identity) = proposed {
        if identity_used(
            &ownership::identities(&batch, &view_rows)?,
            identity.id,
            None,
        ) {
            return Err(invalid("Duplicate protected resource identity"));
        }
    }
    let (path, create, if_exists, namespace, database, view) = match change {
        CatalogChange::CreateNamespace {
            path,
            if_not_exists,
            database,
        } => (path, true, *if_not_exists, true, *database, false),
        CatalogChange::CreateOwnedNamespace {
            path,
            if_not_exists,
            ..
        } => (path, true, *if_not_exists, true, false, false),
        CatalogChange::SetNamespaceOwner { .. } | CatalogChange::SetRelationOwner { .. } => {
            unreachable!("handled above")
        }
        CatalogChange::DropNamespace {
            path,
            if_exists,
            database,
        } => (path, false, *if_exists, true, *database, false),
        CatalogChange::CreateTable {
            path,
            if_not_exists,
        }
        | CatalogChange::CreateOwnedTable {
            path,
            if_not_exists,
            ..
        } => (path, true, *if_not_exists, false, false, false),
        CatalogChange::DropTable { path, if_exists } => {
            (path, false, *if_exists, false, false, false)
        }
        CatalogChange::CreateView { path, .. } => (path, true, false, false, false, true),
        CatalogChange::DropView { path, if_exists } => {
            (path, false, *if_exists, false, false, true)
        }
    };
    if namespace {
        super::path::validate_namespace_path(path)?;
    } else {
        super::validate_path(path)?;
    }
    if database && path.len() != 1 {
        return Err(invalid("Invalid catalog path"));
    }
    if ids.len() > u32::MAX as usize {
        return Err(invalid("Catalog too large"));
    }
    let id = path.join("$");
    let existing = (0..ids.len()).find(|&i| ids.value(i) == id);
    let (name, parent) = path.split_last().unwrap();
    let existing_view = view_rows
        .get(parent)
        .is_some_and(|(_, definitions)| definitions.contains_key(name));
    if view {
        if existing.is_some() {
            return Err(invalid("Catalog name held by a table"));
        }
        if let Some((row, definitions)) = view_rows.get_mut(parent) {
            match change {
                CatalogChange::CreateView { definition, .. } => {
                    if existing_view {
                        return Err(invalid("View already exists"));
                    }
                    if definition.query.is_empty() || definition.query.len() > 65536 {
                        return Err(invalid("Invalid view query size"));
                    }
                    for dependency in &definition.dependencies {
                        super::validate_path(dependency)?;
                        let dep = dependency.join("$");
                        if !(0..ids.len()).any(|i| ids.value(i) == dep && kinds.value(i) == "table")
                        {
                            return Err(invalid("View dependency must be an existing base table"));
                        }
                    }
                    definitions.insert(name.clone(), definition.clone());
                }
                CatalogChange::DropView { .. } => {
                    if let Some(expected) = expected_owner {
                        if definitions.get(name).and_then(|view| view.identity) != Some(expected) {
                            return Err(invalid("Owned view identity changed"));
                        }
                    }
                    if definitions.remove(name).is_none() && !if_exists {
                        return Err(invalid("View does not exist"));
                    }
                }
                _ => unreachable!(),
            }
            if let Some(row) = *row {
                updates.insert(row, views::encode(views::text(metadata, row), definitions)?);
            } else {
                root_update = Some(views::encode_views(definitions)?);
            }
        } else if create || !if_exists {
            return Err(invalid("View namespace does not exist"));
        }
        let keep = (0..ids.len()).map(|i| i as u32).collect();
        return Ok((batch, vec![], keep, false, updates, root_update));
    }
    if existing_view {
        return Err(invalid("Catalog name held by a view"));
    }
    if let Some(i) = existing {
        if kinds.value(i) != if namespace { "namespace" } else { "table" } {
            return Err(invalid("Catalog name held by another object type"));
        }
    }
    if let Some(expected) = expected_owner {
        let row = existing.ok_or_else(|| invalid("Owned object identity changed"))?;
        let raw = views::text(metadata, row);
        let identity = if namespace {
            ownership::read_namespace(raw)?
        } else {
            ownership::read_table(raw)?
        };
        if identity != Some(expected) {
            return Err(invalid("Owned object identity changed"));
        }
    }
    if !create
        && !namespace
        && existing.is_some()
        && view_rows.values().any(|(_, definitions)| {
            definitions.values().any(|definition| {
                definition
                    .dependencies
                    .iter()
                    .any(|dep| dep.as_slice() == path)
            })
        })
    {
        return Err(invalid(
            "Table is referenced by a view; drop the view first",
        ));
    }
    if !create
        && namespace
        && view_rows
            .iter()
            .any(|(ns, (_, definitions))| ns.starts_with(path) && !definitions.is_empty())
    {
        return Err(invalid("Namespace contains views; drop the views first"));
    }
    let mut additions = Vec::new();
    let mut removed = Vec::new();
    let mut stage = false;
    if create {
        let new_metadata = match change {
            CatalogChange::CreateOwnedNamespace { identity, .. } => {
                Some(ownership::write(None, *identity)?)
            }
            CatalogChange::CreateOwnedTable { identity, .. } => {
                Some(ownership::write_table(None, *identity)?)
            }
            _ => None,
        };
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
                new_metadata,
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
    let keep = (0..ids.len())
        .filter(|i| !removed.contains(i))
        .map(|i| i as u32)
        .collect();
    Ok((batch, additions, keep, stage, updates, root_update))
}

fn identity_used(
    existing: &ownership::CatalogOwnership,
    id: uuid::Uuid,
    except: Option<&[String]>,
) -> bool {
    existing
        .namespaces
        .iter()
        .chain(
            existing
                .relations
                .iter()
                .map(|(path, (_, identity))| (path, identity)),
        )
        .any(|(path, identity)| {
            Some(path.as_slice()) != except && identity.is_some_and(|v| v.id == id)
        })
}
