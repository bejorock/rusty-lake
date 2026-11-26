//! Admission of catalog mutations against the pinned manifest. Absence or
//! existence in the manifest is never recovery evidence; only the validated
//! rows and keep set produced here are published.
use crate::{external, invalid, storage_options, WriteIntent, WriteKind};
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

use super::views::{self, ViewDefinition};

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
    DropNamespace {
        path: Vec<String>,
        if_exists: bool,
        database: bool,
    },
    CreateTable {
        path: Vec<String>,
        if_not_exists: bool,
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

/// Validate against the pinned manifest before admitting effects. Returns the
/// rows to retain and new entries; absence/existence is never recovery evidence.
pub(super) async fn change_rows(intent: &WriteIntent, change: &CatalogChange) -> Result<Changes> {
    if intent.kind != WriteKind::Catalog {
        return Err(invalid("Expected catalog write intent"));
    }
    let ds = DatasetBuilder::from_uri(&intent.uri)
        .with_version(intent.read_version)
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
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
    let mut updates = BTreeMap::new();
    let mut root_update = None;
    let (path, create, if_exists, namespace, database, view) = match change {
        CatalogChange::CreateNamespace {
            path,
            if_not_exists,
            database,
        } => (path, true, *if_not_exists, true, *database, false),
        CatalogChange::DropNamespace {
            path,
            if_exists,
            database,
        } => (path, false, *if_exists, true, *database, false),
        CatalogChange::CreateTable {
            path,
            if_not_exists,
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
                None,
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
