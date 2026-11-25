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
use std::sync::Arc;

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
}

/// Validate against the pinned manifest before admitting effects. Returns the
/// rows to retain and new entries; absence/existence is never recovery evidence.
pub(super) async fn change_rows(
    intent: &WriteIntent,
    change: &CatalogChange,
) -> Result<(RecordBatch, Vec<[Option<String>; 4]>, Vec<u32>, bool)> {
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
    let (path, create, if_exists, namespace, database) = match change {
        CatalogChange::CreateNamespace {
            path,
            if_not_exists,
            database,
        } => (path, true, *if_not_exists, true, *database),
        CatalogChange::DropNamespace {
            path,
            if_exists,
            database,
        } => (path, false, *if_exists, true, *database),
        CatalogChange::CreateTable {
            path,
            if_not_exists,
        } => (path, true, *if_not_exists, false, false),
        CatalogChange::DropTable { path, if_exists } => (path, false, *if_exists, false, false),
    };
    for part in path {
        crate::catalog::validate_schema(part)?;
    }
    if path.is_empty()
        || (namespace && (path.len() > 2 || (database != (path.len() == 1))))
        || (!namespace && path.len() != 3)
    {
        return Err(invalid("Invalid catalog path"));
    }
    let id = path.join("$");
    let existing = (0..ids.len()).find(|&i| ids.value(i) == id);
    if let Some(i) = existing {
        if kinds.value(i) != if namespace { "namespace" } else { "table" } {
            return Err(invalid("Catalog name held by another object type"));
        }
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
        if (database && path[0] == crate::DATABASE)
            || (namespace && !database && path[1] == crate::DEFAULT_SCHEMA)
        {
            return Err(invalid("Default database/public schema cannot be dropped"));
        }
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
    if ids.len() > u32::MAX as usize {
        return Err(invalid("Catalog too large"));
    }
    let keep = (0..ids.len())
        .filter(|i| !removed.contains(i))
        .map(|i| i as u32)
        .collect();
    Ok((batch, additions, keep, stage))
}
