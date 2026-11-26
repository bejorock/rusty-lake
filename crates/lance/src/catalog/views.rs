//! Erica SQL views are a namespaced property on a V2 schema namespace row.
//! Lance's object types, table locations and Arrow manifest schema stay unchanged.
use crate::{external, invalid, storage_options};
use datafusion::{
    arrow::array::{Array, StringArray},
    common::Result,
};
use lance_sdk::dataset::builder::DatasetBuilder;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const PROPERTY: &str = "erica.sql_views.v1";
pub type ViewPath = [String; 3];

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ViewDefinition {
    pub query: String,
    pub dependencies: BTreeSet<ViewPath>,
}

pub(super) type Views = BTreeMap<String, ViewDefinition>;

fn properties(raw: Option<&str>) -> Result<BTreeMap<String, String>> {
    raw.map(serde_json::from_str)
        .transpose()
        .map_err(external)
        .map(Option::unwrap_or_default)
}

pub(super) fn decode(raw: Option<&str>) -> Result<Views> {
    let properties = properties(raw)?;
    if properties
        .keys()
        .any(|key| key.starts_with("erica.sql_views.") && key != PROPERTY)
    {
        return Err(invalid("Unsupported SQL view catalog property version"));
    }
    properties
        .get(PROPERTY)
        .map(|text| serde_json::from_str(text))
        .transpose()
        .map_err(external)
        .map(Option::unwrap_or_default)
}

pub(super) fn encode(raw: Option<&str>, views: &Views) -> Result<Option<String>> {
    let mut properties = properties(raw)?;
    if views.is_empty() {
        properties.remove(PROPERTY);
    } else {
        properties.insert(
            PROPERTY.to_owned(),
            serde_json::to_string(views).map_err(external)?,
        );
    }
    if properties.is_empty() {
        Ok(None)
    } else {
        serde_json::to_string(&properties)
            .map(Some)
            .map_err(external)
    }
}

pub(super) fn schema_path(id: &str) -> Option<(&str, &str)> {
    let (db, schema) = id.split_once('$')?;
    (!schema.contains('$')).then_some((db, schema))
}

pub(super) fn text(array: &StringArray, row: usize) -> Option<&str> {
    (!array.is_null(row)).then(|| array.value(row))
}

pub async fn view_definitions(root: &str) -> Result<BTreeMap<ViewPath, ViewDefinition>> {
    let ds = DatasetBuilder::from_uri(format!("{}/__manifest", root.trim_end_matches('/')))
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
    let mut scan = ds.scan();
    scan.project(&["object_id", "object_type", "metadata"])
        .map_err(external)?;
    let mut stream = scan.try_into_stream().await.map_err(external)?;
    use futures::TryStreamExt;
    let mut result = BTreeMap::new();
    while let Some(batch) = stream.try_next().await.map_err(external)? {
        let column = |name| {
            batch
                .column_by_name(name)
                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| invalid("Unsupported catalog view columns"))
        };
        let ids = column("object_id")?;
        let kinds = column("object_type")?;
        let metadata = column("metadata")?;
        for row in 0..batch.num_rows() {
            if kinds.value(row) != "namespace" {
                continue;
            }
            let Some((db, schema)) = schema_path(ids.value(row)) else {
                continue;
            };
            for (name, definition) in decode(text(metadata, row))? {
                for component in [db, schema, &name] {
                    super::validate_schema(component)?;
                }
                let path = [db.to_owned(), schema.to_owned(), name];
                if result.insert(path, definition).is_some() {
                    return Err(invalid("Duplicate catalog view"));
                }
            }
        }
    }
    Ok(result)
}
