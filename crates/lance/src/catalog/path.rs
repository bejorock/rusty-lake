//! The catalog uses component paths. These synthetic DataFusion names are
//! only an adapter for its fixed catalog/schema/table interface.
use datafusion::{
    common::{Result, TableReference},
    sql::sqlparser::{
        ast::{Ident, ObjectName},
        dialect::GenericDialect,
        parser::Parser,
    },
};

pub const ROOT_CATALOG: &str = "__erica_root";
pub const ROOT_SCHEMA: &str = "__root";
pub(super) const ENCODED_SCHEMA: &str = "__erica_ns_";
pub type ObjectPath = Vec<String>;

fn validate_path_length(path: &[String]) -> Result<()> {
    if path.is_empty() || path.join(".").len() > 1024 {
        return Err(crate::invalid(
            "Expected a nonempty catalog path of at most 1024 bytes",
        ));
    }
    Ok(())
}

fn validate_namespace_components(path: &[String]) -> Result<()> {
    path.iter()
        .try_for_each(|part| super::validate_schema(part))
}

pub(super) fn validate_namespace_path(path: &[String]) -> Result<()> {
    validate_path_length(path)?;
    validate_namespace_components(path)
}

/// A table or view is not a SQL schema. Namespace reservations protect the
/// planner's catalog slots, not the name in the final relation slot.
pub fn validate_path(path: &[String]) -> Result<()> {
    validate_path_length(path)?;
    let (name, namespace) = path.split_last().expect("nonempty object path");
    validate_namespace_components(namespace)?;
    super::validate_name(name)
}

fn identifier_parts(name: &ObjectName) -> Result<ObjectPath> {
    let mut path = Vec::new();
    for part in &name.0 {
        let ident = part
            .as_ident()
            .ok_or_else(|| crate::invalid("Expected an identifier"))?;
        if ident.quote_style.is_some() {
            path.push(ident.value.clone());
        } else {
            path.push(ident.value.to_ascii_lowercase());
        }
    }
    Ok(path)
}

/// DDL declares actual namespace components, never synthetic metadata names.
pub fn namespace_path(name: &ObjectName) -> Result<ObjectPath> {
    let path = identifier_parts(name)?;
    validate_namespace_path(&path)?;
    Ok(path)
}

pub fn object_path(name: &ObjectName) -> Result<ObjectPath> {
    let mut path = identifier_parts(name)?;
    // Accept the SQL metadata projection as well as native multipart names.
    if let [catalog, schema, table] = path.as_slice() {
        path = resolved_path(catalog, schema, table);
    }
    validate_path(&path)?;
    Ok(path)
}

pub fn parse_path(name: &str) -> Result<ObjectPath> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let mut parser = Parser::new(&GenericDialect {})
        .try_with_sql(name)
        .map_err(crate::external)?;
    let name = parser.parse_object_name(false).map_err(crate::external)?;
    if parser.peek_token().token != Token::EOF {
        return Err(crate::invalid("Expected one catalog path"));
    }
    object_path(&name)
}

pub fn sql_namespace(path: &[String]) -> (&str, String) {
    match path {
        [] => (ROOT_CATALOG, ROOT_SCHEMA.into()),
        [namespace] => (ROOT_CATALOG, namespace.clone()),
        [catalog, schemas @ ..] => (catalog, schemas.join(".")),
    }
}

/// DataFusion's protobuf column qualifiers use display strings, not a
/// structured reference. A dotted schema cannot round-trip through them.
/// Keep the public metadata spelling readable but use a wire-safe internal one.
pub fn planning_namespace(path: &[String]) -> (&str, String) {
    let (catalog, schema) = sql_namespace(path);
    if path.len() < 3 {
        return (catalog, schema);
    }
    use std::fmt::Write;
    let mut encoded = ENCODED_SCHEMA.to_owned();
    for byte in schema.bytes() {
        write!(&mut encoded, "{byte:02x}").expect("string write");
    }
    (catalog, encoded)
}

pub fn table_reference(path: &[String]) -> TableReference {
    let (name, namespace) = path.split_last().expect("nonempty object path");
    let (catalog, schema) = planning_namespace(namespace);
    TableReference::full(catalog.to_owned(), schema, name.clone())
}

pub fn display_schema(schema: &str) -> String {
    let decoded = schema.strip_prefix(ENCODED_SCHEMA).and_then(|hex| {
        if !hex.is_ascii() || hex.len() % 2 != 0 {
            return None;
        }
        let bytes: Option<Vec<_>> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok())
            .collect();
        String::from_utf8(bytes?)
            .ok()
            .filter(|path| path.contains('.'))
    });
    decoded.unwrap_or_else(|| schema.to_owned())
}

pub fn resolved_path(catalog: &str, schema: &str, table: &str) -> ObjectPath {
    let mut path = if catalog == ROOT_CATALOG {
        if schema == ROOT_SCHEMA {
            vec![]
        } else {
            vec![schema.to_owned()]
        }
    } else {
        std::iter::once(catalog.to_owned())
            .chain(display_schema(schema).split('.').map(str::to_owned))
            .collect()
    };
    path.push(table.to_owned());
    path
}

pub fn quoted_path(path: &[String]) -> String {
    path.iter()
        .map(|part| Ident::with_quote('"', part).to_string())
        .collect::<Vec<_>>()
        .join(".")
}

/// Legacy embedded contexts can explicitly configure different defaults.
pub(crate) fn search_defaults(ctx: &datafusion::prelude::SessionContext) -> (String, String) {
    let state = ctx.state();
    let config = &state.config_options().catalog;
    if config.default_catalog == "datafusion" && config.default_schema == "public" {
        return (super::DATABASE.into(), super::DEFAULT_SCHEMA.into());
    }
    (
        config.default_catalog.clone(),
        config.default_schema.clone(),
    )
}

pub(crate) fn search_path(name: &str, defaults: &(String, String)) -> Result<ObjectPath> {
    let path = parse_path(name)?;
    if defaults.0 != ROOT_CATALOG && path.len() < 3 {
        let mut absolute = vec![defaults.0.clone()];
        if path.len() == 1 {
            absolute.push(defaults.1.clone());
        }
        absolute.extend(path);
        Ok(absolute)
    } else {
        Ok(path)
    }
}

pub(crate) fn search_registration_key(name: &str) -> String {
    parse_path(name)
        .map(|path| quoted_path(&path))
        .unwrap_or_else(|_| name.to_owned())
}

/// Compact reversible encoding in the existing three-column recovery ledger.
/// Ordinary old database/schema/table keys retain exactly the same bytes.
pub fn ledger_key(path: &[String]) -> [String; 3] {
    let (object, namespace) = path.split_last().expect("nonempty object path");
    let (catalog, schema) = sql_namespace(namespace);
    [catalog.to_owned(), schema, object.clone()]
}
