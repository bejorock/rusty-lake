//! Schema-only DDL: parse/validate, then translate to one V2 manifest transaction.
use datafusion::{
    arrow::record_batch::{RecordBatchIterator, RecordBatchReader},
    logical_expr::{DdlStatement, LogicalPlan},
    prelude::SessionContext,
    sql::{
        parser::{DFParser, Statement},
        sqlparser::ast::{CreateView, ObjectType, Statement as Ast},
    },
};
use lance::{LanceCatalog, WriteOptions};
use std::{collections::HashMap, sync::Arc};
use tonic::Status;

use super::{internal, invalid, unsupported};

pub fn target(
    table: &str,
    catalog: Option<&str>,
    schema: Option<&str>,
) -> Result<lance::ObjectPath, Status> {
    let path = match (catalog, schema) {
        (None, None) => vec![table.into()],
        (None, Some(ns)) => vec![ns.into(), table.into()],
        (Some(catalog), Some(schema)) => lance::resolved_path(catalog, schema, table),
        (Some(_), None) => {
            return Err(invalid(
                "Catalog metadata needs a schema for ingest or table resolution",
            ))
        }
    };
    lance::validate_path(&path).map_err(invalid)?;
    Ok(path)
}

pub fn write_options(options: &HashMap<String, String>) -> Result<WriteOptions, Status> {
    let mut result = WriteOptions::default();
    for (key, value) in options {
        let slot = match key.as_str() {
            "max_rows_per_file" => &mut result.max_rows_per_file,
            "max_bytes_per_file" => &mut result.max_bytes_per_file,
            _ => {
                return Err(Status::invalid_argument(format!(
                    "Unknown ingest option: {key}"
                )))
            }
        };
        *slot = Some(
            value
                .parse::<usize>()
                .ok()
                .filter(|v| *v > 0)
                .ok_or_else(|| {
                    Status::invalid_argument(format!("{key} must be a positive integer"))
                })?,
        );
    }
    Ok(result)
}

/// Parse and plan, but never execute DataFusion's in-memory DDL implementation.
/// Only schema-only CREATE TABLE and DROP TABLE are accepted. Compare parsed
/// ASTs to a narrow supported shape so unsupported modifiers are not ignored.
pub enum DdlPlan {
    Logical(Box<LogicalPlan>),
    Database {
        name: String,
        create: bool,
        if_exists: bool,
    },
    Catalog(lance::CatalogChange),
}

/// Route by syntax only; definition/dependency resolution happens under the
/// exclusive namespace gate, not while choosing a destination lane.
pub fn is_catalog_ddl(sql: &str) -> bool {
    if super::namespace::is_namespace_ddl(sql) {
        return true;
    }
    let Ok(statements) = DFParser::parse_sql(sql) else {
        return false;
    };
    matches!(statements.front(), Some(Statement::Statement(ast)) if matches!(ast.as_ref(),
        Ast::CreateDatabase { .. } | Ast::CreateSchema { .. } | Ast::CreateTable(_) |
        Ast::CreateView(_) | Ast::Drop { object_type: datafusion::sql::sqlparser::ast::ObjectType::Table |
            datafusion::sql::sqlparser::ast::ObjectType::Schema |
            datafusion::sql::sqlparser::ast::ObjectType::Database |
            datafusion::sql::sqlparser::ast::ObjectType::View, .. }))
}

pub(crate) fn is_create_table(sql: &str) -> bool {
    DFParser::parse_sql(sql).is_ok_and(|statements| {
        matches!(statements.front(), Some(Statement::Statement(ast)) if matches!(ast.as_ref(), Ast::CreateTable(_)))
    })
}

/// Extract only plain CREATE VIEW, without opening a catalog. Reuse this
/// syntax and path binding when classifying a persisted journal entry.
pub(crate) fn create_view_statement(
    sql: &str,
) -> Result<Option<(lance::ViewPath, String)>, Status> {
    let Ok(statements) = DFParser::parse_sql(sql) else {
        return Ok(None);
    };
    let Some(Statement::Statement(ast)) = statements.front() else {
        return Ok(None);
    };
    let Ast::CreateView(view) = ast.as_ref() else {
        return Ok(None);
    };
    if statements.len() != 1 {
        return Err(invalid("Exactly one statement is required"));
    }
    plain_view(view).map(Some)
}

fn plain_view(view: &CreateView) -> Result<(lance::ViewPath, String), Status> {
    let query = view.query.to_string();
    let expected =
        DFParser::parse_sql(&format!("CREATE VIEW {} AS {query}", view.name)).map_err(invalid)?;
    if !matches!(expected.front(), Some(Statement::Statement(ast))
        if matches!(ast.as_ref(), Ast::CreateView(plain) if plain == view))
    {
        return Err(unsupported());
    }
    Ok((view_path(&view.name)?, query))
}

/// Extract a single unmodified DROP TABLE or DROP VIEW inside an existing
/// namespace. Admission and journal evidence use the same resolved path.
pub(crate) fn drop_relation_statement(
    sql: &str,
    allowed: impl FnOnce(lance::RelationKind) -> bool,
) -> Result<Option<(lance::RelationKind, lance::ObjectPath, bool)>, Status> {
    use lance::RelationKind;
    let Ok(statements) = DFParser::parse_sql(sql) else {
        return Ok(None);
    };
    let Some(statement @ Statement::Statement(ast)) = statements.front() else {
        return Ok(None);
    };
    let Ast::Drop {
        object_type,
        names,
        if_exists,
        ..
    } = ast.as_ref()
    else {
        return Ok(None);
    };
    let (kind, keyword, noun) = match object_type {
        ObjectType::Table => (RelationKind::Table, "TABLE", "table"),
        ObjectType::View => (RelationKind::View, "VIEW", "view"),
        _ => return Ok(None),
    };
    if !allowed(kind) {
        return Ok(None);
    }
    if statements.len() != 1 {
        return Err(invalid("Exactly one statement is required"));
    }
    let plain = || {
        Status::unimplemented(format!(
            "Only plain DROP {keyword} of one {noun} is supported"
        ))
    };
    let [name] = names.as_slice() else {
        return Err(plain());
    };
    let conditional = if *if_exists { "IF EXISTS " } else { "" };
    let expected =
        DFParser::parse_sql(&format!("DROP {keyword} {conditional}{name}")).map_err(invalid)?;
    if expected.front() != Some(statement) {
        return Err(plain());
    }
    let path = lance::object_path(name).map_err(invalid)?;
    if path.len() < 2 {
        return Err(invalid(format!(
            "DROP {keyword} requires a {noun} inside a namespace"
        )));
    }
    Ok(Some((kind, path, *if_exists)))
}

/// Plan only schema-only creation without ever registering or resolving tables.
pub(crate) async fn scoped_create_table(
    catalog: &Arc<LanceCatalog>,
    sql: &str,
) -> Result<(lance::CatalogChange, Box<dyn RecordBatchReader + Send>), Status> {
    if !is_create_table(sql) {
        return Err(unsupported());
    }
    let ctx = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new()
            .with_default_catalog_and_schema(lance::ROOT_CATALOG, lance::ROOT_SCHEMA)
            .with_create_default_catalog_and_schema(false),
    );
    let (change, reader) = catalog_change_in(catalog, sql, Some(&ctx)).await?;
    match (change, reader) {
        (change @ lance::CatalogChange::CreateTable { .. }, Some(reader)) => Ok((change, reader)),
        _ => Err(unsupported()),
    }
}

pub async fn ddl_plan(catalog: &Arc<LanceCatalog>, sql: &str) -> Result<DdlPlan, Status> {
    ddl_plan_in(catalog, sql, None).await
}

async fn ddl_plan_in(
    catalog: &Arc<LanceCatalog>,
    sql: &str,
    scoped: Option<&SessionContext>,
) -> Result<DdlPlan, Status> {
    if let Some(change) = super::namespace::parse(sql)? {
        return Ok(DdlPlan::Catalog(change));
    }
    let mut statements = DFParser::parse_sql(sql).map_err(invalid)?;
    if statements.len() != 1 {
        return Err(Status::invalid_argument(
            "Exactly one statement is required",
        ));
    }
    let mut statement = statements.pop_front().unwrap();
    let Statement::Statement(ast) = &statement else {
        return Err(unsupported());
    };
    if let Ast::CreateView(view) = ast.as_ref() {
        let (path, query) = plain_view(view)?;
        let definition = if let Some(ctx) = scoped {
            crate::catalog::views::definition_in(ctx, &path, &query).await?
        } else {
            crate::catalog::views::definition(catalog, &path, &query).await?
        };
        return Ok(DdlPlan::Catalog(lance::CatalogChange::CreateView {
            path,
            definition,
        }));
    }
    let supported = match ast.as_ref() {
        Ast::CreateDatabase {
            db_name,
            if_not_exists,
            ..
        } => format!(
            "CREATE DATABASE {}{}",
            if *if_not_exists { "IF NOT EXISTS " } else { "" },
            db_name
        ),
        Ast::CreateTable(create) if create.query.is_none() && !create.columns.is_empty() => {
            format!(
                "CREATE TABLE {}{} ({})",
                if create.if_not_exists {
                    "IF NOT EXISTS "
                } else {
                    ""
                },
                create.name,
                create
                    .columns
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
        Ast::CreateSchema {
            schema_name: datafusion::sql::sqlparser::ast::SchemaName::Simple(name),
            if_not_exists,
            ..
        } => {
            format!(
                "CREATE SCHEMA {}{}",
                if *if_not_exists { "IF NOT EXISTS " } else { "" },
                name
            )
        }
        Ast::Drop {
            object_type,
            if_exists,
            names,
            ..
        } if matches!(
            object_type.to_string().as_str(),
            "TABLE" | "SCHEMA" | "DATABASE" | "VIEW"
        ) && names.len() == 1 =>
        {
            format!(
                "DROP {} {}{}",
                object_type,
                if *if_exists { "IF EXISTS " } else { "" },
                names[0]
            )
        }
        _ => return Err(unsupported()),
    };
    let expected = DFParser::parse_sql(&supported).map_err(invalid)?;
    if expected.front() != Some(&statement) {
        return Err(unsupported());
    }
    if let Ast::Drop {
        object_type: datafusion::sql::sqlparser::ast::ObjectType::View,
        names,
        if_exists,
        ..
    } = ast.as_ref()
    {
        return Ok(DdlPlan::Catalog(lance::CatalogChange::DropView {
            path: view_path(&names[0])?,
            if_exists: *if_exists,
        }));
    }
    // DataFusion 54 has no DROP DATABASE logical plan. Retain the typed,
    // parser-validated operation rather than inventing an execution node.
    let database = match ast.as_ref() {
        Ast::CreateDatabase {
            db_name,
            if_not_exists,
            ..
        } => Some((db_name, true, *if_not_exists)),
        Ast::Drop {
            object_type,
            names,
            if_exists,
            ..
        } if object_type.to_string() == "DATABASE" => Some((&names[0], false, *if_exists)),
        _ => None,
    };
    if let Some((name, create, if_exists)) = database {
        let [part] = name.0.as_slice() else {
            return Err(invalid("Use an unqualified database name"));
        };
        let ident = part
            .as_ident()
            .ok_or_else(|| invalid("Invalid database name"))?;
        let name = if ident.quote_style.is_some() {
            ident.value.clone()
        } else {
            ident.value.to_lowercase()
        };
        lance::validate_schema(&name).map_err(invalid)?;
        return Ok(DdlPlan::Database {
            name,
            create,
            if_exists,
        });
    }
    if let Statement::Statement(ast) = &mut statement {
        let table = match ast.as_mut() {
            Ast::CreateTable(c) => Some(&mut c.name),
            Ast::Drop {
                object_type: datafusion::sql::sqlparser::ast::ObjectType::Table,
                names,
                ..
            } => Some(&mut names[0]),
            _ => None,
        };
        if let Some(table) = table {
            *table = crate::catalog::names::projected(&lance::object_path(table).map_err(invalid)?);
        }
    }
    let unscoped;
    let ctx = if let Some(ctx) = scoped {
        ctx
    } else {
        unscoped = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new()
                .with_default_catalog_and_schema(lance::ROOT_CATALOG, lance::ROOT_SCHEMA)
                .with_create_default_catalog_and_schema(false),
        );
        catalog.register(&unscoped).await.map_err(internal)?;
        &unscoped
    };
    let plan = ctx
        .state()
        .statement_to_plan(statement)
        .await
        .map_err(invalid)?;
    match &plan {
        LogicalPlan::Ddl(DdlStatement::CreateCatalogSchema(create)) => {
            schema_target(&create.schema_name)?;
        }
        LogicalPlan::Ddl(DdlStatement::DropCatalogSchema(drop)) => {
            schema_target(&drop.name.to_string())?;
            if drop.cascade {
                return Err(unsupported());
            }
        }
        LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(create)) => {
            target(
                create.name.table(),
                create.name.catalog(),
                create.name.schema(),
            )?;
            if !create.constraints.is_empty()
                || !create.column_defaults.is_empty()
                || create.temporary
                || create.or_replace
            {
                return Err(unsupported());
            }
        }
        LogicalPlan::Ddl(DdlStatement::DropTable(drop)) => {
            target(drop.name.table(), drop.name.catalog(), drop.name.schema())?;
        }
        _ => return Err(unsupported()),
    }
    Ok(DdlPlan::Logical(Box::new(plan)))
}

/// Translate validated SQL DDL to one official V2 manifest transaction.
pub async fn catalog_change(
    catalog: &Arc<LanceCatalog>,
    sql: &str,
) -> Result<
    (
        lance::CatalogChange,
        Option<Box<dyn datafusion::arrow::record_batch::RecordBatchReader + Send>>,
    ),
    Status,
> {
    catalog_change_in(catalog, sql, None).await
}

pub(crate) type CatalogUpdate = (
    lance::CatalogChange,
    Option<Box<dyn datafusion::arrow::record_batch::RecordBatchReader + Send>>,
);

pub(crate) async fn catalog_change_in(
    catalog: &Arc<LanceCatalog>,
    sql: &str,
    ctx: Option<&SessionContext>,
) -> Result<CatalogUpdate, Status> {
    use lance::CatalogChange as C;
    let (change, reader) = match ddl_plan_in(catalog, sql, ctx).await? {
        DdlPlan::Catalog(change) => (change, None),
        DdlPlan::Database {
            name,
            create,
            if_exists,
        } => (
            if create {
                C::CreateNamespace {
                    path: vec![name],
                    if_not_exists: if_exists,
                    database: true,
                }
            } else {
                C::DropNamespace {
                    path: vec![name],
                    if_exists,
                    database: true,
                }
            },
            None,
        ),
        DdlPlan::Logical(plan) => match *plan {
            LogicalPlan::Ddl(DdlStatement::CreateCatalogSchema(c)) => {
                let (db, schema) = schema_target(&c.schema_name)?;
                (
                    C::CreateNamespace {
                        path: vec![db, schema],
                        if_not_exists: c.if_not_exists,
                        database: false,
                    },
                    None,
                )
            }
            LogicalPlan::Ddl(DdlStatement::DropCatalogSchema(c)) => {
                let (db, schema) = schema_target(&c.name.to_string())?;
                (
                    C::DropNamespace {
                        path: vec![db, schema],
                        if_exists: c.if_exists,
                        database: false,
                    },
                    None,
                )
            }
            LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(c)) => {
                let path = target(c.name.table(), c.name.catalog(), c.name.schema())?;
                let schema = Arc::new(c.input.schema().as_arrow().clone());
                let reader: Box<dyn datafusion::arrow::record_batch::RecordBatchReader + Send> =
                    Box::new(RecordBatchIterator::new(std::iter::empty(), schema));
                (
                    C::CreateTable {
                        path,
                        if_not_exists: c.if_not_exists,
                    },
                    Some(reader),
                )
            }
            LogicalPlan::Ddl(DdlStatement::DropTable(c)) => (
                C::DropTable {
                    path: target(c.name.table(), c.name.catalog(), c.name.schema())?,
                    if_exists: c.if_exists,
                },
                None,
            ),
            _ => return Err(unsupported()),
        },
    };
    Ok((change, reader))
}

#[cfg(test)]
pub async fn update(catalog: &Arc<LanceCatalog>, sql: &str) -> Result<i64, Status> {
    let (change, reader) = catalog_change(catalog, sql).await?;
    let intent = lance::prepare_catalog_write(catalog.root())
        .await
        .map_err(internal)?;
    lance::validate_catalog_change(&intent, &change)
        .await
        .map_err(invalid)?;
    lance::publish_catalog_change(&intent, &change, reader, WriteOptions::default())
        .await
        .map_err(internal)?;
    Ok(0)
}

fn view_path(
    name: &datafusion::sql::sqlparser::ast::ObjectName,
) -> Result<lance::ViewPath, Status> {
    lance::object_path(name).map_err(invalid)
}

fn schema_target(name: &str) -> Result<(String, String), Status> {
    let parts: Vec<_> = name.split('.').collect();
    let (database, schema) = match parts.as_slice() {
        [schema] => (lance::DATABASE, *schema),
        [database, schema] => (*database, *schema),
        _ => return Err(Status::invalid_argument("Use SCHEMA name or database.name")),
    };
    lance::validate_schema(database).map_err(invalid)?;
    lance::validate_schema(schema).map_err(invalid)?;
    Ok((database.to_owned(), schema.to_owned()))
}
