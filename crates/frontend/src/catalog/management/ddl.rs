//! Schema-only DDL: parse/validate, then translate to one V2 manifest transaction.
use datafusion::{
    arrow::record_batch::RecordBatchIterator,
    logical_expr::{DdlStatement, LogicalPlan},
    prelude::SessionContext,
    sql::{
        parser::{DFParser, Statement},
        sqlparser::ast::Statement as Ast,
    },
};
use lance::{LanceCatalog, WriteOptions};
use std::{collections::HashMap, sync::Arc};
use tonic::Status;

use super::{internal, invalid, unsupported};

pub fn target(table: &str, catalog: Option<&str>, schema: Option<&str>) -> Result<(), Status> {
    lance::validate_schema(catalog.unwrap_or(lance::DATABASE)).map_err(invalid)?;
    lance::validate_schema(schema.unwrap_or(lance::DEFAULT_SCHEMA)).map_err(invalid)?;
    if table.is_empty() || !table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(Status::invalid_argument(
            "Table names must contain only letters, digits, and underscores",
        ));
    }
    Ok(())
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
    View(lance::CatalogChange),
}

/// Route by syntax only; definition/dependency resolution happens under the
/// exclusive namespace gate, not while choosing a destination lane.
pub fn is_catalog_ddl(sql: &str) -> bool {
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

pub async fn ddl_plan(catalog: &Arc<LanceCatalog>, sql: &str) -> Result<DdlPlan, Status> {
    let mut statements = DFParser::parse_sql(sql).map_err(invalid)?;
    if statements.len() != 1 {
        return Err(Status::invalid_argument(
            "Exactly one statement is required",
        ));
    }
    let statement = statements.pop_front().unwrap();
    let Statement::Statement(ast) = &statement else {
        return Err(unsupported());
    };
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
        Ast::CreateView(view) => format!("CREATE VIEW {} AS {}", view.name, view.query),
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
    if let Ast::CreateView(view) = ast.as_ref() {
        let path = view_path(&view.name)?;
        let definition =
            crate::catalog::views::definition(catalog, &path, &view.query.to_string()).await?;
        return Ok(DdlPlan::View(lance::CatalogChange::CreateView {
            path: path.into(),
            definition,
        }));
    }
    if let Ast::Drop {
        object_type: datafusion::sql::sqlparser::ast::ObjectType::View,
        names,
        if_exists,
        ..
    } = ast.as_ref()
    {
        return Ok(DdlPlan::View(lance::CatalogChange::DropView {
            path: view_path(&names[0])?.into(),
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
    let ctx = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new()
            .with_default_catalog_and_schema(lance::DATABASE, lance::DEFAULT_SCHEMA),
    );
    catalog.register(&ctx).await.map_err(internal)?;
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
    use lance::CatalogChange as C;
    let (change, reader) = match ddl_plan(catalog, sql).await? {
        DdlPlan::View(change) => (change, None),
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
                let path = vec![
                    c.name.catalog().unwrap_or(lance::DATABASE).into(),
                    c.name.schema().unwrap_or(lance::DEFAULT_SCHEMA).into(),
                    c.name.table().into(),
                ];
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
                    path: vec![
                        c.name.catalog().unwrap_or(lance::DATABASE).into(),
                        c.name.schema().unwrap_or(lance::DEFAULT_SCHEMA).into(),
                        c.name.table().into(),
                    ],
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
    if !(1..=3).contains(&name.0.len()) || name.0.iter().any(|part| part.as_ident().is_none()) {
        return Err(invalid(
            "Use VIEW name, schema.name or database.schema.name",
        ));
    }
    let name = datafusion::common::TableReference::parse_str(&name.to_string());
    let path = crate::control::writes::key(name.table(), name.catalog(), name.schema())?;
    lance::validate_schema(&path[2]).map_err(invalid)?;
    Ok(path)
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
