//! Standard Flight SQL update/ingest semantics, backed by the Lance namespace.
use arrow_flight::{decode::FlightRecordBatchStream, error::FlightError, FlightData};
use datafusion::{
    arrow::{
        ipc::{reader::StreamReader, writer::StreamWriter},
        record_batch::RecordBatchIterator,
    },
    logical_expr::{DdlStatement, LogicalPlan},
    prelude::SessionContext,
    sql::{
        parser::{DFParser, Statement},
        sqlparser::ast::Statement as Ast,
    },
};
use futures::{Stream, StreamExt};
use lance::{LanceCatalog, WriteOptions};
use std::{
    collections::HashMap,
    io::{Seek, SeekFrom},
    sync::Arc,
};
use tonic::Status;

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
            "TABLE" | "SCHEMA" | "DATABASE"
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

/// Decode with Arrow's official Flight decoder. Spool validated batches to a
/// private IPC file before declaring a table. Network interruption/invalid input
/// therefore cannot commit a partial upload. At most one decoded batch is queued.
#[cfg(test)]
pub async fn ingest<S>(
    catalog: &Arc<LanceCatalog>,
    table: &str,
    options: WriteOptions,
    limit: u64,
    stream: S,
) -> Result<i64, Status>
where
    S: Stream<Item = Result<FlightData, Status>> + Send + 'static,
{
    ingest_in(
        catalog,
        lance::DEFAULT_SCHEMA,
        table,
        options,
        limit,
        stream,
    )
    .await
}

#[cfg(test)]
pub async fn ingest_in<S>(
    catalog: &Arc<LanceCatalog>,
    schema: &str,
    table: &str,
    options: WriteOptions,
    limit: u64,
    stream: S,
) -> Result<i64, Status>
where
    S: Stream<Item = Result<FlightData, Status>> + Send + 'static,
{
    let reader = decode_ingest(limit, stream).await?;
    let change = lance::CatalogChange::CreateTable {
        path: vec![catalog.database().into(), schema.into(), table.into()],
        if_not_exists: false,
    };
    let intent = lance::prepare_catalog_write(catalog.root())
        .await
        .map_err(internal)?;
    lance::validate_catalog_change(&intent, &change)
        .await
        .map_err(invalid)?;
    let rows = lance::publish_catalog_change(&intent, &change, Some(Box::new(reader)), options)
        .await
        .map_err(internal)?;
    i64::try_from(rows).map_err(internal)
}

pub async fn decode_ingest<S>(limit: u64, stream: S) -> Result<StreamReader<std::fs::File>, Status>
where
    S: Stream<Item = Result<FlightData, Status>> + Send + 'static,
{
    let mut received = 0u64;
    let stream = stream.map(move |message| {
        message.map_err(FlightError::from).and_then(|data| {
            received = received
                .checked_add(
                    (data.data_header.len() + data.data_body.len() + data.app_metadata.len())
                        as u64,
                )
                .ok_or_else(|| {
                    FlightError::from(Status::resource_exhausted("Upload size overflow"))
                })?;
            if received > limit {
                return Err(FlightError::from(Status::resource_exhausted(
                    "Upload exceeds max-upload-bytes",
                )));
            }
            Ok(data)
        })
    });
    let mut batches = FlightRecordBatchStream::new_from_flight_data(stream);
    let mut writer: Option<StreamWriter<std::fs::File>> = None;
    let mut rows = 0i64;
    while let Some(batch) = batches.next().await {
        let batch = batch.map_err(Status::from)?;
        rows = rows
            .checked_add(i64::try_from(batch.num_rows()).map_err(internal)?)
            .ok_or_else(|| Status::out_of_range("Too many rows"))?;
        writer = Some(
            tokio::task::spawn_blocking(move || -> Result<_, Status> {
                let mut writer = match writer {
                    Some(writer) => writer,
                    None => StreamWriter::try_new(
                        tempfile::tempfile().map_err(internal)?,
                        &batch.schema(),
                    )
                    .map_err(invalid)?,
                };
                writer.write(&batch).map_err(invalid)?;
                Ok(writer)
            })
            .await
            .map_err(internal)??,
        );
    }
    let arrow_schema = batches
        .schema()
        .cloned()
        .ok_or_else(|| Status::invalid_argument("Arrow schema is required"))?;
    let file = tokio::task::spawn_blocking(move || -> Result<_, Status> {
        let mut writer = match writer {
            Some(writer) => writer,
            None => StreamWriter::try_new(tempfile::tempfile().map_err(internal)?, &arrow_schema)
                .map_err(invalid)?,
        };
        writer.finish().map_err(invalid)?;
        let mut file = writer.into_inner().map_err(invalid)?;
        file.seek(SeekFrom::Start(0)).map_err(internal)?;
        Ok(file)
    })
    .await
    .map_err(internal)??;
    StreamReader::try_new(file, None).map_err(invalid)
}
/// Plan DML without executing it. Preserve DataFusion's INSERT casts, column
/// mapping and DELETE predicate extraction; provider hooks create worker plans.
pub async fn mutation_plan(ctx: &SessionContext, sql: &str) -> Result<LogicalPlan, Status> {
    use datafusion::logical_expr::{dml::InsertOp, WriteOp};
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
    let canonical = match ast.as_ref() {
        Ast::Insert(insert) if insert.source.is_some() => format!(
            "INSERT INTO {}{} {}",
            insert.table,
            if insert.columns.is_empty() {
                String::new()
            } else {
                format!(
                    " ({})",
                    insert
                        .columns
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            },
            insert.source.as_ref().unwrap()
        ),
        Ast::Delete(delete) => format!(
            "DELETE {}{}",
            delete.from,
            delete
                .selection
                .as_ref()
                .map(|p| format!(" WHERE {p}"))
                .unwrap_or_default()
        ),
        _ => {
            return Err(Status::unimplemented(
                "Only append INSERT and single-table DELETE are supported",
            ))
        }
    };
    if DFParser::parse_sql(&canonical).map_err(invalid)?.front() != Some(&statement) {
        return Err(Status::unimplemented("Unsupported INSERT/DELETE modifiers"));
    }
    let plan = ctx
        .state()
        .statement_to_plan(statement)
        .await
        .map_err(invalid)?;
    if let LogicalPlan::Dml(dml) = &plan {
        target(
            dml.table_name.table(),
            dml.table_name.catalog(),
            dml.table_name.schema(),
        )?;
        if !matches!(dml.op, WriteOp::Insert(InsertOp::Append) | WriteOp::Delete) {
            return Err(unsupported());
        }
    } else {
        return Err(Status::unimplemented("Unsupported mutation plan"));
    }
    Ok(plan)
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

fn invalid(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(e.to_string())
}
fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}
fn unsupported() -> Status {
    Status::unimplemented("Only schema-only CREATE TABLE, single-table DROP TABLE, CREATE SCHEMA and restrictive DROP SCHEMA are supported; no defaults, constraints, CTAS, replacement or temporary tables")
}
