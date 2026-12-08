//! SQL binding for index and table maintenance. Planning binds the target and
//! validates the operation; Ballista executors handle publication.
use datafusion::{
    logical_expr::LogicalPlan,
    prelude::SessionContext,
    sql::{
        parser::{DFParser, Statement},
        sqlparser::ast::{
            Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Statement as Ast, Value,
        },
    },
};
use std::sync::Arc;
use tonic::Status;
fn invalid(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(e.to_string())
}
fn ident(value: &datafusion::sql::sqlparser::ast::Ident) -> String {
    if value.quote_style.is_some() {
        value.value.clone()
    } else {
        value.value.to_lowercase()
    }
}
pub fn is_index_statement(sql: &str) -> bool {
    DFParser::parse_sql(sql).ok().is_some_and(|statements| statements.iter().any(|s| matches!(s, Statement::Statement(ast) if matches!(ast.as_ref(), Ast::CreateIndex(_) | Ast::Call(_)))))
}
#[derive(Clone, Copy)]
enum Action {
    Create,
    Drop,
    Optimize,
    DropVector,
    OptimizeVector,
    Compact,
    Rewrite,
}

pub(crate) struct IndexStatement {
    table_name: String,
    action: Action,
    column: Option<String>,
    name: String,
    vector: Option<(usize, String)>,
    target_rows: Option<u64>,
}
pub(crate) fn target(sql: &str) -> Result<String, Status> {
    Ok(parse(sql)?.table_name)
}
/// Explicit allow-list of recoverable, owner-only table operations.
pub(crate) fn protected(sql: &str) -> Result<Option<IndexStatement>, Status> {
    if !is_index_statement(sql) {
        return Ok(None);
    }
    let statement = parse(sql)?;
    match statement.action {
        Action::Create
        | Action::Drop
        | Action::Optimize
        | Action::DropVector
        | Action::OptimizeVector
        | Action::Compact
        | Action::Rewrite => Ok(Some(statement)),
    }
}

pub(crate) struct ScopedFtsIndex {
    pub path: lance::ObjectPath,
    pub name: String,
    pub action: ScopedFtsIndexAction,
}

pub(crate) enum ScopedFtsIndexAction {
    Create { column: String },
    Optimize,
    Drop,
    Maintenance(lance::TableMaintenance),
}

/// Recognize stock table maintenance forms, but never route ordinary SQL or
/// an inverted-index operation to a maintenance capability.
pub(crate) fn scoped_maintenance_statement(sql: &str) -> Result<Option<ScopedFtsIndex>, Status> {
    if !is_index_statement(sql) {
        return Ok(None);
    }
    let index = parse(sql)?;
    let path = index.path()?;
    let action = match index.action {
        Action::Create => {
            let Some((partitions, metric)) = index.vector else {
                return Ok(None);
            };
            lance::TableMaintenance::CreateVectorIndex {
                column: index
                    .column
                    .ok_or_else(|| invalid("Missing index column"))?,
                name: index.name.clone(),
                partitions,
                metric,
            }
        }
        Action::OptimizeVector => lance::TableMaintenance::OptimizeVectorIndex {
            name: index.name.clone(),
        },
        Action::DropVector => lance::TableMaintenance::DropVectorIndex {
            name: index.name.clone(),
        },
        Action::Compact => lance::TableMaintenance::Compact {
            target_rows: index
                .target_rows
                .ok_or_else(|| invalid("Missing target rows"))?,
        },
        Action::Rewrite => lance::TableMaintenance::Rewrite {
            column: index
                .column
                .ok_or_else(|| invalid("Missing rewrite column"))?,
            target_rows: index
                .target_rows
                .ok_or_else(|| invalid("Missing target rows"))?,
        },
        _ => return Ok(None),
    };
    Ok(Some(ScopedFtsIndex {
        path,
        name: index.name,
        action: ScopedFtsIndexAction::Maintenance(action),
    }))
}

/// Scoped mode accepts only the stock plain INVERTED creation form.
pub(crate) fn scoped_fts_index_statement(sql: &str) -> Result<Option<ScopedFtsIndex>, Status> {
    let Ok(mut parsed) = DFParser::parse_sql(sql) else {
        return Ok(None);
    };
    if !parsed.iter().any(
        |s| matches!(s, Statement::Statement(ast) if matches!(ast.as_ref(), Ast::CreateIndex(_))),
    ) {
        return Ok(None);
    }
    if parsed.len() != 1 {
        return Err(invalid("Exactly one statement is required"));
    }
    let index = parse_statement(parsed.pop_front().unwrap())?;
    if index.vector.is_some() {
        return Err(invalid(
            "Scoped mode supports only CREATE INDEX … USING INVERTED",
        ));
    }
    Ok(Some(ScopedFtsIndex {
        path: lance::parse_path(&index.table_name).map_err(invalid)?,
        action: ScopedFtsIndexAction::Create {
            column: index
                .column
                .ok_or_else(|| invalid("Index requires one column name"))?,
        },
        name: index.name,
    }))
}

pub(crate) fn scoped_fts_optimize_statement(sql: &str) -> Result<Option<ScopedFtsIndex>, Status> {
    scoped_fts_call(sql, "optimize_fts_index", ScopedFtsIndexAction::Optimize)
}

pub(crate) fn scoped_fts_drop_statement(sql: &str) -> Result<Option<ScopedFtsIndex>, Status> {
    scoped_fts_call(sql, "drop_fts_index", ScopedFtsIndexAction::Drop)
}

/// Accept only the specified stock call with two string literals, not generic
/// CALL or the vector/compaction variants of index maintenance.
fn scoped_fts_call(
    sql: &str,
    procedure: &str,
    action: ScopedFtsIndexAction,
) -> Result<Option<ScopedFtsIndex>, Status> {
    let Ok(mut parsed) = DFParser::parse_sql(sql) else {
        return Ok(None);
    };
    if !parsed.iter().any(|s| {
        matches!(s, Statement::Statement(ast)
        if matches!(ast.as_ref(), Ast::Call(function) if function.name.to_string() == procedure))
    }) {
        return Ok(None);
    }
    if parsed.len() != 1 {
        return Err(invalid("Exactly one statement is required"));
    }
    let index = parse_statement(parsed.pop_front().unwrap())?;
    Ok(Some(ScopedFtsIndex {
        path: index.path()?,
        action,
        name: index.name,
    }))
}

fn parse(sql: &str) -> Result<IndexStatement, Status> {
    let mut parsed = DFParser::parse_sql(sql).map_err(invalid)?;
    if parsed.len() != 1 {
        return Err(invalid("Exactly one statement is required"));
    }
    parse_statement(parsed.pop_front().unwrap())
}

fn parse_statement(statement: Statement) -> Result<IndexStatement, Status> {
    let Statement::Statement(ast) = &statement else {
        return Err(invalid("Unsupported index statement"));
    };
    let mut vector = None;
    let mut target_rows = None;
    let (table_name, action, column, name, canonical) = match ast.as_ref() {
        Ast::CreateIndex(index) => {
            let index_name = index
                .name
                .as_ref()
                .ok_or_else(|| invalid("Index name required"))?;
            let method = index
                .using
                .as_ref()
                .map(|v| v.to_string().to_lowercase())
                .unwrap_or_default();
            let mut suffix = String::new();
            if method == "ivf_flat" {
                let mut partitions = None;
                let mut metric = None;
                for option in &index.with {
                    let Expr::BinaryOp {
                        left,
                        op: datafusion::sql::sqlparser::ast::BinaryOperator::Eq,
                        right,
                    } = option
                    else {
                        return Err(invalid("Use WITH (num_partitions = N, metric = 'l2')"));
                    };
                    match (left.as_ref(), right.as_ref()) {
                        (Expr::Identifier(key), Expr::Value(value))
                            if ident(key) == "num_partitions" && partitions.is_none() =>
                        {
                            let Value::Number(n, _) = &value.value else {
                                return Err(invalid("num_partitions must be an integer"));
                            };
                            let n = n.parse::<usize>().map_err(invalid)?;
                            if !(1..=65_536).contains(&n) {
                                return Err(invalid("num_partitions must be from 1 to 65536"));
                            }
                            partitions = Some(n);
                        }
                        (Expr::Identifier(key), Expr::Value(value))
                            if ident(key) == "metric" && metric.is_none() =>
                        {
                            let Value::SingleQuotedString(s) = &value.value else {
                                return Err(invalid("metric must be a string"));
                            };
                            if !matches!(s.as_str(), "l2" | "cosine" | "dot") {
                                return Err(invalid("metric must be l2, cosine or dot"));
                            }
                            metric = Some(s.clone());
                        }
                        _ => return Err(invalid("Unsupported or duplicate IVF_FLAT option")),
                    }
                }
                vector = Some((
                    partitions.ok_or_else(|| invalid("IVF_FLAT requires num_partitions"))?,
                    metric.unwrap_or_else(|| "l2".into()),
                ));
                suffix = format!(
                    " WITH ({})",
                    index
                        .with
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            if index_name.0.len() != 1
                || index.columns.len() != 1
                || !matches!(method.as_str(), "inverted" | "ivf_flat")
            {
                return Err(invalid(
                    "Use CREATE INDEX name ON table USING INVERTED (column)",
                ));
            }
            let name = ident(
                index_name.0[0]
                    .as_ident()
                    .ok_or_else(|| invalid("Invalid index name"))?,
            );
            // Canonical AST comparison rejects expressions, ordering, unique,
            // predicates, IF NOT EXISTS, and all other unsupported modifiers.
            let col_sql = index.columns[0].to_string();
            let col = datafusion::sql::sqlparser::parser::Parser::parse_sql(
                &datafusion::sql::sqlparser::dialect::GenericDialect {},
                &format!("SELECT {col_sql}"),
            )
            .map_err(invalid)?;
            let Ast::Query(query) = &col[0] else {
                return Err(invalid("Invalid column"));
            };
            let datafusion::sql::sqlparser::ast::SetExpr::Select(select) = query.body.as_ref()
            else {
                return Err(invalid("Invalid column"));
            };
            let [datafusion::sql::sqlparser::ast::SelectItem::UnnamedExpr(Expr::Identifier(column))] =
                select.projection.as_slice()
            else {
                return Err(invalid("Index requires one column name"));
            };
            (
                index.table_name.to_string(),
                Action::Create,
                Some(ident(column)),
                name,
                format!(
                    "CREATE INDEX {index_name} ON {} USING {} ({column}){suffix}",
                    index.table_name,
                    index.using.as_ref().unwrap()
                ),
            )
        }
        Ast::Call(function) if function.name.to_string() == "rewrite_table" => {
            let FunctionArguments::List(list) = &function.args else {
                return Err(invalid(
                    "Use CALL rewrite_table('table','column'[, target_rows])",
                ));
            };
            let args = list
                .args
                .iter()
                .map(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v))) => Ok(&v.value),
                    _ => Err(invalid("Rewrite arguments must be literals")),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let (table, column, rows) = match args.as_slice() {
                [Value::SingleQuotedString(t), Value::SingleQuotedString(c)] => (t, c, 1_000_000),
                [Value::SingleQuotedString(t), Value::SingleQuotedString(c), Value::Number(n, false)] => {
                    (t, c, n.parse::<u64>().map_err(invalid)?)
                }
                _ => {
                    return Err(invalid(
                        "Use CALL rewrite_table('table','column'[, target_rows])",
                    ))
                }
            };
            if !(1..=100_000_000).contains(&rows) {
                return Err(invalid("Invalid rewrite target rows"));
            }
            target_rows = Some(rows);
            let suffix = if args.len() == 3 {
                format!(", {rows}")
            } else {
                String::new()
            };
            (
                table.to_string(),
                Action::Rewrite,
                Some(column.to_string()),
                String::new(),
                format!(
                    "CALL rewrite_table('{}', '{}'{suffix})",
                    table.replace('\'', "''"),
                    column.replace('\'', "''")
                ),
            )
        }
        Ast::Call(function) if function.name.to_string() == "compact_table" => {
            let FunctionArguments::List(list) = &function.args else {
                return Err(invalid("Use CALL compact_table('table'[, target_rows])"));
            };
            let [first, rest @ ..] = list.args.as_slice() else {
                return Err(invalid("Compaction requires a table name"));
            };
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) = first else {
                return Err(invalid("Compaction table must be a string literal"));
            };
            let Value::SingleQuotedString(table) = &value.value else {
                return Err(invalid("Compaction table must be a string literal"));
            };
            let rows = match rest {
                [] => 1_000_000,
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value)))] => {
                    let Value::Number(n, _) = &value.value else {
                        return Err(invalid("Compaction target must be an integer literal"));
                    };
                    n.parse::<u64>().map_err(invalid)?
                }
                _ => return Err(invalid("Use CALL compact_table('table'[, target_rows])")),
            };
            if !(1..=100_000_000).contains(&rows) {
                return Err(invalid(
                    "Compaction target rows must be from 1 to 100000000",
                ));
            }
            target_rows = Some(rows);
            let suffix = if rest.is_empty() {
                String::new()
            } else {
                format!(", {rows}")
            };
            (
                table.clone(),
                Action::Compact,
                None,
                String::new(),
                format!(
                    "CALL compact_table('{}'{suffix})",
                    table.replace('\'', "''")
                ),
            )
        }
        Ast::Call(function) => {
            let action = match function.name.to_string().as_str() {
                "drop_fts_index" => Action::Drop,
                "optimize_fts_index" => Action::Optimize,
                "drop_vector_index" => Action::DropVector,
                "optimize_vector_index" => Action::OptimizeVector,
                _ => return Err(invalid("Unknown index operation")),
            };
            let FunctionArguments::List(list) = &function.args else {
                return Err(invalid("Index operation requires two string literals"));
            };
            let args = list
                .args
                .iter()
                .map(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) => {
                        match &value.value {
                            Value::SingleQuotedString(s) => Ok(s.clone()),
                            _ => Err(invalid("Use string literals")),
                        }
                    }
                    _ => Err(invalid("Use string literals")),
                })
                .collect::<Result<Vec<_>, _>>()?;
            if args.len() != 2 {
                return Err(invalid("Use CALL operation('table','index')"));
            }
            let canonical = format!(
                "CALL {}('{}', '{}')",
                function.name,
                args[0].replace('\'', "''"),
                args[1].replace('\'', "''")
            );
            (args[0].clone(), action, None, args[1].clone(), canonical)
        }
        _ => return Err(invalid("Unsupported index statement")),
    };
    if DFParser::parse_sql(&canonical).map_err(invalid)?.front() != Some(&statement) {
        return Err(invalid("Unsupported index options"));
    }
    Ok(IndexStatement {
        table_name,
        action,
        column,
        name,
        vector,
        target_rows,
    })
}
pub async fn plan(ctx: &SessionContext, sql: &str) -> Result<LogicalPlan, Status> {
    let statement = parse(sql)?;
    let path = statement.path()?;
    let config = ctx.state();
    let defaults = &config.config_options().catalog;
    let reference = if defaults.default_catalog != lance::ROOT_CATALOG && path.len() < 3 {
        datafusion::common::TableReference::parse_str(&statement.table_name)
    } else {
        lance::table_reference(&path)
    };
    let provider = ctx.table_provider(reference).await.map_err(invalid)?;
    let table = provider
        .downcast_ref::<lance::LanceProvider>()
        .and_then(lance::LanceProvider::as_table)
        .or_else(|| provider.downcast_ref::<lance::LanceTable>())
        .ok_or_else(|| invalid("Index target must be a Lance table"))?;
    statement.plan_on(ctx, table).await
}

impl IndexStatement {
    pub(crate) fn path(&self) -> Result<lance::ObjectPath, Status> {
        lance::parse_path(&self.table_name).map_err(invalid)
    }

    pub(crate) async fn plan_on(
        self,
        ctx: &SessionContext,
        table: &lance::LanceTable,
    ) -> Result<LogicalPlan, Status> {
        let Self {
            action,
            column,
            name,
            vector,
            target_rows,
            ..
        } = self;
        let provider = match action {
            Action::Create => {
                if let Some((partitions, metric)) = vector {
                    lance::FtsTable::create_vector(table, column.unwrap(), name, partitions, metric)
                } else {
                    lance::FtsTable::create(table, column.unwrap(), name)
                }
            }
            Action::Rewrite => {
                lance::FtsTable::check_compaction(table)
                    .await
                    .map_err(invalid)?;
                lance::FtsTable::rewrite(table, column.unwrap(), target_rows.unwrap())
            }
            Action::Compact => {
                lance::FtsTable::check_compaction(table)
                    .await
                    .map_err(invalid)?;
                lance::FtsTable::compact(table, target_rows.unwrap())
            }
            Action::Drop => lance::FtsTable::drop_index(table, name),
            Action::DropVector => lance::FtsTable::drop_vector_index(table, name),
            Action::OptimizeVector => lance::FtsTable::optimize_vector_index(table, name),
            Action::Optimize => lance::FtsTable::optimize(table, name),
        }
        .map_err(invalid)?;
        Ok(ctx
            .read_table(Arc::new(provider))
            .map_err(invalid)?
            .into_unoptimized_plan())
    }
}
