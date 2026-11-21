//! Narrow index SQL binding. Resulting plans are submitted to Ballista, just
//! like SELECT/INSERT; planning never builds or mutates an index locally.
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
struct IndexStatement {
    table_name: String,
    action: &'static str,
    column: Option<String>,
    name: String,
}
pub(crate) fn target(sql: &str) -> Result<String, Status> {
    Ok(parse(sql)?.table_name)
}
fn parse(sql: &str) -> Result<IndexStatement, Status> {
    let mut parsed = DFParser::parse_sql(sql).map_err(invalid)?;
    if parsed.len() != 1 {
        return Err(invalid("Exactly one statement is required"));
    }
    let statement = parsed.pop_front().unwrap();
    let Statement::Statement(ast) = &statement else {
        return Err(invalid("Unsupported index statement"));
    };
    let (table_name, action, column, name, canonical) = match ast.as_ref() {
        Ast::CreateIndex(index) => {
            let index_name = index
                .name
                .as_ref()
                .ok_or_else(|| invalid("Index name required"))?;
            if index_name.0.len() != 1
                || index.columns.len() != 1
                || index
                    .using
                    .as_ref()
                    .is_none_or(|v| !v.to_string().eq_ignore_ascii_case("inverted"))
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
                "create",
                Some(ident(column)),
                name,
                format!(
                    "CREATE INDEX {index_name} ON {} USING INVERTED ({column})",
                    index.table_name
                ),
            )
        }
        Ast::Call(function) => {
            let action = match function.name.to_string().as_str() {
                "drop_fts_index" => "drop",
                "optimize_fts_index" => "optimize",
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
    })
}
pub async fn plan(ctx: &SessionContext, sql: &str) -> Result<LogicalPlan, Status> {
    let IndexStatement {
        table_name,
        action,
        column,
        name,
    } = parse(sql)?;
    let reference = datafusion::common::TableReference::parse_str(&table_name);
    let provider = ctx.table_provider(reference).await.map_err(invalid)?;
    let table = provider
        .downcast_ref::<lance::LanceTable>()
        .ok_or_else(|| invalid("Index target must be a Lance table"))?;
    let provider = match action {
        "create" => lance::FtsTable::create(table, column.unwrap(), name),
        "drop" => lance::FtsTable::drop_index(table, name),
        _ => lance::FtsTable::optimize(table, name),
    }
    .map_err(invalid)?;
    Ok(ctx
        .read_table(Arc::new(provider))
        .map_err(invalid)?
        .into_unoptimized_plan())
}
