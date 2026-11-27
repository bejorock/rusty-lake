//! DML planning only; execution happens remotely while the write lane is held.
use datafusion::{
    logical_expr::LogicalPlan,
    prelude::SessionContext,
    sql::{
        parser::{DFParser, Statement},
        sqlparser::ast::Statement as Ast,
    },
};
use tonic::Status;

use super::{invalid, target, unsupported};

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
    let mut statement = statements.pop_front().unwrap();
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
    crate::catalog::names::adapt(&mut statement).map_err(invalid)?;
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
