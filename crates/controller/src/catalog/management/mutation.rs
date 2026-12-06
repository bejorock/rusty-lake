//! DML planning only; execution happens remotely while the write lane is held.
use std::{ops::ControlFlow, sync::Arc};

use datafusion::{
    catalog::{MemorySchemaProvider, SchemaProvider, TableProvider},
    common::{tree_node::TreeNodeRecursion, TableReference},
    datasource::{empty::EmptyTable, provider_as_source, source_as_provider},
    logical_expr::LogicalPlan,
    prelude::SessionContext,
    sql::{
        parser::{DFParser, DFParserBuilder, Statement},
        planner::object_name_to_table_reference,
        sqlparser::{
            ast::{
                BinaryOperator, Expr, FromTable, Ident, ObjectName, Query, SetExpr,
                Statement as Ast, TableFactor, TableObject, UnaryOperator, Value, Visit, Visitor,
            },
            dialect::GenericDialect,
            keywords::Keyword,
            tokenizer::{Token, Tokenizer},
        },
    },
};
use tonic::Status;

use super::{invalid, target, unsupported};

/// Plan DML without executing it. Preserve DataFusion's INSERT casts, column
/// mapping and DELETE predicate extraction; provider hooks create worker plans.
pub async fn mutation_plan(ctx: &SessionContext, sql: &str) -> Result<LogicalPlan, Status> {
    plan_mutation(ctx, mutation_statement(sql)?).await
}

pub(crate) fn mutation_statement(sql: &str) -> Result<Statement, Status> {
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
    Ok(statement)
}

pub(crate) struct ScopedDelete {
    pub(crate) path: lance::ObjectPath,
    pub(crate) predicate: String,
}

/// Scoped DELETE has no second relation or richer expressions to resolve.
/// Return the exact canonical predicate also used when verifying commit evidence.
pub(crate) fn scoped_delete_statement(sql: &str) -> Result<Option<ScopedDelete>, Status> {
    let tokens = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .map_err(invalid)?;
    let first = tokens
        .iter()
        .map(|t| &t.token)
        .find(|token| !matches!(token, Token::Whitespace(_) | Token::SemiColon));
    if !matches!(first, Some(Token::Word(word)) if word.keyword == Keyword::DELETE) {
        return Ok(None);
    }
    // Bound untrusted predicate work before building and walking a SQL AST.
    if sql.len() > 16 * 1024 || tokens.len() > 1024 {
        return Err(Status::invalid_argument(
            "Scoped DELETE statement is too large",
        ));
    }
    let invalid_delete = || {
        Status::invalid_argument(
        "Scoped DELETE requires one native table and a WHERE filter using column/literal comparisons or null checks",
    )
    };
    let statements = DFParserBuilder::new(tokens)
        .build()
        .and_then(|mut parser| parser.parse_statements())
        .map_err(invalid)?;
    let Some(Statement::Statement(ast)) = statements.front() else {
        return Err(invalid_delete());
    };
    let Ast::Delete(delete) = ast.as_ref() else {
        return Err(invalid_delete());
    };
    let (FromTable::WithFromKeyword(from), Some(predicate)) = (&delete.from, &delete.selection)
    else {
        return Err(invalid_delete());
    };
    let [table] = from.as_slice() else {
        return Err(invalid_delete());
    };
    let TableFactor::Table { name, .. } = &table.relation else {
        return Err(invalid_delete());
    };
    if statements.len() != 1 || !delete_filter(predicate) {
        return Err(invalid_delete());
    }
    let predicate = predicate.to_string();
    if DFParser::parse_sql(&format!("DELETE FROM {name} WHERE {predicate}")).map_err(invalid)?
        != statements
    {
        return Err(invalid_delete());
    }
    Ok(Some(ScopedDelete {
        path: lance::object_path(name).map_err(invalid)?,
        predicate,
    }))
}

fn delete_filter(expr: &Expr) -> bool {
    fn is_column(expr: &Expr) -> bool {
        match expr {
            Expr::Identifier(_) => true,
            Expr::Nested(inner) => is_column(inner),
            _ => false,
        }
    }
    fn is_literal(expr: &Expr) -> bool {
        match expr {
            Expr::Value(val) => matches!(
                val.value,
                Value::Number(..) | Value::SingleQuotedString(_) | Value::Boolean(_)
            ),
            Expr::Nested(inner) => is_literal(inner),
            Expr::UnaryOp {
                op: UnaryOperator::Plus | UnaryOperator::Minus,
                expr,
            } => {
                matches!(expr.as_ref(), Expr::Value(val) if matches!(val.value, Value::Number(..)))
            }
            _ => false,
        }
    }
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And | BinaryOperator::Or,
            right,
        } => delete_filter(left) && delete_filter(right),
        Expr::BinaryOp {
            left,
            op:
                BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq,
            right,
        } => (is_column(left) && is_literal(right)) || (is_literal(left) && is_column(right)),
        Expr::Nested(inner)
        | Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr: inner,
        } => delete_filter(inner),
        Expr::IsNull(inner) | Expr::IsNotNull(inner) => is_column(inner),
        _ => false,
    }
}

/// Classify scoped inserts before setting up any catalog. The SELECT branch
/// still requires native read admission on the resolved source plan.
pub(crate) fn scoped_insert_statement(
    sql: &str,
) -> Result<(Statement, lance::ObjectPath, ScopedInsertSource), Status> {
    let statement = mutation_statement(sql)?;
    let Statement::Statement(ast) = &statement else {
        return Err(unsupported());
    };
    let Ast::Insert(insert) = ast.as_ref() else {
        return Err(unsupported());
    };
    let (Some(query), TableObject::TableName(name)) = (&insert.source, &insert.table) else {
        return Err(unsupported());
    };
    let path = lance::object_path(name).map_err(invalid)?;
    let source = if literal_insert_source(query) {
        ScopedInsertSource::Values
    } else if select_body(&query.body) && !query.visit(&mut RejectTableFunctions).is_break() {
        ScopedInsertSource::Select
    } else {
        return Err(unsupported());
    };
    Ok((statement, path, source))
}

pub(crate) enum ScopedInsertSource {
    Values,
    Select,
}

fn select_body(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(_) => true,
        SetExpr::Query(query) => select_body(&query.body),
        SetExpr::SetOperation { left, right, .. } => select_body(left) && select_body(right),
        _ => false,
    }
}

struct RejectTableFunctions;

impl Visitor for RejectTableFunctions {
    type Break = ();

    fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<()> {
        match table {
            TableFactor::Table { args: Some(_), .. }
            | TableFactor::Function { .. }
            | TableFactor::TableFunction { .. } => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        }
    }

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        // CTEs and subqueries may use literal row expressions but must not
        // contain a non-SELECT statement body, even if unused by the planner.
        if select_body(&query.body) || literal_insert_source(query) {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }
}

/// VALUES must have no query modifiers, function calls, or parameters.
fn literal_insert_source(query: &Query) -> bool {
    fn literal(expr: &Expr) -> bool {
        match expr {
            Expr::Value(value) => !matches!(value.value, Value::Placeholder(_)),
            Expr::TypedString(_) => true,
            Expr::Nested(expr)
            | Expr::UnaryOp {
                op: UnaryOperator::Plus | UnaryOperator::Minus,
                expr,
            } => literal(expr),
            _ => false,
        }
    }
    let Query {
        with: None,
        body,
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks,
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators,
    } = query
    else {
        return false;
    };
    let SetExpr::Values(values) = body.as_ref() else {
        return false;
    };
    locks.is_empty()
        && pipe_operators.is_empty()
        && values.rows.iter().all(|row| row.iter().all(literal))
}

/// Plain VALUES has no query source. VALUES containing a subquery does.
/// Use the AST so neither nested queries nor CTEs escape the source catalog.
pub(crate) fn has_insert_query_source(statement: &Statement) -> bool {
    let Statement::Statement(ast) = statement else {
        return false;
    };
    let Ast::Insert(insert) = ast.as_ref() else {
        return false;
    };
    let Some(source) = &insert.source else {
        return false;
    };
    if !matches!(source.body.as_ref(), SetExpr::Values(_)) {
        return true;
    }
    struct QueryCount(usize);
    impl Visitor for QueryCount {
        type Break = ();
        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.0 += 1;
            if self.0 > 1 {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    }
    source.visit(&mut QueryCount(0)).is_break()
}

/// The statement has passed syntax validation and name adaptation. Use the
/// same identifier normalization DataFusion uses in `insert_to_plan`.
pub(crate) fn insert_target(
    ctx: &SessionContext,
    statement: &Statement,
) -> Result<TableReference, Status> {
    let Statement::Statement(ast) = statement else {
        return Err(unsupported());
    };
    let Ast::Insert(insert) = ast.as_ref() else {
        return Err(unsupported());
    };
    let TableObject::TableName(name) = &insert.table else {
        return Err(unsupported());
    };
    object_name_to_table_reference(
        name.clone(),
        ctx.state()
            .config_options()
            .sql_parser
            .enable_ident_normalization,
    )
    .map_err(invalid)
}

/// DataFusion's INSERT planner uses the destination schema to type the source.
/// Give it a temporary destination lookup, not permission for the source to
/// read that table. Only this private planning session holds the binding.
pub(crate) async fn plan_insert_with_hidden_target(
    ctx: &SessionContext,
    mut statement: Statement,
    target_name: TableReference,
    provider: Arc<dyn TableProvider>,
) -> Result<LogicalPlan, Status> {
    let Statement::Statement(ast) = &mut statement else {
        return Err(unsupported());
    };
    let Ast::Insert(insert) = ast.as_mut() else {
        return Err(unsupported());
    };
    let schema_name = format!("__erica_ns_insert_{}", uuid::Uuid::new_v4().simple());
    // A registered schema is enumerated by information_schema. Remove it
    // before any plan can execute, including when logical planning fails.
    let catalog = ctx
        .catalog(lance::ROOT_CATALOG)
        .ok_or_else(|| Status::internal("Missing root planning catalog"))?;
    if catalog.schema(&schema_name).is_some() {
        return Err(Status::internal("INSERT planning name collision"));
    }
    let schema = Arc::new(MemorySchemaProvider::new());
    let binding = "destination";
    // Lance tables have no column defaults. DataFusion needs only their
    // schema for INSERT column mapping and source coercion. The actual
    // provider never enters the source catalog.
    let placeholder: Arc<dyn TableProvider> = Arc::new(EmptyTable::new(provider.schema()));
    schema
        .register_table(binding.into(), placeholder.clone())
        .map_err(super::internal)?;
    catalog
        .register_schema(&schema_name, schema)
        .map_err(super::internal)?;
    insert.table = TableObject::TableName(ObjectName::from(vec![
        Ident::with_quote('"', lance::ROOT_CATALOG),
        Ident::with_quote('"', &schema_name),
        Ident::with_quote('"', binding),
    ]));
    let planned = ctx.state().statement_to_plan(statement).await;
    catalog
        .deregister_schema(&schema_name, true)
        .map_err(super::internal)?;
    let mut plan = planned.map_err(invalid)?;
    let LogicalPlan::Dml(dml) = &mut plan else {
        return Err(unsupported());
    };
    dml.input
        .apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                if source_as_provider(&scan.source)
                    .is_ok_and(|source| Arc::ptr_eq(&source, &placeholder))
                {
                    return Err(datafusion::common::DataFusionError::Plan(
                        "Invalid INSERT source reference".into(),
                    ));
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(invalid)?;
    dml.table_name = target_name;
    dml.target = provider_as_source(provider);
    validate_mutation(plan)
}

pub(crate) async fn plan_mutation(
    ctx: &SessionContext,
    statement: Statement,
) -> Result<LogicalPlan, Status> {
    validate_mutation(
        ctx.state()
            .statement_to_plan(statement)
            .await
            .map_err(invalid)?,
    )
}

fn validate_mutation(plan: LogicalPlan) -> Result<LogicalPlan, Status> {
    use datafusion::logical_expr::{dml::InsertOp, WriteOp};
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
