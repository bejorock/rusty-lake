//! Adapt deep relation paths to DataFusion's three-part SQL names.
use datafusion::sql::{
    parser::Statement,
    sqlparser::ast::{
        visit_expressions_mut, visit_relations_mut, Expr, Ident, ObjectName, ObjectNamePart,
        Select, SelectItem, SelectItemQualifiedWildcardKind, Statement as Ast, TableFactor,
        TableObject, Visit, VisitMut, Visitor, VisitorMut,
    },
};
use std::ops::ControlFlow;

pub(crate) fn projected(path: &[String]) -> ObjectName {
    let (table, namespace) = path.split_last().expect("nonempty object path");
    let (catalog, schema) = lance::planning_namespace(namespace);
    let key = [catalog.to_owned(), schema, table.clone()];
    ObjectName(
        key.into_iter()
            .map(|part| ObjectNamePart::Identifier(Ident::with_quote('"', part)))
            .collect(),
    )
}

fn needs_projection(name: &ObjectName) -> bool {
    name.0.len() > 3
        || matches!(name.0.as_slice(), [_, schema, _]
        if schema.as_ident().is_some_and(|schema| schema.value.contains('.')))
}

pub(crate) fn adapt(statement: &mut Statement) -> datafusion::common::Result<()> {
    if let Statement::Explain(explain) = statement {
        return adapt(&mut explain.statement);
    }
    if let Statement::Statement(ast) = statement {
        let mut deep_names = Vec::new();
        let result = visit_relations_mut(ast, |name| {
            // Keep bare references intact so DataFusion still resolves CTEs,
            // and ordinary qualified names retain standard SQL alias rules.
            if needs_projection(name) {
                match lance::object_path(name) {
                    Ok(path) => {
                        deep_names.push(path.clone());
                        *name = projected(&path);
                    }
                    Err(err) => return ControlFlow::Break(err),
                }
            }
            ControlFlow::Continue(())
        });
        if let ControlFlow::Break(err) = result {
            return Err(err);
        }
        if let Ast::Insert(insert) = ast.as_mut() {
            if let TableObject::TableName(name) = &mut insert.table {
                if needs_projection(name) {
                    let path = lance::object_path(name)?;
                    deep_names.push(path.clone());
                    *name = projected(&path);
                }
            }
        }
        let _: ControlFlow<()> = VisitMut::visit(ast, &mut Wildcards(&deep_names));
        let _: ControlFlow<()> = visit_expressions_mut(ast, |expr| {
            if let Expr::CompoundIdentifier(idents) = expr {
                if idents.len() >= 4 {
                    let prefix = ObjectName(
                        idents[..idents.len() - 1]
                            .iter()
                            .cloned()
                            .map(ObjectNamePart::Identifier)
                            .collect(),
                    );
                    if let Ok(path) = lance::object_path(&prefix) {
                        if deep_names.contains(&path) {
                            let mut normalized = projected(&path)
                                .0
                                .into_iter()
                                .map(|p| p.as_ident().unwrap().clone())
                                .collect::<Vec<_>>();
                            normalized.push(idents.last().unwrap().clone());
                            *idents = normalized;
                        }
                    }
                }
            }
            ControlFlow::Continue(())
        });
    }
    Ok(())
}

/// Detect calls in nested queries too, without matching strings or comments.
pub(crate) fn uses_table_function(statement: &Statement, function: &str) -> bool {
    struct Find<'a>(&'a str);
    impl Visitor for Find<'_> {
        type Break = ();

        fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<()> {
            let name = match table {
                TableFactor::Table {
                    name,
                    args: Some(_),
                    ..
                }
                | TableFactor::Function { name, .. } => name,
                _ => return ControlFlow::Continue(()),
            };
            if name
                .0
                .iter()
                .filter_map(ObjectNamePart::as_ident)
                .any(|part| part.value.eq_ignore_ascii_case(self.0))
            {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }

    match statement {
        Statement::Explain(explain) => uses_table_function(&explain.statement, function),
        Statement::Statement(ast) => Visit::visit(ast, &mut Find(function)).is_break(),
        _ => false,
    }
}

struct Wildcards<'a>(&'a [lance::ObjectPath]);

impl VisitorMut for Wildcards<'_> {
    type Break = ();

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        for item in &mut select.projection {
            if let SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) = item
            {
                if needs_projection(name) {
                    if let Ok(path) = lance::object_path(name) {
                        if self.0.contains(&path) {
                            *name = projected(&path);
                        }
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }
}

pub(crate) fn statement(
    ctx: &datafusion::prelude::SessionContext,
    sql: &str,
) -> datafusion::common::Result<Statement> {
    let state = ctx.state();
    let mut parsed = state.sql_to_statement(sql, &state.config_options().sql_parser.dialect)?;
    adapt(&mut parsed)?;
    Ok(parsed)
}
