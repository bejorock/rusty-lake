//! Read-only SQL views over base tables, rebuilt from fresh per-query providers.
//! Old definitions retain their home schema resolution; new ones use the root.
use datafusion::{
    common::{tree_node::TreeNodeRecursion, TableReference},
    datasource::{source_as_provider, ViewTable},
    execution::{context::SQLOptions, session_state::SessionStateBuilder},
    logical_expr::LogicalPlan,
    prelude::{SessionConfig, SessionContext},
};
use lance::{LanceCatalog, LanceProvider, ViewDefinition, ViewPath};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tonic::Status;

fn bound_context(ctx: &SessionContext, path: &ViewPath, root_resolution: bool) -> SessionContext {
    let namespace = if root_resolution {
        &[][..]
    } else {
        &path[..path.len() - 1]
    };
    let (catalog, schema) = lance::planning_namespace(namespace);
    let state = ctx.state();
    let config = state
        .config()
        .clone()
        .with_default_catalog_and_schema(catalog, schema)
        .with_create_default_catalog_and_schema(false);
    SessionContext::new_with_state(SessionStateBuilder::from(state).with_config(config).build())
}

async fn plan(
    ctx: &SessionContext,
    path: &ViewPath,
    query: &str,
    root_resolution: bool,
) -> anyhow::Result<(LogicalPlan, ViewDefinition)> {
    anyhow::ensure!(
        !query.is_empty() && query.len() <= 65536,
        "Invalid view query size"
    );
    let ctx = bound_context(ctx, path, root_resolution);
    let state = ctx.state();
    let statement = super::names::statement(&ctx, query)?;
    let plan = state.statement_to_plan(statement).await?;
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
        .verify_plan(&plan)?;
    anyhow::ensure!(
        plan.get_parameter_types()?.is_empty(),
        "View queries cannot have parameters"
    );
    let mut dependencies = std::collections::BTreeSet::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            let provider = source_as_provider(&scan.source)?;
            if !provider
                .downcast_ref::<LanceProvider>()
                .is_some_and(|p| p.as_table().is_some())
            {
                return Err(datafusion::common::DataFusionError::Plan(
                    "Views support only ordinary Lance base tables".into(),
                ));
            }
            let defaults = &state.config_options().catalog;
            let name = scan
                .table_name
                .clone()
                .resolve(&defaults.default_catalog, &defaults.default_schema);
            dependencies.insert(lance::resolved_path(
                &name.catalog,
                &name.schema,
                &name.table,
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    // Keep the analyzed but unoptimized body. The SQL planner inlines a view
    // as a subquery and recognizes an explicit Limit when preserving its Sort.
    // Pre-optimizing here can fold Limit into Sort.fetch and cause that later
    // SQL planning step to discard the top-k boundary altogether.
    let plan = state
        .analyzer()
        .execute_and_check(plan, state.config_options(), |_, _| {})?;
    Ok((
        plan,
        ViewDefinition {
            query: query.to_owned(),
            dependencies,
            root_resolution,
            identity: None,
        },
    ))
}

pub(crate) async fn definition(
    catalog: &Arc<LanceCatalog>,
    path: &ViewPath,
    query: &str,
) -> Result<ViewDefinition, Status> {
    let ctx = base_context(catalog)
        .await
        .map_err(super::management::internal)?;
    definition_in(&ctx, path, query).await
}

pub(crate) async fn definition_in(
    ctx: &SessionContext,
    path: &ViewPath,
    query: &str,
) -> Result<ViewDefinition, Status> {
    let (_, definition) = plan(ctx, path, query, true)
        .await
        .map_err(super::management::invalid)?;
    Ok(definition)
}

/// Resolve referenced relations using DataFusion's own SQL reference resolver.
/// Ordinary queries naming only base tables need no view catalog read or replan.
pub(crate) async fn register_referenced(
    ctx: &SessionContext,
    root: &str,
    sql: &str,
) -> anyhow::Result<()> {
    let statement = super::names::statement(ctx, sql)?;
    let (missing, discover_all) = referenced_views(ctx, &statement)?;
    if !discover_all && missing.is_empty() {
        return Ok(());
    }
    let mut definitions = lance::view_definitions(root).await?;
    if !discover_all {
        definitions.retain(|path, _| missing.contains(path));
    }
    register(ctx, definitions, |path| missing.contains(path), true).await
}

/// Find view candidates not already in the base catalog. The flag indicates
/// that an information schema query needs every admitted view for discovery.
pub(crate) fn referenced_views(
    ctx: &SessionContext,
    statement: &datafusion::sql::parser::Statement,
) -> anyhow::Result<(BTreeSet<ViewPath>, bool)> {
    let state = ctx.state();
    let config = state.config_options();
    let mut missing = BTreeSet::new();
    let mut discover_all = false;
    for reference in state.resolve_table_references(statement)? {
        let name = reference.resolve(
            &config.catalog.default_catalog,
            &config.catalog.default_schema,
        );
        if name.schema.as_ref() == "information_schema" {
            discover_all = true;
        } else {
            let reference = TableReference::full(
                name.catalog.clone(),
                name.schema.clone(),
                name.table.clone(),
            );
            if !ctx.table_exist(reference).unwrap_or(false) {
                missing.insert(lance::resolved_path(
                    &name.catalog,
                    &name.schema,
                    &name.table,
                ));
            }
        }
    }
    Ok((missing, discover_all))
}

/// Compile selected definitions against one base-only catalog before registering
/// any view. A broken definition only fails queries that explicitly reference it.
pub(crate) async fn register(
    ctx: &SessionContext,
    definitions: BTreeMap<ViewPath, ViewDefinition>,
    required: impl Fn(&ViewPath) -> bool,
    expose_definition: bool,
) -> anyhow::Result<()> {
    let mut views = Vec::with_capacity(definitions.len());
    for (path, definition) in definitions {
        let compiled = async {
            let (plan, observed) =
                plan(ctx, &path, &definition.query, definition.root_resolution).await?;
            anyhow::ensure!(
                observed.dependencies == definition.dependencies,
                "View dependencies changed"
            );
            Ok::<_, anyhow::Error>(plan)
        }
        .await;
        let plan = match compiled {
            Ok(plan) => plan,
            Err(err) if required(&path) => {
                return Err(err.context(format!("Cannot plan view {}", path.join("."))));
            }
            Err(err) => {
                eprintln!(
                    "Skipping invalid view during metadata discovery: {}: {err}",
                    path.join(".")
                );
                continue;
            }
        };
        let name = lance::table_reference(&path);
        let ddl = format!(
            "CREATE VIEW {} AS {}",
            lance::quoted_path(&path),
            definition.query
        );
        views.push((
            name,
            Arc::new(ViewTable::new(plan, expose_definition.then_some(ddl))),
        ));
    }
    for (name, view) in views {
        ctx.register_table(name, view)?;
    }
    Ok(())
}

pub(crate) async fn base_context(catalog: &Arc<LanceCatalog>) -> anyhow::Result<SessionContext> {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_default_catalog_and_schema(lance::ROOT_CATALOG, lance::ROOT_SCHEMA)
            .with_create_default_catalog_and_schema(false),
    );
    catalog.register(&ctx).await?;
    Ok(ctx)
}

pub(crate) async fn metadata_context(
    catalog: &Arc<LanceCatalog>,
) -> anyhow::Result<SessionContext> {
    let ctx = base_context(catalog).await?;
    register(
        &ctx,
        lance::view_definitions(catalog.root()).await?,
        |_| false,
        true,
    )
    .await?;
    Ok(ctx)
}
