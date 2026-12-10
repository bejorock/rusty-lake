//! Opt-in, caller-scoped add-ons for read queries and discovery. Neither
//! mutation sessions nor persisted view compilation get these registrations.
use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

use anyhow::{ensure, Result};
use datafusion::{
    catalog::{CatalogProvider, TableFunctionImpl},
    optimizer::OptimizerRule,
    prelude::SessionContext,
};
use query_runtime::ExecutionExtensions;

/// Identity verified by the server. No bearer, password, or user-supplied
/// tenant selector is exposed to the extension. Managed and delegated IDs are
/// stable `account:<uuid>` strings; password-file identities are usernames.
#[derive(Clone, Debug)]
pub struct ExtensionCaller(pub(crate) Option<Arc<str>>);

impl ExtensionCaller {
    pub fn principal(&self) -> Option<&str> {
        self.0.as_deref()
    }
}

/// A pinned caller-visible source and its non-secret admission revision.
/// Return a different revision when its identity or access changes, or `None`
/// from the factory to withdraw it. Prepared reads keep the original source,
/// but the server checks revisions again before admitting their tickets.
pub struct SourceSnapshot<T: ?Sized> {
    source: Arc<T>,
    revision: String,
}

impl<T: ?Sized> SourceSnapshot<T> {
    pub fn new(source: Arc<T>, revision: impl Into<String>) -> Self {
        Self {
            source,
            revision: revision.into(),
        }
    }
}

pub type CatalogSnapshot = SourceSnapshot<dyn CatalogProvider>;
pub type TableFunctionSnapshot = SourceSnapshot<dyn TableFunctionImpl>;

type SourceFactory<T> = Arc<
    dyn Fn(
            ExtensionCaller,
        ) -> Pin<Box<dyn Future<Output = Result<Option<SourceSnapshot<T>>>> + Send>>
        + Send
        + Sync,
>;

/// An additive extension bundle. The executing processes receive a clone of
/// `execution()`; only the frontend receives caller-facing factories.
#[derive(Clone, Default)]
pub struct QueryExtensions {
    execution: ExecutionExtensions,
    embedding: Option<query_runtime::EmbeddingProfile>,
    warehouse_read_policy: Option<Arc<dyn crate::WarehouseReadPolicy>>,
    file_reads: Option<Arc<dyn query_runtime::FileScanResolver>>,
    read_optimizer_rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>,
    catalogs: BTreeMap<String, SourceFactory<dyn CatalogProvider>>,
    functions: BTreeMap<String, SourceFactory<dyn TableFunctionImpl>>,
}

impl QueryExtensions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_execution(mut self, execution: ExecutionExtensions) -> Self {
        self.execution = execution;
        self
    }

    pub fn execution(&self) -> &ExecutionExtensions {
        &self.execution
    }

    /// Narrow the built-in warehouse's protected Flight SQL read scope.
    /// Startup rejects this policy unless managed authorization is enabled.
    pub fn with_warehouse_read_policy(mut self, policy: impl crate::WarehouseReadPolicy) -> Self {
        self.warehouse_read_policy = Some(Arc::new(policy));
        self
    }

    pub(crate) fn warehouse_read_policy(&self) -> Option<&dyn crate::WarehouseReadPolicy> {
        self.warehouse_read_policy.as_deref()
    }

    /// Enable exact-file table functions for managed, protected Flight SQL
    /// reads. Install the same file scan router on scheduler and executors.
    pub fn with_file_reads(mut self, resolver: Arc<dyn query_runtime::FileScanResolver>) -> Self {
        self.file_reads = Some(resolver);
        self
    }

    pub(crate) fn file_reads(&self) -> Option<&Arc<dyn query_runtime::FileScanResolver>> {
        self.file_reads.as_ref()
    }

    pub(crate) fn validate_file_reads(&self) -> Result<()> {
        ensure!(
            self.file_reads.is_none()
                || !["read_csv", "read_parquet"].iter().any(|name| self.functions.contains_key(*name)),
            "File readers conflict with an extension table function"
        );
        Ok(())
    }

    /// Append a trusted, semantics-preserving rule to the frontend's Flight SQL
    /// read optimizer. Emit only plans already supported by the matching codecs
    /// and workers. This is not an authorization hook: do not add data sources
    /// or broaden access. The rule is not installed on the scheduler or workers.
    pub fn with_read_optimizer_rule(
        mut self,
        rule: impl OptimizerRule + Send + Sync + 'static,
    ) -> Self {
        self.read_optimizer_rules.push(Arc::new(rule));
        self
    }

    /// Advertise a non-secret downstream profile for `embed('default', ...)`
    /// in Flight SQL reads. Provider instances belong on the executor only.
    pub fn with_embedding_profile(
        mut self,
        profile: query_runtime::EmbeddingProfile,
    ) -> Result<Self> {
        profile.validate()?;
        ensure!(
            profile.provider != "openai",
            "Downstream embedding profiles must use a distinct provider ID"
        );
        self.embedding = Some(profile);
        Ok(self)
    }

    pub(crate) fn register_read_embedding(&self, ctx: &SessionContext) -> Result<()> {
        if let Some(profile) = &self.embedding {
            rusty_lake_embedding::register_profile(ctx, profile.clone())?;
        }
        Ok(())
    }

    pub(crate) fn configure_read_optimizer(&self, ctx: &SessionContext) {
        for rule in &self.read_optimizer_rules {
            ctx.add_optimizer_rule(Arc::clone(rule));
        }
    }

    /// The factory must return a catalog containing only sources this caller
    /// is allowed to read. It runs on the frontend, including for discovery.
    pub fn with_catalog<F, Fut>(mut self, name: &str, factory: F) -> Result<Self>
    where
        F: Fn(ExtensionCaller) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<CatalogSnapshot>>> + Send + 'static,
    {
        validate_name(name)?;
        ensure!(
            name != lance::ROOT_CATALOG
                && name != "datafusion"
                && !self.catalogs.contains_key(name),
            "Duplicate or reserved extension catalog {name}"
        );
        self.catalogs.insert(
            name.to_owned(),
            Arc::new(move |caller| Box::pin(factory(caller))),
        );
        Ok(self)
    }

    /// A table function is bound to this caller. Its implementation must
    /// validate arguments and never grant arbitrary location/credential access.
    pub fn with_table_function<F, Fut>(mut self, name: &str, factory: F) -> Result<Self>
    where
        F: Fn(ExtensionCaller) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<TableFunctionSnapshot>>> + Send + 'static,
    {
        validate_name(name)?;
        ensure!(
            !matches!(
                name,
                "generate_series"
                    | "range"
                    | "fts_search"
                    | "fts_indexes"
                    | "vector_search"
                    | "vector_search_ann"
                    | "vector_indexes"
            ) && !self.functions.contains_key(name),
            "Duplicate or reserved table function {name}"
        );
        self.functions.insert(
            name.to_owned(),
            Arc::new(move |caller| Box::pin(factory(caller))),
        );
        Ok(self)
    }

    pub(crate) fn reserves_catalog(&self, name: &str) -> bool {
        self.catalogs.contains_key(name)
    }

    pub(crate) fn has_sources(&self) -> bool {
        !self.catalogs.is_empty() || !self.functions.is_empty()
    }

    pub(crate) async fn check_catalog_names(&self, catalog: &lance::LanceCatalog) -> Result<()> {
        if !self.catalogs.is_empty() {
            for path in catalog.namespace_paths().await? {
                if let Some(name) = path.first() {
                    ensure!(
                        !self.catalogs.contains_key(name),
                        "Extension catalog conflicts with a warehouse namespace: {name}"
                    );
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn resolve(
        &self,
        caller: ExtensionCaller,
        include_functions: bool,
    ) -> Result<ResolvedSources> {
        let mut resolved = ResolvedSources::default();
        for (name, factory) in &self.catalogs {
            if let Some(snapshot) = factory(caller.clone()).await? {
                validate_revision(&snapshot.revision)?;
                resolved
                    .revisions
                    .catalogs
                    .insert(name.clone(), snapshot.revision);
                resolved.catalogs.insert(name.clone(), snapshot.source);
            }
        }
        if include_functions {
            for (name, factory) in &self.functions {
                if let Some(snapshot) = factory(caller.clone()).await? {
                    validate_revision(&snapshot.revision)?;
                    resolved
                        .revisions
                        .functions
                        .insert(name.clone(), snapshot.revision);
                    resolved.functions.insert(name.clone(), snapshot.source);
                }
            }
        }
        Ok(resolved)
    }
}

#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct SourceRevisions {
    catalogs: BTreeMap<String, String>,
    functions: BTreeMap<String, String>,
}

#[derive(Default)]
pub(crate) struct ResolvedSources {
    pub(crate) catalogs: BTreeMap<String, Arc<dyn CatalogProvider>>,
    functions: BTreeMap<String, Arc<dyn TableFunctionImpl>>,
    pub(crate) revisions: SourceRevisions,
}

impl ResolvedSources {
    pub(crate) fn register(
        self,
        ctx: &SessionContext,
        execution: &ExecutionExtensions,
    ) -> Result<SourceRevisions> {
        let state = ctx.state();
        for name in self.catalogs.keys() {
            ensure!(
                ctx.catalog(name).is_none(),
                "Extension catalog conflicts with an existing catalog"
            );
        }
        for name in self.functions.keys() {
            ensure!(
                !state.table_functions().contains_key(name),
                "Extension conflicts with an existing table function"
            );
        }
        for udf in execution.scalar_functions() {
            for name in std::iter::once(udf.name()).chain(udf.aliases().iter().map(String::as_str))
            {
                ensure!(
                    !state.scalar_functions().contains_key(name),
                    "Extension conflicts with an existing scalar function"
                );
            }
        }
        for udaf in execution.aggregate_functions() {
            for name in
                std::iter::once(udaf.name()).chain(udaf.aliases().iter().map(String::as_str))
            {
                ensure!(
                    !state.aggregate_functions().contains_key(name),
                    "Extension conflicts with an existing aggregate function"
                );
            }
        }
        for udwf in execution.window_functions() {
            for name in
                std::iter::once(udwf.name()).chain(udwf.aliases().iter().map(String::as_str))
            {
                ensure!(
                    !state.window_functions().contains_key(name),
                    "Extension conflicts with an existing window function"
                );
            }
        }
        for (name, provider) in self.catalogs {
            ctx.register_catalog(name, provider);
        }
        for (name, function) in self.functions {
            ctx.register_udtf(&name, function);
        }
        for udf in execution.scalar_functions() {
            ctx.register_udf(udf.as_ref().clone());
        }
        for udaf in execution.aggregate_functions() {
            ctx.register_udaf(udaf.as_ref().clone());
        }
        for udwf in execution.window_functions() {
            ctx.register_udwf(udwf.as_ref().clone());
        }
        Ok(self.revisions)
    }
}

fn validate_revision(revision: &str) -> Result<()> {
    ensure!(
        !revision.is_empty() && revision.len() <= 256,
        "Invalid extension source revision"
    );
    Ok(())
}

fn validate_name(name: &str) -> Result<()> {
    ensure!(
        name.len() <= 63
            && name
                .bytes()
                .next()
                .is_some_and(|c| c.is_ascii_lowercase() || c == b'_')
            && name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_'),
        "Expected a lowercase SQL identifier of at most 63 bytes"
    );
    Ok(())
}
