#[allow(unused_imports)]
use super::{index::IndexCoverage, *};
use crate::storage::ScanStorageHook;

#[derive(Debug)]
pub(crate) struct FtsExec {
    pub table: FtsTable,
    pub projection: Option<Vec<usize>>,
    storage: Option<ScanStorageHook>,
    properties: Arc<PlanProperties>,
}
impl FtsExec {
    pub(crate) fn new(table: FtsTable, projection: Option<Vec<usize>>) -> Result<Self> {
        table.validate()?;
        let schema = match &projection {
            Some(p) => Arc::new(table.schema().project(p)?),
            None => table.schema(),
        };
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            table,
            projection,
            storage: None,
            properties,
        })
    }

    pub(crate) fn with_storage(mut self, storage: Option<ScanStorageHook>) -> Self {
        self.storage = storage;
        self
    }
}
impl DisplayAs for FtsExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "LanceFts: {:?}, version={}",
            self.table.operation, self.table.snapshot.version
        )
    }
}
impl ExecutionPlan for FtsExec {
    fn name(&self) -> &str {
        "LanceFts"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(invalid("LanceFts is a leaf"));
        }
        Ok(self)
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.execute_with_handler(partition, context, None)
    }
}
impl FtsExec {
    pub(super) fn execute_with_handler(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
        handler: Option<Arc<dyn lance_table::io::commit::CommitHandler>>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(invalid("FTS partition out of range"));
        }
        let table = self.table.clone();
        let projection = self.projection.clone();
        let schema = self.schema();
        let task = context.task_id();
        let storage = self.storage.clone();
        let stream = async_stream::try_stream! {
            let snapshot = &table.snapshot;
            if table.scoped_index_kind().is_some() {
                let published = super::scoped_index::execute(&table, storage.as_ref(), handler).await?;
                match &table.operation {
                    Operation::MaintenanceScoped(action) if published => eprintln!("LANCE_TABLE_MAINTENANCE {}",serde_json::json!({"pid":std::process::id(),"task":task,"operation":action.kind(),"version":snapshot.version})),
                    Operation::CreateScoped { name, .. } => eprintln!("LANCE_FTS_SCOPED_CREATE {}", serde_json::json!({"pid":std::process::id(),"task":task,"uri":snapshot.uri,"version":snapshot.version,"name":name})),
                    Operation::OptimizeScoped { name } if published => eprintln!("LANCE_FTS_SCOPED_OPTIMIZE {}", serde_json::json!({"pid":std::process::id(),"task":task,"uri":snapshot.uri,"version":snapshot.version,"name":name})),
                    Operation::DropScoped { name } if published => eprintln!("LANCE_FTS_SCOPED_DROP {}", serde_json::json!({"pid":std::process::id(),"task":task,"uri":snapshot.uri,"version":snapshot.version,"name":name})),
                    _ => {},
                }
                let batch = RecordBatch::try_new(table.schema(), vec![Arc::new(UInt64Array::from(vec![0]))])?;
                yield if let Some(p) = &projection { batch.project(p)? } else { batch };
                return;
            }
            let writing = table.is_write();
            let builder = DatasetBuilder::from_uri(&snapshot.uri).with_version(snapshot.version);
            let mut builder = match (table.scan_scope.as_deref(), &storage) {
                (Some(scope), Some(storage)) if table.supports_read_scope() => storage.configure(builder, scope, &snapshot.uri).await?,
                (None, None) => builder.with_storage_options(storage_options()),
                _ => Err(invalid("Lance scan storage denied"))?,
            };
            if writing {
                use lance_table::io::commit::{CommitHandler, ConditionalPutCommitHandler, RenameCommitHandler};
                let inner: Arc<dyn CommitHandler> = handler.unwrap_or_else(|| if snapshot.uri.starts_with("s3://") { Arc::new(ConditionalPutCommitHandler) } else { Arc::new(RenameCommitHandler) });
                #[cfg(feature = "recovery-test-hooks")]
                let inner = crate::recovery_test_hooks::wrap(inner, &snapshot.uri);
                builder = builder.with_commit_handler(Arc::new(crate::mutation::FixedVersionCommit { expected: snapshot.version + 1, inner }));
                let latest = DatasetBuilder::from_uri(&snapshot.uri).with_storage_options(storage_options()).load().await.map_err(external)?;
                let creation = latest.read_transaction_by_version(1).await.map_err(external)?.ok_or_else(|| invalid("Missing creation transaction"))?.uuid;
                if table.creation_transaction.as_ref().is_some_and(|expected| expected != &creation) {
                    Err(crate::outcome::conflict("Dataset identity changed during index operation"))?;
                }
                let intent = crate::WriteIntent {
                    kind: table.write_kind(), uri: snapshot.uri.clone(), read_version: snapshot.version,
                    mutation_id: snapshot.mutation_id.clone(), creation_transaction: creation,
                };
                match crate::resolve_write(&intent).await? {
                    crate::WriteResolution::Committed(0) => {
                        let batch = RecordBatch::try_new(table.schema(), vec![Arc::new(UInt64Array::from(vec![0]))])?;
                        yield if let Some(p) = &projection { batch.project(p)? } else { batch };
                        return;
                    }
                    crate::WriteResolution::Unresolved if latest.version_id() == snapshot.version => {},
                    _ => Err(crate::outcome::conflict("Table changed or operation was fenced; index replan required"))?,
                }
            }
            let mut ds = builder.load().await.map_err(external)?;
            if table.scan_scope.is_some() && !ds.manifest().base_paths.is_empty() {
                Err(invalid("Lance scan storage denied: external base paths are unsupported"))?;
            }
            if Schema::from(ds.schema()) != snapshot.schema { Err(invalid("FTS snapshot schema mismatch"))?; }
            let mut rows = 0usize;
            match &table.operation {
                Operation::Search { column, query, fuzziness } => {
                    let search = MatchQuery::new(query.clone())
                        .with_column(Some(column.clone()))
                        .with_fuzziness(Some(*fuzziness));
                    let mut scanner = ds.scan();
                    scanner.full_text_search(FullTextSearchQuery::new_query(search.into())).map_err(external)?;
                    if *fuzziness > 0 {
                        // Lance 14's flat fallback ignores MatchQuery.fuzziness.
                        // Check the actual snapshot plan, including uncovered/stale rows,
                        // instead of silently returning incomplete typo matches.
                        fn has_flat_match(plan: &dyn ExecutionPlan) -> bool {
                            matches!(plan.name(), "FlatMatchQueryExec" | "FlatMatchFilterExec")
                                || plan.children().iter().any(|child| has_flat_match(child.as_ref()))
                        }
                        let plan = scanner.create_plan().await.map_err(external)?;
                        if has_flat_match(plan.as_ref()) {
                            Err(invalid("Fuzzy FTS requires full inverted-index coverage on this snapshot; create or optimize the column's FTS index, then issue a fresh query"))?;
                        }
                    }
                    let mut stream = scanner.try_into_stream().await.map_err(external)?;
                    use futures::StreamExt;
                    while let Some(batch) = stream.next().await {
                        let batch = batch.map_err(external)?;
                        // Explicitly restore provider column ordering; Lance may place score first.
                        let indices = table.schema().fields().iter().map(|f| batch.schema().index_of(f.name())).collect::<std::result::Result<Vec<_>, _>>()?;
                        let batch = batch.project(&indices)?;
                        rows += batch.num_rows();
                        yield if let Some(p) = &projection { batch.project(p)? } else { batch };
                    }
                }
                Operation::List | Operation::ListScopedInverted | Operation::ListVector | Operation::ListScopedVector => {
                    let kind = match table.operation {
                        Operation::ListScopedInverted => IndexCoverage::Inverted,
                        Operation::ListVector | Operation::ListScopedVector => IndexCoverage::Vector,
                        _ => IndexCoverage::All,
                    };
                    let batch = super::index::index_coverage(&ds, table.schema(), kind).await?;
                    rows = batch.num_rows(); yield if let Some(p) = &projection { batch.project(p)? } else { batch };
                }
                op => {
                    super::index::run_operation(&mut ds, snapshot, op).await?;
                    let batch = RecordBatch::try_new(table.schema(), vec![Arc::new(UInt64Array::from(vec![0]))])?;
                    yield if let Some(p) = &projection { batch.project(p)? } else { batch };
                }
            }
            eprintln!("LANCE_FTS {}", serde_json::json!({"pid":std::process::id(),"task":task,"uri":snapshot.uri,"version":snapshot.version,"operation":format!("{:?}", table.operation),"rows":rows}));
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
