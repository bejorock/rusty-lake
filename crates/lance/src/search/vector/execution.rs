#[allow(unused_imports)]
use super::*;
use crate::storage::ScanStorageHook;

#[async_trait]
impl TableProvider for VectorTable {
    fn schema(&self) -> SchemaRef {
        let mut fields = self.snapshot.schema.fields().to_vec();
        fields.push(Arc::new(Field::new("_distance", DataType::Float32, true)));
        Arc::new(Schema::new(fields))
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&Vec<usize>>,
        _: &[Expr],
        _: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if self.sql_bounded_ann && self.native_top_k.is_none() {
            return Err(invalid(
                "SQL-bounded ANN requires ORDER BY _distance ASC LIMIT before execution",
            ));
        }
        // No pushdown yet: relational sources leave SQL operators to DataFusion;
        // legacy sources retain their internal nearest-neighbor boundary.
        Ok(Arc::new(VectorExec::new(
            self.clone(),
            projection.cloned(),
        )?))
    }
}
#[derive(Debug)]
pub(crate) struct VectorExec {
    pub table: VectorTable,
    pub projection: Option<Vec<usize>>,
    properties: Arc<PlanProperties>,
    embedding: Option<rusty_lake_embedding::EmbeddingRuntime>,
    storage: Option<ScanStorageHook>,
}
impl VectorExec {
    pub(crate) fn new(table: VectorTable, projection: Option<Vec<usize>>) -> Result<Self> {
        table.validate()?;
        let schema = match &projection {
            Some(p) => Arc::new(table.schema().project(p)?),
            None => table.schema(),
        };
        Ok(Self {
            table,
            projection,
            embedding: None,
            storage: None,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        })
    }

    pub(crate) fn with_embedding(
        mut self,
        runtime: Option<rusty_lake_embedding::EmbeddingRuntime>,
    ) -> Self {
        self.embedding = runtime;
        self
    }

    pub(crate) fn with_storage(mut self, storage: Option<ScanStorageHook>) -> Self {
        self.storage = storage;
        self
    }
}
impl DisplayAs for VectorExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        // Do not log the potentially sensitive query vector.
        if self.table.scored_relation {
            return write!(
                f,
                "LanceVectorRelation: column={}, metric={}, version={}, native_top_k={:?}",
                self.table.column,
                self.table.metric,
                self.table.snapshot.version,
                self.table.native_top_k
            );
        }
        write!(
            f,
            "LanceVector: column={}, k={}, metric={}, version={}, nprobes={:?}",
            self.table.column,
            self.table.k,
            self.table.metric,
            self.table.snapshot.version,
            self.table.nprobes
        )
    }
}
impl ExecutionPlan for VectorExec {
    fn name(&self) -> &str {
        "LanceVectorExact"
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
            return Err(invalid("LanceVectorExact is a leaf"));
        }
        Ok(self)
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(invalid("Vector search partition out of range"));
        }
        let runtime = self.embedding.clone();
        self.execute_with_embedding(context, move |profile, text| async move {
            let inputs = [text];
            let mut vectors = match runtime {
                Some(runtime) => runtime.embed(&profile, &inputs).await?,
                None => rusty_lake_embedding::embed_texts(&profile, &inputs).await?,
            };
            if vectors.len() != 1 {
                return Err(invalid("Query embedding response count mismatch"));
            }
            Ok(vectors.remove(0))
        })
    }
}
impl VectorExec {
    pub(super) fn execute_with_embedding<F, Fut>(
        &self,
        context: Arc<TaskContext>,
        embed: F,
    ) -> Result<SendableRecordBatchStream>
    where
        F: FnOnce(rusty_lake_embedding::provider::EmbeddingProfile, String) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<Vec<f32>>> + Send,
    {
        if self.table.sql_bounded_ann && self.table.native_top_k.is_none() {
            return Err(invalid("Cannot execute an unbound SQL ANN source"));
        }
        let table = self.table.clone();
        let projection = self.projection.clone();
        let schema = self.schema();
        let task = context.task_id();
        let storage = self.storage.clone();
        let stream = async_stream::try_stream! {
            let snapshot = &table.snapshot;
            // Authorize before opening data or invoking the query embedding provider.
            let builder = DatasetBuilder::from_uri(&snapshot.uri).with_version(snapshot.version);
            let builder = match (table.scan_scope.as_deref(), &storage) {
                (Some(scope), Some(storage)) => storage.configure(builder, scope, &snapshot.uri).await?,
                (None, None) => builder.with_storage_options(storage_options()),
                _ => Err(invalid("Lance scan storage denied"))?,
            };
            let ds = builder.load().await.map_err(external)?;
            if table.scan_scope.is_some() && !ds.manifest().base_paths.is_empty() {
                Err(invalid("Lance scan storage denied: external base paths are unsupported"))?;
            }
            if Schema::from(ds.schema()) != snapshot.schema { Err(invalid("Vector snapshot schema mismatch"))?; }
            let mut scanner = ds.scan();
            if let Some(filter) = table.filter_expr()? {
                scanner.filter_expr(filter).prefilter(true);
            }
            // Query inference is lazy execution work on this single search task,
            // not a planning call or one request per stored document.
            let query = if let Some(embedding) = &table.embedding {
                embed(embedding.profile.clone(), embedding.text.clone()).await?
            } else { table.query.clone() };
            let mut resolved = table.clone();
            resolved.embedding = None;
            resolved.query = query.clone();
            resolved.validate()?;
            let query = Arc::new(Float32Array::from(query));
            let mut stream: SendableRecordBatchStream = if table.scored_relation && table.native_top_k.is_none() {
                // The exported native operator scores batches without truncating
                // to k. It excludes null/NaN distances just like native KNN.
                let input = scanner.create_plan().await.map_err(external)?;
                let distances = lance_sdk::io::exec::KNNVectorDistanceExec::try_new(
                    input, &table.column, query,
                    table.metric.as_str().try_into().map_err(external)?,
                ).map_err(external)?;
                datafusion::physical_plan::execute_stream(Arc::new(distances), context.clone())?
            } else {
            scanner.nearest(&table.column, query.as_ref(), table.native_top_k.unwrap_or(table.k)).map_err(external)?;
            scanner.distance_metric(table.metric.as_str().try_into().map_err(external)?).use_index(table.nprobes.is_some());
            if let Some(n) = table.nprobes {
                scanner.nprobes(n);
                fn has_ann(plan: &dyn ExecutionPlan) -> bool {
                    matches!(plan.name(), "ANNIVFPartitionExec" | "ANNSubIndexExec" | "ANNIvfBatchExec") || plan.children().iter().any(|c| has_ann(c.as_ref()))
                }
                if !has_ann(scanner.create_plan().await.map_err(external)?.as_ref()) {
                    Err(invalid("ANN search requires a usable vector index matching the column and metric"))?;
                }
            }
            use futures::StreamExt;
            let native = scanner.try_into_stream().await.map_err(external)?;
            Box::pin(RecordBatchStreamAdapter::new(table.schema(), native.map(|batch| batch.map_err(external))))
            };
            use futures::StreamExt;
            let mut rows = 0;
            while let Some(batch) = stream.next().await {
                let batch: RecordBatch = batch.map_err(external)?;
                let distances = batch.column_by_name("_distance").and_then(|a| a.as_any().downcast_ref::<Float32Array>()).ok_or_else(|| invalid("Missing native vector distances"))?;
                if distances.iter().any(|d| d.is_none_or(|v| !v.is_finite())) { Err(invalid("Native vector distances must be finite; check stored vectors and metric"))?; }
                let indices = table.schema().fields().iter().map(|f| batch.schema().index_of(f.name())).collect::<std::result::Result<Vec<_>, _>>()?;
                let batch = batch.project(&indices)?;
                rows += batch.num_rows();
                yield if let Some(p) = &projection { batch.project(p)? } else { batch };
            }
            eprintln!("LANCE_VECTOR {}", serde_json::json!({"pid":std::process::id(),"task":task,"uri":snapshot.uri,"version":snapshot.version,"metric":table.metric,"k":table.k,"rows":rows,"exact":table.nprobes.is_none(),"nprobes":table.nprobes,"prefilter":table.prefilter.is_some(),"scored_relation":table.scored_relation,"native_top_k":table.native_top_k,"sql_bounded_ann":table.sql_bounded_ann}));
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
