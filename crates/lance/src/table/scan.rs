use std::{fmt, sync::Arc};

use datafusion::{
    common::Result,
    execution::{SendableRecordBatchStream, TaskContext},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    },
};
use lance_sdk::dataset::builder::DatasetBuilder;

use crate::{external, invalid, storage::ScanStorageHook, storage_options, Snapshot};

/// One global partition per Lance fragment (Ballista 54's task model).
/// Carries identifiers/schema only; datasets and credentials are opened lazily.
#[derive(Debug)]
pub struct LanceScan {
    pub(crate) snapshot: Snapshot,
    pub(crate) projection: Option<Vec<usize>>,
    pub(crate) scan_scope: Option<String>,
    properties: Arc<PlanProperties>,
    storage: Option<ScanStorageHook>,
}

impl LanceScan {
    pub(crate) fn new(
        snapshot: Snapshot,
        projection: Option<Vec<usize>>,
        scan_scope: Option<String>,
    ) -> Result<Self> {
        snapshot.validate()?;
        if let Some(scope) = &scan_scope {
            crate::storage::validate_scan_scope(scope)?;
        }
        let schema = match &projection {
            Some(indices) => snapshot.schema.project(indices)?,
            None => snapshot.schema.clone(),
        };
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::new(schema)),
            Partitioning::UnknownPartitioning(snapshot.fragments.len().max(1)),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            snapshot,
            projection,
            scan_scope,
            properties,
            storage: None,
        })
    }

    pub(crate) fn with_storage(mut self, storage: Option<ScanStorageHook>) -> Self {
        self.storage = storage;
        self
    }
}

impl DisplayAs for LanceScan {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "LanceScan: version={}, fragments={}",
            self.snapshot.version,
            self.snapshot.fragments.len()
        )
    }
}

impl ExecutionPlan for LanceScan {
    fn name(&self) -> &str {
        "LanceScan"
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
            return Err(invalid("LanceScan is a leaf"));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition >= self.snapshot.fragments.len().max(1) {
            return Err(invalid("Lance partition is out of range"));
        }
        let snapshot = self.snapshot.clone();
        let schema = self.schema();
        let output_schema = schema.clone();
        let projection = self.projection.clone();
        let task_id = context.task_id();
        let storage = self.storage.clone();
        let scope = self.scan_scope.clone();
        let stream = async_stream::try_stream! {
            // Check even empty snapshots: an empty fragment list is not authorization.
            let builder = DatasetBuilder::from_uri(&snapshot.uri).with_version(snapshot.version);
            let builder = match (&scope, &storage) {
                (Some(scope), Some(storage)) => storage.configure(builder, scope, &snapshot.uri).await?,
                (None, None) => builder.with_storage_options(storage_options()),
                _ => Err(invalid("Lance scan storage denied"))?,
            };
            if let Some(&fragment_id) = snapshot.fragments.get(partition) {
                let started = std::time::Instant::now();
                let mut rows_read = 0usize;
                let ds = builder.load().await.map_err(external)?;
                if storage.is_some() && !ds.manifest().base_paths.is_empty() {
                    Err(invalid("Lance scan storage denied: external base paths are unsupported"))?;
                }
                if arrow_schema::Schema::from(ds.schema()) != snapshot.schema {
                    Err(invalid("Lance snapshot schema does not match serialized schema"))?;
                }
                let fragment = ds.fragments().iter().find(|f| f.id == fragment_id)
                    .cloned().ok_or_else(|| invalid("Lance fragment missing from pinned snapshot"))?;
                let mut scanner = ds.scan();
                scanner.with_fragments(vec![fragment]);
                // For an empty SQL projection (COUNT(*)), read one real column to
                // retain row counts, then project batches to a zero-column schema.
                let names: Vec<_> = match &projection {
                    Some(indices) if !indices.is_empty() => indices.iter().map(|&i| snapshot.schema.field(i).name().clone()).collect(),
                    Some(_) => snapshot.schema.fields().first().map(|f| vec![f.name().clone()]).unwrap_or_default(),
                    None => snapshot.schema.fields().iter().map(|f| f.name().clone()).collect(),
                };
                scanner.project(&names).map_err(external)?;
                let mut batches = scanner.try_into_stream().await.map_err(external)?;
                use futures::StreamExt;
                while let Some(batch) = batches.next().await {
                    let batch = batch.map_err(external)?;
                    rows_read += batch.num_rows();
                    if projection.as_ref().is_some_and(|p| p.is_empty()) {
                        yield batch.project(&[])?;
                    } else {
                        if batch.schema() != output_schema {
                            Err(invalid("Lance scan returned an unexpected schema"))?;
                        }
                        yield batch;
                    }
                }
                // Completion only: failed/cancelled streams must not look successful.
                // The Ballista task identity includes job/stage/partition/attempt.
                eprintln!("LANCE_SCAN {}", serde_json::json!({
                    "pid": std::process::id(), "task": task_id,
                    "uri": snapshot.uri, "version": snapshot.version,
                    "partition": partition, "fragment": fragment_id,
                    "rows": rows_read, "elapsed_ms": started.elapsed().as_millis()
                }));
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
