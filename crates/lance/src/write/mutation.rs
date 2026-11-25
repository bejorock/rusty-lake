//! Single-coordinator mutations executed as DataFusion physical plans on workers.
//! A fixed next-version slot prevents task retries from appending twice or
//! rebasing onto a concurrent commit. Conflicts fail rather than overwrite.
use crate::{external, invalid, storage_options, Snapshot};
use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::UInt64Array,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    common::Result,
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::Expr,
    physical_expr::EquivalenceProperties,
    physical_plan::{
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, Partitioning, PlanProperties,
    },
};
use futures::StreamExt;
use lance_sdk::{
    dataset::{
        builder::DatasetBuilder,
        write::{CommitBuilder, DeleteBuilder, InsertBuilder},
        WriteMode, WriteParams,
    },
    io::ObjectStore,
};
use lance_table::{
    format::{IndexMetadata, Manifest},
    io::commit::{
        CommitError, CommitHandler, ConditionalPutCommitHandler, ManifestLocation,
        ManifestNamingScheme, ManifestWriter, RenameCommitHandler,
    },
};
use std::{fmt, sync::Arc};

#[derive(Debug)]
pub(crate) struct FixedVersionCommit {
    pub(crate) expected: u64,
    pub(crate) inner: Arc<dyn CommitHandler>,
}
#[async_trait]
impl CommitHandler for FixedVersionCommit {
    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    fn propagate_commit_error_after_success(&self) -> bool {
        self.inner.propagate_commit_error_after_success()
    }

    async fn resolve_latest_location(
        &self,
        base: &object_store::path::Path,
        store: &ObjectStore,
    ) -> lance_sdk::Result<ManifestLocation> {
        self.inner.resolve_latest_location(base, store).await
    }

    async fn resolve_version_location(
        &self,
        base: &object_store::path::Path,
        version: u64,
        store: &dyn object_store::ObjectStore,
    ) -> lance_sdk::Result<ManifestLocation> {
        self.inner
            .resolve_version_location(base, version, store)
            .await
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &object_store::path::Path,
        store: &ObjectStore,
        writer: ManifestWriter,
        naming: ManifestNamingScheme,
        transaction: Option<lance_table::format::Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        if manifest.version != self.expected {
            return Err(CommitError::CommitConflict);
        }
        self.inner
            .commit(manifest, indices, base, store, writer, naming, transaction)
            .await
    }
}

#[derive(Debug, Clone)]
pub(crate) enum MutationKind {
    Insert,
    Delete(Expr),
}
#[derive(Debug)]
pub(crate) struct LanceMutation {
    pub snapshot: Snapshot,
    pub kind: MutationKind,
    pub input: Option<Arc<dyn ExecutionPlan>>,
    properties: Arc<PlanProperties>,
}
impl LanceMutation {
    pub fn new(
        snapshot: Snapshot,
        kind: MutationKind,
        input: Option<Arc<dyn ExecutionPlan>>,
    ) -> Result<Self> {
        snapshot.validate()?;
        uuid::Uuid::parse_str(&snapshot.mutation_id).map_err(external)?;
        snapshot
            .version
            .checked_add(1)
            .ok_or_else(|| invalid("Mutation version overflow"))?;
        if matches!(kind, MutationKind::Insert) != input.is_some() {
            return Err(invalid("Invalid mutation inputs"));
        }
        let schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]));
        Ok(Self {
            snapshot,
            kind,
            input,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )),
        })
    }
}
impl DisplayAs for LanceMutation {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "LanceMutation: {:?}, version={}",
            self.kind, self.snapshot.version
        )
    }
}
impl ExecutionPlan for LanceMutation {
    fn name(&self) -> &str {
        "LanceMutation"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.input.iter().collect()
    }
    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input
            .iter()
            .map(|_| Distribution::SinglePartition)
            .collect()
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != self.input.iter().count() {
            return Err(invalid("Invalid mutation child count"));
        }
        Ok(Arc::new(Self::new(
            self.snapshot.clone(),
            self.kind.clone(),
            children.into_iter().next(),
        )?))
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(invalid("Mutation coordinator requires partition zero"));
        }
        let snapshot = self.snapshot.clone();
        let kind = self.kind.clone();
        let input = self.input.clone();
        let schema = self.schema();
        let output_schema = schema.clone();
        let stream = async_stream::try_stream! {
            let inner: Arc<dyn CommitHandler> = if snapshot.uri.starts_with("s3://") { Arc::new(ConditionalPutCommitHandler) } else { Arc::new(RenameCommitHandler) };
            #[cfg(feature = "recovery-test-hooks")]
            let inner = crate::recovery_test_hooks::wrap(inner, &snapshot.uri);
            let handler = Arc::new(FixedVersionCommit { expected: snapshot.version + 1, inner });
            let latest = DatasetBuilder::from_uri(&snapshot.uri).with_storage_options(storage_options()).load().await.map_err(external)?;
            let mut replay = None;
            if latest.version_id() > snapshot.version {
                let transaction = latest.read_transaction_by_version(snapshot.version + 1).await.map_err(external)?;
                if let Some(tx) = transaction.filter(|tx| tx.transaction_properties.as_ref().and_then(|p| p.get("erica.mutation_id")) == Some(&snapshot.mutation_id)) {
                    replay = Some(tx.transaction_properties.as_ref().and_then(|p| p.get("erica.rows")).ok_or_else(|| invalid("Missing mutation row count"))?.parse::<u64>().map_err(external)?);
                } else { Err(crate::outcome::conflict("Concurrent table change: replan the mutation"))?; }
            }
            let rows = if let Some(rows) = replay { rows } else {
                let dataset = Arc::new(DatasetBuilder::from_uri(&snapshot.uri).with_storage_options(storage_options()).with_version(snapshot.version).with_commit_handler(handler.clone()).load().await.map_err(external)?);
                if arrow_schema::Schema::from(dataset.schema()) != snapshot.schema { Err(invalid("Mutation schema changed"))?; }
                let (mut transaction, rows) = match kind {
                    MutationKind::Insert => {
                        let input = input.ok_or_else(|| invalid("Insert requires input"))?;
                        if input.properties().partitioning.partition_count() != 1 { Err(invalid("Insert input must be single partition"))?; }
                        let mut source = input.execute(0, context.clone())?;
                        let input_schema = source.schema();
                        let count = Arc::new(std::sync::atomic::AtomicU64::new(0));
                        let counter = count.clone();
                        let output = async_stream::try_stream! {
                            while let Some(batch) = source.next().await {
                                let batch = batch?;
                                for (field, column) in snapshot.schema.fields().iter().zip(batch.columns()) {
                                    if !field.is_nullable() && column.null_count() != 0 { Err(invalid("NULL in non-nullable insert column"))?; }
                                }
                                counter.fetch_add(batch.num_rows() as u64, std::sync::atomic::Ordering::Relaxed);
                                yield batch;
                            }
                        };
                        let source: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(input_schema, output));
                        let params = WriteParams { mode: WriteMode::Append, ..Default::default() };
                        let tx = InsertBuilder::new(dataset.clone()).with_params(&params).execute_uncommitted_stream(source).await.map_err(external)?;
                        (tx, count.load(std::sync::atomic::Ordering::Relaxed))
                    }
                    MutationKind::Delete(predicate) => {
                        let staged = DeleteBuilder::from_expr(dataset.clone(), predicate).execute_uncommitted().await.map_err(external)?;
                        (staged.transaction, staged.num_deleted_rows)
                    }
                };
                // Preserve Lance's unique per-attempt transaction UUID, so
                // simultaneous retries never overwrite each other's txn file.
                transaction.transaction_properties = Some(Arc::new([
                    ("erica.rows".to_owned(), rows.to_string()),
                    ("erica.mutation_id".to_owned(), snapshot.mutation_id.clone()),
                ].into()));
                // Even a no-op commit records its identity so replay cannot
                // apply a predicate to a different snapshot later.
                CommitBuilder::new(dataset).with_commit_handler(handler).with_max_retries(0).execute(transaction).await.map_err(crate::outcome::write_error)?;
                rows
            };
            eprintln!("LANCE_MUTATION {}", serde_json::json!({"pid":std::process::id(),"task":context.task_id(),"uri":snapshot.uri,"read_version":snapshot.version,"mutation_id":snapshot.mutation_id,"rows":rows,"replayed":replay.is_some()}));
            yield RecordBatch::try_new(output_schema, vec![Arc::new(UInt64Array::from(vec![rows]))])?;
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
