//! Table-wide native Lance search and index operations. One Ballista partition
//! deliberately leaves corpus statistics and ranking to Lance itself.
#[cfg(test)]
#[path = "index_recovery_tests.rs"]
mod index_recovery_tests;
use crate::{external, invalid, storage_options, LanceTable, Snapshot};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::arrow::{
    array::{StringArray, UInt64Array},
    record_batch::RecordBatch,
};
use datafusion::{
    catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider},
    common::{Result, ScalarValue},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, TableType},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    },
    prelude::SessionContext,
};
use lance_index::{
    optimize::OptimizeOptions,
    scalar::{inverted::query::MatchQuery, FullTextSearchQuery, InvertedIndexParams},
    IndexType,
};
use lance_sdk::{dataset::builder::DatasetBuilder, index::DatasetIndexExt};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
    sync::Arc,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Operation {
    Search {
        column: String,
        query: String,
        #[serde(default)]
        fuzziness: u32,
    },
    List,
    ListVector,
    CreateVector {
        column: String,
        name: String,
        partitions: usize,
        metric: String,
    },
    Create {
        column: String,
        name: String,
    },
    DropVector {
        name: String,
    },
    OptimizeVector {
        name: String,
    },
    Drop {
        name: String,
    },
    Optimize {
        name: String,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FtsTable {
    pub(crate) snapshot: Snapshot,
    pub(crate) operation: Operation,
    #[serde(default)]
    pub(crate) creation_transaction: Option<String>,
}
impl FtsTable {
    fn new(snapshot: Snapshot, operation: Operation) -> Result<Self> {
        snapshot.validate()?;
        match &operation {
            Operation::Search {
                column,
                query,
                fuzziness,
            } => {
                if *fuzziness > 2 {
                    return Err(invalid(
                        "FTS fuzziness must be an integer literal from 0 to 2",
                    ));
                }
                if query.trim().is_empty() {
                    return Err(invalid("FTS query must not be empty"));
                }
                Self::text_column(&snapshot, column)?;
                if snapshot
                    .schema
                    .fields()
                    .iter()
                    .any(|f| f.name() == "_score")
                {
                    return Err(invalid("FTS requires a table without an _score column"));
                }
            }
            Operation::CreateVector {
                column,
                name,
                partitions,
                metric,
            } => {
                Self::index_name(name)?;
                let field = snapshot.schema.field_with_name(column)?;
                if !matches!(field.data_type(), DataType::FixedSizeList(item, d) if item.data_type() == &DataType::Float32 && *d > 0)
                {
                    return Err(invalid(
                        "Vector index requires a FixedSizeList<Float32, D> column",
                    ));
                }
                if !(1..=65_536).contains(partitions)
                    || !matches!(metric.as_str(), "l2" | "cosine" | "dot")
                {
                    return Err(invalid("IVF_FLAT requires num_partitions from 1 to 65536 and metric l2, cosine or dot"));
                }
            }
            Operation::Create { column, name } => {
                Self::text_column(&snapshot, column)?;
                Self::index_name(name)?;
            }
            Operation::Drop { name }
            | Operation::Optimize { name }
            | Operation::DropVector { name }
            | Operation::OptimizeVector { name } => Self::index_name(name)?,
            Operation::List | Operation::ListVector => {}
        }
        let mut snapshot = snapshot;
        if !snapshot.fixed_mutation_id {
            snapshot.mutation_id = uuid::Uuid::new_v4().to_string();
        }
        Ok(Self {
            snapshot,
            operation,
            creation_transaction: None,
        })
    }
    fn text_column(snapshot: &Snapshot, name: &str) -> Result<()> {
        let field = snapshot.schema.field_with_name(name)?;
        if !matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8) {
            return Err(invalid("FTS column must be a text column"));
        }
        Ok(())
    }
    fn index_name(name: &str) -> Result<()> {
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(invalid(
                "Index name must contain letters, digits or underscores",
            ));
        }
        Ok(())
    }
    pub fn create(table: &LanceTable, column: String, name: String) -> Result<Self> {
        Self::new(table.snapshot.clone(), Operation::Create { column, name })
    }
    pub fn create_vector(
        table: &LanceTable,
        column: String,
        name: String,
        partitions: usize,
        metric: String,
    ) -> Result<Self> {
        Self::new(
            table.snapshot.clone(),
            Operation::CreateVector {
                column,
                name,
                partitions,
                metric,
            },
        )
    }
    pub fn drop_vector_index(table: &LanceTable, name: String) -> Result<Self> {
        Self::new(table.snapshot.clone(), Operation::DropVector { name })
    }
    pub fn optimize_vector_index(table: &LanceTable, name: String) -> Result<Self> {
        Self::new(table.snapshot.clone(), Operation::OptimizeVector { name })
    }
    pub fn drop_index(table: &LanceTable, name: String) -> Result<Self> {
        Self::new(table.snapshot.clone(), Operation::Drop { name })
    }
    pub fn optimize(table: &LanceTable, name: String) -> Result<Self> {
        Self::new(table.snapshot.clone(), Operation::Optimize { name })
    }
    pub(crate) fn is_write(&self) -> bool {
        matches!(
            self.operation,
            Operation::Create { .. }
                | Operation::CreateVector { .. }
                | Operation::Drop { .. }
                | Operation::Optimize { .. }
                | Operation::DropVector { .. }
                | Operation::OptimizeVector { .. }
        )
    }
    pub(crate) fn validate(&self) -> Result<()> {
        Self::new(self.snapshot.clone(), self.operation.clone()).map(|_| ())
    }
}
#[async_trait]
impl TableProvider for FtsTable {
    fn schema(&self) -> SchemaRef {
        Arc::new(match &self.operation {
            Operation::Search { .. } => {
                let mut fields = self.snapshot.schema.fields().to_vec();
                fields.push(Arc::new(Field::new("_score", DataType::Float32, true)));
                Schema::new(fields)
            }
            Operation::List | Operation::ListVector => Schema::new(vec![
                Field::new("index_name", DataType::Utf8, false),
                Field::new("columns", DataType::Utf8, false),
                Field::new("table_version", DataType::UInt64, false),
                Field::new("indexed_rows", DataType::UInt64, false),
                Field::new("unindexed_rows", DataType::UInt64, false),
                Field::new("indexed_fragments", DataType::UInt64, false),
                Field::new("unindexed_fragments", DataType::UInt64, false),
            ]),
            _ => Schema::new(vec![Field::new("count", DataType::UInt64, false)]),
        })
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(FtsExec::new(self.clone(), projection.cloned())?))
    }
}
#[derive(Debug)]
pub(crate) struct FtsExec {
    pub table: FtsTable,
    pub projection: Option<Vec<usize>>,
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
            properties,
        })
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
    fn execute_with_handler(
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
        let stream = async_stream::try_stream! {
            let snapshot = &table.snapshot;
            let writing = table.is_write();
            let mut builder = DatasetBuilder::from_uri(&snapshot.uri).with_version(snapshot.version).with_storage_options(storage_options());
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
                    kind: crate::WriteKind::Index, uri: snapshot.uri.clone(), read_version: snapshot.version,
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
                Operation::List | Operation::ListVector => {
                    let batch = index_coverage(&ds, table.schema(), matches!(table.operation, Operation::ListVector)).await?;
                    rows = batch.num_rows(); yield if let Some(p) = &projection { batch.project(p)? } else { batch };
                }
                op => {
                    if let Operation::DropVector { name } | Operation::OptimizeVector { name } = op {
                        if !ds.load_indices().await.map_err(external)?.iter().any(|i| &i.name == name && i.index_details.as_ref().is_some_and(|d| d.type_url.ends_with("VectorIndexDetails"))) {
                            Err(invalid("Named vector index does not exist"))?;
                        }
                    }
                    let properties = HashMap::from([
                        ("erica.index_operation_id".to_owned(), snapshot.mutation_id.clone()),
                        ("erica.rows".to_owned(), "0".to_owned()),
                    ]);
                    match op {
                        Operation::CreateVector { column, name, partitions, metric } => {
                            // Lance 14 selects the first column index, even when another
                            // has the requested metric. Segment pinning would suppress
                            // uncovered-row fallback, so allow one vector index per column.
                            let id = ds.schema().field(column).ok_or_else(|| invalid("Missing vector column"))?.id;
                            if ds.load_indices().await.map_err(external)?.iter().any(|i| i.fields.first() == Some(&id) && i.index_details.as_ref().is_some_and(|d| d.type_url.ends_with("VectorIndexDetails"))) {
                                Err(invalid("This column already has a vector index; drop it before creating another"))?;
                            }
                            let params = lance_sdk::index::vector::VectorIndexParams::ivf_flat(*partitions, metric.as_str().try_into().map_err(external)?);
                            ds.create_index_builder(&[column.as_str()], IndexType::Vector, &params)
                                .name(name.clone()).replace(false).transaction_properties(properties.clone()).await.map_err(crate::outcome::write_error)?;
                        }
                        Operation::Create { column, name } => {
                            ds.create_index_builder(&[column.as_str()], IndexType::Inverted, &InvertedIndexParams::default().with_position(true))
                                .name(name.clone()).replace(false).transaction_properties(properties.clone()).await.map_err(crate::outcome::write_error)?;
                        }
                        Operation::Drop { name } | Operation::DropVector { name } => {
                            use lance_table::transaction::{Operation as TxOperation, Transaction};
                            let indices = ds.load_indices().await.map_err(external)?.iter().filter(|index| &index.name == name).cloned().collect::<Vec<_>>();
                            if indices.is_empty() { Err(invalid("Index does not exist"))?; }
                            let mut tx = Transaction::new(snapshot.version, TxOperation::CreateIndex { new_indices: vec![], removed_indices: indices }, None);
                            tx.transaction_properties = Some(Arc::new(properties.clone()));
                            lance_sdk::dataset::write::CommitBuilder::new(Arc::new(ds.clone())).with_max_retries(0).execute(tx).await.map_err(crate::outcome::write_error)?;
                        }
                        Operation::Optimize { name } | Operation::OptimizeVector { name } => {
                            if !ds.load_indices().await.map_err(external)?.iter().any(|i| &i.name == name) { Err(invalid("Index does not exist"))?; }
                            ds.optimize_indices(&OptimizeOptions::new().index_names(vec![name.clone()]).transaction_properties(properties.clone())).await.map_err(crate::outcome::write_error)?;
                            // Native optimization can succeed without a commit. Record that
                            // success in the SAME guarded slot so it too is recoverable.
                            if ds.version_id() == snapshot.version {
                                use lance_table::transaction::{Operation as TxOperation, Transaction};
                                let mut tx = Transaction::new(snapshot.version, TxOperation::Append { fragments: vec![] }, None);
                                tx.transaction_properties = Some(Arc::new(properties));
                                lance_sdk::dataset::write::CommitBuilder::new(Arc::new(ds.clone())).with_max_retries(0).execute(tx).await.map_err(crate::outcome::write_error)?;
                            }
                        }
                        _ => unreachable!(),
                    }
                    let batch = RecordBatch::try_new(table.schema(), vec![Arc::new(UInt64Array::from(vec![0]))])?;
                    yield if let Some(p) = &projection { batch.project(p)? } else { batch };
                }
            }
            eprintln!("LANCE_FTS {}", serde_json::json!({"pid":std::process::id(),"task":task,"uri":snapshot.uri,"version":snapshot.version,"operation":format!("{:?}", table.operation),"rows":rows}));
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
/// Snapshot-local, read-only coverage. Union segment bitmaps so optimized/delta
/// indexes produce one row per logical name and never count a fragment twice.
/// Avoid index_statistics: its legacy-metadata fallback can commit a migration.
async fn index_coverage(
    ds: &lance_sdk::Dataset,
    schema: SchemaRef,
    vector_only: bool,
) -> Result<RecordBatch> {
    let mut indices = BTreeMap::<String, (BTreeSet<String>, BTreeSet<u32>)>::new();
    for index in ds.load_indices().await.map_err(external)?.iter() {
        if vector_only
            && !index
                .index_details
                .as_ref()
                .is_some_and(|d| d.type_url.ends_with("VectorIndexDetails"))
        {
            continue;
        }
        let (columns, covered) = indices.entry(index.name.clone()).or_default();
        for id in &index.fields {
            let field = ds
                .schema()
                .field_by_id(*id)
                .ok_or_else(|| invalid("Index references an unknown column"))?;
            columns.insert(field.name.clone());
        }
        let fragments = index
            .fragment_bitmap
            .as_ref()
            .ok_or_else(|| invalid("Index coverage unavailable: missing fragment metadata"))?;
        covered.extend(fragments.iter());
    }
    // count_rows(None) subtracts deletion vectors, including deleted indexed rows.
    let mut fragments = Vec::new();
    if !indices.is_empty() {
        for fragment in ds.get_fragments() {
            let id = u32::try_from(fragment.id()).map_err(external)?;
            let rows = fragment.count_rows(None).await.map_err(external)? as u64;
            fragments.push((id, rows));
        }
    }
    let mut names = Vec::new();
    let mut columns = Vec::new();
    let mut indexed_rows = Vec::new();
    let mut unindexed_rows = Vec::new();
    let mut indexed_fragments = Vec::new();
    let mut unindexed_fragments = Vec::new();
    for (name, (fields, covered)) in indices {
        names.push(name);
        columns.push(fields.into_iter().collect::<Vec<_>>().join(","));
        let (mut ir, mut ur, mut inf, mut unf) = (0u64, 0u64, 0u64, 0u64);
        for (id, rows) in &fragments {
            if covered.contains(id) {
                ir += rows;
                inf += 1;
            } else {
                ur += rows;
                unf += 1;
            }
        }
        indexed_rows.push(ir);
        unindexed_rows.push(ur);
        indexed_fragments.push(inf);
        unindexed_fragments.push(unf);
    }
    let versions = vec![ds.version_id(); names.len()];
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(names)),
            Arc::new(StringArray::from(columns)),
            Arc::new(UInt64Array::from(versions)),
            Arc::new(UInt64Array::from(indexed_rows)),
            Arc::new(UInt64Array::from(unindexed_rows)),
            Arc::new(UInt64Array::from(indexed_fragments)),
            Arc::new(UInt64Array::from(unindexed_fragments)),
        ],
    )?)
}

#[derive(Debug)]
struct FtsFunction {
    tables: HashMap<String, Snapshot>,
    list: bool,
}
impl TableFunctionImpl for FtsFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs();
        if !(if self.list {
            exprs.len() == 1
        } else {
            matches!(exprs.len(), 3 | 4)
        }) {
            return Err(invalid(
                "Use fts_search('table','column','query'[, fuzziness]) or fts_indexes('table')",
            ));
        }
        let fuzziness = match exprs.get(3) {
            None => 0,
            Some(Expr::Literal(ScalarValue::Int64(Some(n)), _)) if (0..=2).contains(n) => *n as u32,
            Some(Expr::Literal(ScalarValue::UInt64(Some(n)), _)) if *n <= 2 => *n as u32,
            _ => {
                return Err(invalid(
                    "FTS fuzziness must be an integer literal from 0 to 2",
                ))
            }
        };
        let values = exprs
            .iter()
            .take(if self.list { 1 } else { 3 })
            .map(|e| match e {
                Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => {
                    Ok(s.clone())
                }
                _ => Err(invalid("FTS arguments must be string literals")),
            })
            .collect::<Result<Vec<_>>>()?;
        let reference = datafusion::common::TableReference::parse_str(&values[0])
            .resolve(crate::DATABASE, crate::DEFAULT_SCHEMA);
        let key = format!(
            "{}.{}.{}",
            reference.catalog, reference.schema, reference.table
        );
        let snapshot = self
            .tables
            .get(&key)
            .ok_or_else(|| invalid("FTS table does not exist"))?
            .clone();
        let operation = if self.list {
            Operation::List
        } else {
            Operation::Search {
                column: values[1].clone(),
                query: values[2].clone(),
                fuzziness,
            }
        };
        Ok(Arc::new(FtsTable::new(snapshot, operation)?))
    }
}
#[derive(Debug)]
struct VectorIndexes {
    tables: HashMap<String, Snapshot>,
}
impl TableFunctionImpl for VectorIndexes {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let base = FtsFunction {
            tables: self.tables.clone(),
            list: true,
        }
        .call_with_args(args)?;
        let table = base
            .downcast_ref::<FtsTable>()
            .ok_or_else(|| invalid("Invalid vector index provider"))?;
        Ok(Arc::new(FtsTable::new(
            table.snapshot.clone(),
            Operation::ListVector,
        )?))
    }
}
/// Register query-only functions over this session's pinned catalog snapshots.
pub fn register_fts(ctx: &SessionContext, tables: Vec<(String, Arc<LanceTable>)>) {
    let tables: HashMap<_, _> = tables
        .into_iter()
        .map(|(name, table)| (name, table.snapshot.clone()))
        .collect();
    ctx.register_udtf(
        "fts_search",
        Arc::new(FtsFunction {
            tables: tables.clone(),
            list: false,
        }),
    );
    ctx.register_udtf(
        "fts_indexes",
        Arc::new(FtsFunction {
            tables: tables.clone(),
            list: true,
        }),
    );
    ctx.register_udtf("vector_indexes", Arc::new(VectorIndexes { tables }));
}
