//! Read-only exact/IVF nearest-neighbor table functions over pinned snapshots.
//! One partition delegates global top-k to Lance; no filter pushdown.
use crate::{external, invalid, storage_options, LanceTable, Snapshot};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::{Array, Float32Array},
        record_batch::RecordBatch,
    },
    catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider},
    common::{Result, ScalarValue, TableReference},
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
use lance_sdk::dataset::builder::DatasetBuilder;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, fmt, sync::Arc};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorTable {
    pub(crate) snapshot: Snapshot,
    column: String,
    query: Vec<f32>,
    k: usize,
    metric: String,
    #[serde(default)]
    nprobes: Option<usize>,
}
impl VectorTable {
    pub fn exact(
        table: &LanceTable,
        column: String,
        query: Vec<f32>,
        k: usize,
        metric: String,
    ) -> Result<Self> {
        let result = Self {
            snapshot: table.snapshot.clone(),
            column,
            query,
            k,
            metric,
            nprobes: None,
        };
        result.validate()?;
        Ok(result)
    }
    pub(crate) fn validate(&self) -> Result<()> {
        self.snapshot.validate()?;
        if self.nprobes.is_some_and(|n| !(1..=65_536).contains(&n)) {
            return Err(invalid("ANN nprobes must be from 1 to 65536"));
        }
        let field = self.snapshot.schema.field_with_name(&self.column)?;
        let dimension = match field.data_type() {
            DataType::FixedSizeList(item, size)
                if item.data_type() == &DataType::Float32 && *size > 0 =>
            {
                *size as usize
            }
            _ => {
                return Err(invalid(
                    "Vector search requires a FixedSizeList<Float32, D> column",
                ))
            }
        };
        if self.query.len() != dimension || self.query.iter().any(|v| !v.is_finite()) {
            return Err(invalid("Query vector must match the column dimension and contain only finite Float32 values"));
        }
        if !(1..=10_000).contains(&self.k) {
            return Err(invalid("Vector k must be an integer from 1 to 10000"));
        }
        if !matches!(self.metric.as_str(), "l2" | "cosine" | "dot") {
            return Err(invalid("Vector metric must be l2, cosine or dot"));
        }
        if self.metric == "cosine" && self.query.iter().all(|v| *v == 0.0) {
            return Err(invalid("Cosine query vector must have nonzero norm"));
        }
        if self
            .snapshot
            .schema
            .fields()
            .iter()
            .any(|f| f.name() == "_distance")
        {
            return Err(invalid(
                "Vector search requires a table without an _distance column",
            ));
        }
        Ok(())
    }
}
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
        // Outer WHERE/LIMIT must not change nearest-neighbor candidate selection.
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
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        })
    }
}
impl DisplayAs for VectorExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        // Do not log the potentially sensitive query vector.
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
        let table = self.table.clone();
        let projection = self.projection.clone();
        let schema = self.schema();
        let task = context.task_id();
        let stream = async_stream::try_stream! {
            let snapshot = &table.snapshot;
            let ds = DatasetBuilder::from_uri(&snapshot.uri).with_version(snapshot.version).with_storage_options(storage_options()).load().await.map_err(external)?;
            if Schema::from(ds.schema()) != snapshot.schema { Err(invalid("Vector snapshot schema mismatch"))?; }
            let mut scanner = ds.scan();
            scanner.nearest(&table.column, &Float32Array::from(table.query.clone()), table.k).map_err(external)?;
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
            let mut stream = scanner.try_into_stream().await.map_err(external)?;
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
            eprintln!("LANCE_VECTOR {}", serde_json::json!({"pid":std::process::id(),"task":task,"uri":snapshot.uri,"version":snapshot.version,"metric":table.metric,"k":table.k,"rows":rows,"exact":table.nprobes.is_none(),"nprobes":table.nprobes}));
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
#[derive(Debug)]
struct VectorFunction {
    tables: HashMap<String, Arc<LanceTable>>,
    ann: bool,
}
fn text(expr: &Expr) -> Result<String> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => {
            Ok(s.clone())
        }
        _ => Err(invalid(
            "Vector table, column and metric must be string literals",
        )),
    }
}
fn numeric(value: &ScalarValue) -> Result<f32> {
    let n = match value {
        ScalarValue::Float32(Some(n)) => *n as f64,
        ScalarValue::Float64(Some(n)) => *n,
        ScalarValue::Int64(Some(n)) => *n as f64,
        ScalarValue::UInt64(Some(n)) => *n as f64,
        ScalarValue::Int32(Some(n)) => *n as f64,
        ScalarValue::Decimal128(Some(n), _, scale) => *n as f64 * 10f64.powi(-(*scale as i32)),
        _ => {
            return Err(invalid(
                "Query vector must be a constant numeric array without NULLs",
            ))
        }
    };
    let n = n as f32;
    if !n.is_finite() {
        return Err(invalid(
            "Query vector values must be finite Float32 numbers",
        ));
    }
    Ok(n)
}
fn query_vector(expr: &Expr) -> Result<Vec<f32>> {
    match expr {
        Expr::ScalarFunction(f) if f.name() == "make_array" => f.args.iter().map(|e| match e {
            Expr::Literal(v, _) => numeric(v),
            _ => Err(invalid("Query vector must be a constant numeric array")),
        }).collect(),
        Expr::Literal(value, _) => {
            let array = match value {
                ScalarValue::List(a) if a.len() == 1 && !a.is_null(0) => a.value(0),
                ScalarValue::FixedSizeList(a) if a.len() == 1 && !a.is_null(0) => a.value(0),
                _ => return Err(invalid("Query vector must be a constant numeric array")),
            };
            (0..array.len()).map(|i| numeric(&ScalarValue::try_from_array(&array, i)?)).collect()
        }
        _ => Err(invalid("Query vector must be a constant numeric array; embed expressions are not supported in this slice")),
    }
}
impl TableFunctionImpl for VectorFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let args = args.exprs();
        if !(if self.ann {
            args.len() == 6
        } else {
            matches!(args.len(), 4 | 5)
        }) {
            return Err(invalid(
                "Use vector_search('table','column',[query],k[,'metric']) or vector_search_ann('table','column',[query],k,'metric',nprobes)",
            ));
        }
        let reference = TableReference::parse_str(&text(&args[0])?)
            .resolve(crate::DATABASE, crate::DEFAULT_SCHEMA);
        let key = format!(
            "{}.{}.{}",
            reference.catalog, reference.schema, reference.table
        );
        let table = self
            .tables
            .get(&key)
            .ok_or_else(|| invalid("Vector table does not exist"))?;
        let k = match &args[3] {
            Expr::Literal(ScalarValue::Int64(Some(k)), _) if (1..=10_000).contains(k) => {
                *k as usize
            }
            Expr::Literal(ScalarValue::UInt64(Some(k)), _) if (1..=10_000).contains(k) => {
                *k as usize
            }
            _ => {
                return Err(invalid(
                    "Vector k must be an integer literal from 1 to 10000",
                ))
            }
        };
        let mut provider = VectorTable::exact(
            table,
            text(&args[1])?,
            query_vector(&args[2])?,
            k,
            args.get(4)
                .map(text)
                .transpose()?
                .unwrap_or_else(|| "l2".into()),
        )?;
        if self.ann {
            provider.nprobes = Some(match &args[5] {
                Expr::Literal(ScalarValue::Int64(Some(n)), _) if (1..=65_536).contains(n) => *n as usize,
                Expr::Literal(ScalarValue::UInt64(Some(n)), _) if (1..=65_536).contains(n) => *n as usize,
                _ => return Err(invalid("Use vector_search_ann('table','column',[query],k,'metric',nprobes); nprobes must be from 1 to 65536")),
            });
        }
        provider.validate()?;
        Ok(Arc::new(provider))
    }
}
pub fn register_vector(ctx: &SessionContext, tables: Vec<(String, Arc<LanceTable>)>) {
    let tables: HashMap<_, _> = tables.into_iter().collect();
    ctx.register_udtf(
        "vector_search_ann",
        Arc::new(VectorFunction {
            tables: tables.clone(),
            ann: true,
        }),
    );
    ctx.register_udtf(
        "vector_search",
        Arc::new(VectorFunction { tables, ann: false }),
    );
}
