//! A tiny read-only custom source. It transports only a fixture ID and
//! projection, never a path, endpoint, or credential.
use std::{fmt, sync::Arc};

use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema, SchemaRef},
        record_batch::RecordBatch,
    },
    catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider},
    common::{plan_err, Result, TableReference},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, TableType},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    },
    scalar::ScalarValue,
};
use query_runtime::ConnectorCodec;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

#[derive(Debug)]
pub struct PartnerTable(pub u8);

#[async_trait]
impl TableProvider for PartnerTable {
    fn schema(&self) -> SchemaRef {
        schema()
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
        Ok(Arc::new(PartnerScan::new(
            self.0,
            projection.cloned().unwrap_or_else(|| vec![0]),
        )?))
    }
}

#[derive(Debug)]
pub struct PartnerRows;
impl TableFunctionImpl for PartnerRows {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        match args.exprs() {
            [Expr::Literal(ScalarValue::Int64(Some(1)), _)] => Ok(Arc::new(PartnerTable(1))),
            _ => plan_err!("partner_rows accepts only the approved fixture ID 1"),
        }
    }
}

#[derive(Debug)]
struct PartnerScan {
    id: u8,
    projection: Vec<usize>,
    properties: Arc<PlanProperties>,
}

impl PartnerScan {
    fn new(id: u8, projection: Vec<usize>) -> Result<Self> {
        if !matches!(projection.as_slice(), [] | [0]) || !matches!(id, 1 | 2) {
            return plan_err!("Invalid demo scan request");
        }
        let schema = Arc::new(schema().project(&projection)?);
        Ok(Self {
            id,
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

impl DisplayAs for PartnerScan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PartnerScan")
    }
}
impl ExecutionPlan for PartnerScan {
    fn name(&self) -> &str {
        "PartnerScan"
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
            return plan_err!("Demo scan must be a leaf");
        }
        Ok(self)
    }
    fn execute(&self, partition: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return plan_err!("Invalid demo scan partition");
        }
        let value = i64::from(self.id);
        let batch = RecordBatch::try_new(
            schema(),
            vec![Arc::new(Int64Array::from(vec![value, value + 2]))],
        )?
        .project(&self.projection)?;
        eprintln!("DEMO_SCAN pid={} source={}", std::process::id(), self.id);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            batch.schema(),
            futures::stream::iter([Ok(batch)]),
        )))
    }
}

pub struct PartnerCodec;
impl ConnectorCodec for PartnerCodec {
    fn encode_table(
        &self,
        _: &TableReference,
        table: &dyn TableProvider,
    ) -> Result<Option<Vec<u8>>> {
        Ok(table
            .downcast_ref::<PartnerTable>()
            .map(|table| vec![table.0]))
    }
    fn decode_table(
        &self,
        bytes: &[u8],
        _: &TableReference,
        _: SchemaRef,
        _: &TaskContext,
    ) -> Result<Arc<dyn TableProvider>> {
        match bytes {
            [id @ (1 | 2)] => Ok(Arc::new(PartnerTable(*id))),
            _ => plan_err!("Invalid demo table payload"),
        }
    }
    fn encode_scan(&self, plan: &dyn ExecutionPlan) -> Result<Option<Vec<u8>>> {
        Ok(plan
            .downcast_ref::<PartnerScan>()
            .map(|scan| vec![scan.id, scan.projection.len() as u8]))
    }
    fn decode_scan(
        &self,
        bytes: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _: &TaskContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match bytes {
            [id, len @ (0 | 1)] if inputs.is_empty() => {
                Ok(Arc::new(PartnerScan::new(*id, vec![0; usize::from(*len)])?))
            }
            _ => plan_err!("Invalid demo scan payload"),
        }
    }
}
