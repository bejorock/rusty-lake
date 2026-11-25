//! Bounded, single-use handle registries and result streaming for query,
//! metadata and prepared-statement tickets.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use arrow_flight::{
    encode::FlightDataEncoderBuilder, error::FlightError, sql::*, FlightDescriptor, FlightEndpoint,
    FlightInfo, Ticket,
};
use datafusion::{
    arrow::{datatypes::SchemaRef, record_batch::RecordBatch},
    dataframe::DataFrame,
};
use futures::StreamExt;
use prost::Message;
use tonic::{Response, Status};

use super::{status::internal, Output, SqlService};

const TTL: Duration = Duration::from_secs(300);
const MAX_HANDLES: usize = 256;

#[derive(Clone)]
pub(super) enum ResultPlan {
    Query(Box<DataFrame>),
    Metadata(RecordBatch),
    Update(String),
}
impl ResultPlan {
    fn schema(&self) -> SchemaRef {
        match self {
            Self::Query(df) => Arc::new(df.schema().as_arrow().clone()),
            Self::Metadata(b) => b.schema(),
            Self::Update(_) => Arc::new(datafusion::arrow::datatypes::Schema::empty()),
        }
    }
}

pub(crate) struct Handle {
    created: Instant,
    plan: ResultPlan,
}

impl SqlService {
    fn insert(map: &Mutex<HashMap<String, Handle>>, plan: ResultPlan) -> Result<String, Status> {
        let mut handles = map
            .lock()
            .map_err(|_| Status::internal("Handle registry poisoned"))?;
        handles.retain(|_, h| h.created.elapsed() < TTL);
        if handles.len() >= MAX_HANDLES {
            return Err(Status::resource_exhausted(
                "Too many pending Flight SQL handles",
            ));
        }
        let id = uuid::Uuid::new_v4().to_string();
        handles.insert(
            id.clone(),
            Handle {
                created: Instant::now(),
                plan,
            },
        );
        Ok(id)
    }

    pub(super) fn info(
        &self,
        plan: ResultPlan,
        descriptor: FlightDescriptor,
    ) -> Result<Response<FlightInfo>, Status> {
        if matches!(plan, ResultPlan::Update(_)) {
            return Err(Status::invalid_argument(
                "Use execute_update for statements without result sets",
            ));
        }
        let schema = plan.schema();
        let id = Self::insert(&self.tickets, plan)?;
        let ticket = TicketStatementQuery {
            statement_handle: id.into(),
        };
        let info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(internal)?
            .with_descriptor(descriptor)
            .with_endpoint(
                FlightEndpoint::new().with_ticket(Ticket::new(ticket.as_any().encode_to_vec())),
            );
        Ok(Response::new(info))
    }

    pub(super) fn prepared(&self, bytes: &[u8]) -> Result<ResultPlan, Status> {
        let id = std::str::from_utf8(bytes)
            .map_err(|_| Status::invalid_argument("Invalid prepared handle"))?;
        let mut handles = self
            .prepared
            .lock()
            .map_err(|_| Status::internal("Handle registry poisoned"))?;
        handles.retain(|_, h| h.created.elapsed() < TTL);
        handles
            .get(id)
            .map(|h| h.plan.clone())
            .ok_or_else(|| Status::not_found("Prepared handle missing or expired"))
    }

    pub(super) fn close_prepared(&self, bytes: &[u8]) -> Result<(), Status> {
        let id = std::str::from_utf8(bytes)
            .map_err(|_| Status::invalid_argument("Invalid prepared handle"))?;
        self.prepared
            .lock()
            .map_err(|_| Status::internal("Handle registry poisoned"))?
            .remove(id);
        Ok(())
    }

    /// Register a prepared statement, returning its dataset/parameter schemas.
    pub(super) async fn create_prepared(
        &self,
        query: ActionCreatePreparedStatementRequest,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let plan = match self.plan(&query.query).await {
            Ok(plan) => plan,
            Err(error) => {
                if self.update_plan(&query.query).await.is_err() {
                    return Err(error);
                }
                ResultPlan::Update(query.query.clone())
            }
        };
        if let ResultPlan::Query(df) = &plan {
            if !df
                .logical_plan()
                .get_parameter_types()
                .map_err(internal)?
                .is_empty()
            {
                return Err(Status::unimplemented("Bound parameters are not supported"));
            }
        }
        let options = datafusion::arrow::ipc::writer::IpcWriteOptions::default();
        let schema = plan.schema();
        let arrow_flight::IpcMessage(dataset_schema) =
            arrow_flight::SchemaAsIpc::new(&schema, &options)
                .try_into()
                .map_err(internal)?;
        let empty = datafusion::arrow::datatypes::Schema::empty();
        let arrow_flight::IpcMessage(parameter_schema) =
            arrow_flight::SchemaAsIpc::new(&empty, &options)
                .try_into()
                .map_err(internal)?;
        let id = Self::insert(&self.prepared, plan)?;
        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: id.into(),
            dataset_schema,
            parameter_schema,
        })
    }

    /// Consume a single-use query ticket.
    pub(super) async fn ticket_output(&self, handle: &[u8]) -> Result<Output, Status> {
        let id = std::str::from_utf8(handle)
            .map_err(|_| Status::invalid_argument("Invalid query ticket"))?;
        let plan = {
            let mut handles = self
                .tickets
                .lock()
                .map_err(|_| Status::internal("Handle registry poisoned"))?;
            handles.retain(|_, h| h.created.elapsed() < TTL);
            handles
                .remove(id)
                .map(|h| h.plan)
                .ok_or_else(|| Status::not_found("Query ticket missing, consumed or expired"))?
        };
        self.output(plan).await
    }

    pub(super) async fn output(&self, plan: ResultPlan) -> Result<Output, Status> {
        let schema = plan.schema();
        let batches: std::pin::Pin<
            Box<dyn futures::Stream<Item = Result<RecordBatch, FlightError>> + Send>,
        > = match plan {
            ResultPlan::Query(df) => {
                let timeout = self.app.execution_timeout;
                let source = tokio::time::timeout(timeout, (*df).execute_stream()).await
                    .map_err(|_| Status::deadline_exceeded("Scheduler unavailable; query not resumed. Submit a new read after scheduler recovery"))?
                    .map_err(internal)?;
                Box::pin(futures::stream::try_unfold(
                    source,
                    move |mut source| async move {
                        match tokio::time::timeout(timeout, source.next()).await {
                        Ok(Some(Ok(batch))) => Ok(Some((batch, source))),
                        Ok(Some(Err(e))) => Err(FlightError::ExternalError(Box::new(e))),
                        Ok(None) => Ok(None),
                        Err(_) => Err(FlightError::from(Status::deadline_exceeded("Scheduler/result stream unavailable; partial reads are not automatically replayed"))),
                    }
                    },
                ))
            }
            ResultPlan::Metadata(batch) => Box::pin(futures::stream::once(async { Ok(batch) })),
            ResultPlan::Update(_) => {
                return Err(Status::invalid_argument("Update has no result stream"))
            }
        };
        let stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batches)
            .map(|r| r.map_err(Status::from));
        Ok(Response::new(Box::pin(stream)))
    }
}
