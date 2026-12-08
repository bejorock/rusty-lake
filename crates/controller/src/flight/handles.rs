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

use super::{
    extension_access::ReadAdmission, status::internal, user_admin, write_inspection, Output,
    SqlService,
};
use crate::auth::{Caller, UserChange};

const TTL: Duration = Duration::from_secs(300);
const MAX_HANDLES: usize = 256;

#[derive(Clone)]
pub(super) enum ResultPlan {
    Query(Box<DataFrame>),
    Metadata(RecordBatch),
    Update(String),
    UserUpdate(UserChange),
    ShowUsers,
    ShowWriteOperations,
    Protected(Box<(ResultPlan, ReadAdmission)>),
}

impl ResultPlan {
    pub(super) fn protect(self, scope: Option<ReadAdmission>) -> Self {
        match scope {
            Some(scope) => Self::Protected(Box::new((self, scope))),
            None => self,
        }
    }

    fn inner(&self) -> &Self {
        match self {
            Self::Protected(pair) => &pair.0,
            plan => plan,
        }
    }
}
impl ResultPlan {
    fn schema(&self) -> SchemaRef {
        match self {
            Self::Query(df) => Arc::new(df.schema().as_arrow().clone()),
            Self::Metadata(b) => b.schema(),
            Self::Update(_) | Self::UserUpdate(_) => {
                Arc::new(datafusion::arrow::datatypes::Schema::empty())
            }
            Self::ShowUsers => user_admin::user_list_schema(),
            Self::ShowWriteOperations => write_inspection::schema(),
            Self::Protected(pair) => pair.0.schema(),
        }
    }
}

pub(crate) struct Handle {
    created: Instant,
    owner: Option<[u8; 32]>,
    plan: ResultPlan,
}

impl SqlService {
    fn insert(
        &self,
        map: &Mutex<HashMap<String, Handle>>,
        plan: ResultPlan,
        owner: Option<[u8; 32]>,
    ) -> Result<String, Status> {
        let mut handles = map
            .lock()
            .map_err(|_| Status::internal("Handle registry poisoned"))?;
        let register = |is_live: &dyn Fn(&[u8; 32]) -> bool| {
            handles
                .retain(|_, h| h.created.elapsed() < TTL && h.owner.as_ref().is_none_or(is_live));
            if owner.as_ref().is_some_and(|id| !is_live(id)) {
                return Err(Status::unauthenticated(
                    "Flight SQL session ended; reconnect",
                ));
            }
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
                    owner,
                    plan,
                },
            );
            Ok(id)
        };
        match &self.auth {
            Some(auth) => auth.with_live_sessions(register),
            // No auth middleware means no externally supplied owner. Direct
            // handler tests can still attach an owner to exercise isolation.
            None => register(&|_| true),
        }
    }

    pub(super) fn purge_session_handles(&self, owner: [u8; 32]) -> Result<(), Status> {
        for map in [&self.tickets, &self.prepared] {
            map.lock()
                .map_err(|_| Status::internal("Handle registry poisoned"))?
                .retain(|_, handle| handle.owner != Some(owner));
        }
        Ok(())
    }

    pub(super) fn info(
        &self,
        plan: ResultPlan,
        owner: Option<[u8; 32]>,
        descriptor: FlightDescriptor,
    ) -> Result<Response<FlightInfo>, Status> {
        if matches!(plan, ResultPlan::Update(_) | ResultPlan::UserUpdate(_)) {
            return Err(Status::invalid_argument(
                "Use execute_update for statements without result sets",
            ));
        }
        let schema = plan.schema();
        let id = self.insert(&self.tickets, plan, owner)?;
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

    pub(super) fn prepared(
        &self,
        bytes: &[u8],
        owner: Option<[u8; 32]>,
    ) -> Result<ResultPlan, Status> {
        let id = std::str::from_utf8(bytes)
            .map_err(|_| Status::invalid_argument("Invalid prepared handle"))?;
        let mut handles = self
            .prepared
            .lock()
            .map_err(|_| Status::internal("Handle registry poisoned"))?;
        handles.retain(|_, h| h.created.elapsed() < TTL);
        handles
            .get(id)
            .filter(|handle| handle.owner == owner)
            .map(|h| h.plan.clone())
            .ok_or_else(|| Status::not_found("Prepared handle missing or expired"))
    }

    pub(super) fn close_prepared(
        &self,
        bytes: &[u8],
        owner: Option<[u8; 32]>,
    ) -> Result<(), Status> {
        let id = std::str::from_utf8(bytes)
            .map_err(|_| Status::invalid_argument("Invalid prepared handle"))?;
        let mut handles = self
            .prepared
            .lock()
            .map_err(|_| Status::internal("Handle registry poisoned"))?;
        if handles.get(id).is_some_and(|handle| handle.owner == owner) {
            handles.remove(id);
        }
        Ok(())
    }

    /// Register a prepared statement, returning its dataset/parameter schemas.
    pub(super) async fn create_prepared(
        &self,
        query: ActionCreatePreparedStatementRequest,
        caller: Caller,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let plan = if self.app.is_scoped()
            && self.scoped_prepared_updates
            && super::prepared_scoped::is_update(&query.query)?
        {
            self.validate_prepared_dml(&caller, &query.query).await?;
            ResultPlan::Update(query.query.clone())
        } else if self.app.is_scoped() {
            self.plan(&query.query, &caller).await?
        } else if let Some(command) = user_admin::parse(&query.query)? {
            self.plan_user_admin(command, &caller).await?
        } else if self.namespace_preview && self.is_preview_update(&query.query)? {
            ResultPlan::Update(query.query.clone())
        } else if self.namespace_preview {
            self.plan(&query.query, &caller).await?
        } else {
            match self.plan(&query.query, &caller).await {
                Ok(plan) => plan,
                Err(error) => {
                    if self.update_plan(&query.query).await.is_err() {
                        return Err(error);
                    }
                    ResultPlan::Update(query.query.clone())
                }
            }
        };
        if let ResultPlan::Query(df) = plan.inner() {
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
        let parameters = match &plan {
            ResultPlan::UserUpdate(change) => user_admin::parameter_schema(change),
            _ => datafusion::arrow::datatypes::Schema::empty(),
        };
        let arrow_flight::IpcMessage(parameter_schema) =
            arrow_flight::SchemaAsIpc::new(&parameters, &options)
                .try_into()
                .map_err(internal)?;
        let id = self.insert(&self.prepared, plan, caller.session)?;
        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: id.into(),
            dataset_schema,
            parameter_schema,
        })
    }

    /// Consume a single-use query ticket.
    pub(super) async fn ticket_output(
        &self,
        handle: &[u8],
        caller: Caller,
    ) -> Result<Output, Status> {
        let id = std::str::from_utf8(handle)
            .map_err(|_| Status::invalid_argument("Invalid query ticket"))?;
        let plan = {
            let mut handles = self
                .tickets
                .lock()
                .map_err(|_| Status::internal("Handle registry poisoned"))?;
            handles.retain(|_, h| h.created.elapsed() < TTL);
            if !handles
                .get(id)
                .is_some_and(|handle| handle.owner == caller.session)
            {
                return Err(Status::not_found(
                    "Query ticket missing, consumed or expired",
                ));
            }
            handles
                .remove(id)
                .expect("checked under registry lock")
                .plan
        };
        if matches!(plan, ResultPlan::ShowWriteOperations) {
            // The middleware already refreshed this caller's warehouse grants
            // for DoGet. Read the bound local journal now, not at ticket issue.
            return self.output(self.write_operations(&caller)?).await;
        }
        let _gate = self.namespace_gate.read().await;
        self.check_read_plan_locked(&plan, &caller).await?;
        self.output(self.resolve_user_list(plan, &caller).await?)
            .await
    }

    pub(super) async fn check_read_plan(
        &self,
        plan: &ResultPlan,
        caller: &Caller,
    ) -> Result<(), Status> {
        let _gate = self.namespace_gate.read().await;
        self.check_read_plan_locked(plan, caller).await
    }

    async fn check_read_plan_locked(
        &self,
        plan: &ResultPlan,
        caller: &Caller,
    ) -> Result<(), Status> {
        match plan {
            ResultPlan::Protected(pair) => self.recheck_read_admission(&pair.1, caller).await?,
            ResultPlan::ShowWriteOperations => {
                self.require_write_operation_inspection(caller)?;
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) async fn output(&self, plan: ResultPlan) -> Result<Output, Status> {
        let plan = match plan {
            ResultPlan::Protected(pair) => pair.0,
            plan => plan,
        };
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
            ResultPlan::Update(_)
            | ResultPlan::UserUpdate(_)
            | ResultPlan::ShowUsers
            | ResultPlan::ShowWriteOperations
            | ResultPlan::Protected(_) => {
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
