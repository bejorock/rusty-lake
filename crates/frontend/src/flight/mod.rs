//! Flight SQL transport using Apache Arrow's official server trait and encoder.
//! Query tickets pin a planned DataFrame, not SQL text that could resolve to a
//! different snapshot later. Tickets are random, bounded, expiring and single-use.
//!
//! The trait implementation lives here; handler bodies are grouped into child
//! modules by concern (`handles`, `write`, `ingest`, `metadata`).
mod handles;
mod ingest;
mod metadata;
mod status;
mod write;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use arrow_flight::{
    flight_service_server::FlightService,
    sql::{server::FlightSqlService, *},
    FlightDescriptor, FlightInfo, Ticket,
};
use tonic::{Request, Response, Status};

use crate::configuration::App;
use handles::Handle;

type Output = Response<<SqlService as FlightService>::DoGetStream>;

/// Served Flight SQL state. Handles are per-process and expire; every write is
/// serialized per destination lane before any catalog snapshot is loaded.
#[derive(Clone)]
pub(crate) struct SqlService {
    pub(super) app: App,
    pub(super) tickets: Arc<Mutex<HashMap<String, Handle>>>,
    pub(super) prepared: Arc<Mutex<HashMap<String, Handle>>>,
    pub(super) writes: crate::control::writes::WriteLanes,
    pub(super) namespace_gate: Arc<tokio::sync::RwLock<()>>,
}

impl SqlService {
    pub(crate) fn new(app: App) -> Self {
        Self {
            app,
            tickets: Default::default(),
            prepared: Default::default(),
            writes: Default::default(),
            namespace_gate: Default::default(),
        }
    }
}

#[tonic::async_trait]
impl FlightSqlService for SqlService {
    type FlightService = Self;

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}

    async fn do_put_statement_update(
        &self,
        command: CommandStatementUpdate,
        request: Request<arrow_flight::sql::server::PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        self.update_statement(command, request).await
    }

    async fn do_put_statement_ingest(
        &self,
        command: CommandStatementIngest,
        request: Request<arrow_flight::sql::server::PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        self.ingest_statement(command, request).await
    }

    async fn do_put_prepared_statement_update(
        &self,
        command: CommandPreparedStatementUpdate,
        request: Request<arrow_flight::sql::server::PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        self.prepared_update(command, request).await
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        if query.transaction_id.is_some() {
            return Err(Status::unimplemented("Transactions are not supported"));
        }
        self.info(self.plan(&query.query).await?, request.into_inner())
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.ticket_output(&ticket.statement_handle).await
    }

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        _request: Request<arrow_flight::Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        if query.transaction_id.is_some() {
            return Err(Status::unimplemented("Transactions are not supported"));
        }
        self.create_prepared(query).await
    }

    async fn get_flight_info_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.info(
            self.prepared(&query.prepared_statement_handle)?,
            request.into_inner(),
        )
    }

    async fn do_action_close_prepared_statement(
        &self,
        query: ActionClosePreparedStatementRequest,
        _request: Request<arrow_flight::Action>,
    ) -> Result<(), Status> {
        self.close_prepared(&query.prepared_statement_handle)
    }

    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.info(self.catalogs(query).await?, request.into_inner())
    }
    async fn do_get_catalogs(
        &self,
        query: CommandGetCatalogs,
        _request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.output(self.catalogs(query).await?).await
    }
    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.info(self.schemas(query).await?, request.into_inner())
    }
    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        _request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.output(self.schemas(query).await?).await
    }
    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.info(self.tables(query).await?, request.into_inner())
    }
    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        _request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.output(self.tables(query).await?).await
    }
    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.info(self.table_types(query).await?, request.into_inner())
    }
    async fn do_get_table_types(
        &self,
        query: CommandGetTableTypes,
        _request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.output(self.table_types(query).await?).await
    }
    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.info(self.sql_info(query).await?, request.into_inner())
    }
    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        _request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.output(self.sql_info(query).await?).await
    }
}
