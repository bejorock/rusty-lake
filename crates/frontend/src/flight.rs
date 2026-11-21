//! Flight SQL transport using Apache Arrow's official server trait and encoder.
//! Query tickets pin a planned DataFrame, not SQL text that could resolve to a
//! different snapshot later. Tickets are random, bounded, expiring and single-use.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use arrow_flight::{
    encode::FlightDataEncoderBuilder,
    error::FlightError,
    flight_service_server::FlightService,
    sql::{metadata::SqlInfoDataBuilder, server::FlightSqlService, *},
    FlightDescriptor, FlightEndpoint, FlightInfo, Ticket,
};
use datafusion::{
    arrow::{datatypes::SchemaRef, record_batch::RecordBatch},
    dataframe::DataFrame,
};
use futures::StreamExt;
use prost::Message;
use tonic::{Request, Response, Status};

use crate::{read_query, App};

const TTL: Duration = Duration::from_secs(300);
const MAX_HANDLES: usize = 256;

type Output = Response<<SqlService as FlightService>::DoGetStream>;

#[derive(Clone)]
enum ResultPlan {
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
struct Handle {
    created: Instant,
    plan: ResultPlan,
}

#[derive(Clone)]
pub(crate) struct SqlService {
    app: App,
    tickets: Arc<Mutex<HashMap<String, Handle>>>,
    prepared: Arc<Mutex<HashMap<String, Handle>>>,
    writes: crate::writes::WriteLanes,
    namespace_gate: Arc<tokio::sync::RwLock<()>>,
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

    async fn plan(&self, sql: &str) -> Result<ResultPlan, Status> {
        let ctx = self.app.session().await.map_err(internal)?;
        Ok(ResultPlan::Query(Box::new(
            read_query(&ctx, sql)
                .await
                .map_err(|e| Status::invalid_argument(e.to_string()))?,
        )))
    }

    async fn update_plan(&self, sql: &str) -> Result<(), Status> {
        if crate::management::ddl_plan(&self.app.catalog, sql)
            .await
            .is_ok()
        {
            return Ok(());
        }
        let ctx = self.app.session().await.map_err(internal)?;
        if crate::fts::is_index_statement(sql) {
            return crate::fts::plan(&ctx, sql).await.map(|_| ());
        }
        crate::management::mutation_plan(&ctx, sql)
            .await
            .map(|_| ())
    }

    async fn execute_update(&self, sql: &str, request_id: Option<String>) -> Result<i64, Status> {
        if let Some(id) = request_id.as_deref() {
            if let Some(rows) = self.app.journal.request_result(id, sql).await? {
                return Ok(rows);
            }
        }
        // No session/catalog snapshot until the destination lane is held.
        let key = crate::writes::target(sql)?;
        let ddl = crate::management::ddl_plan(&self.app.catalog, sql)
            .await
            .is_ok();
        let (shared, exclusive) = if key.is_some() && !ddl {
            (Some(self.namespace_gate.clone().read_owned().await), None)
        } else {
            (None, Some(self.namespace_gate.clone().write_owned().await))
        };
        let guard = match key.as_ref() {
            Some(key) => {
                let guard = self.writes.acquire(key.clone()).await?;
                self.app.journal.admit(key).await?;
                Some(guard)
            }
            None => {
                self.app.journal.admit_namespace_change().await?;
                None
            }
        };
        let service = self.clone();
        let sql = sql.to_owned();
        // Once submitted, disconnecting the caller must not release its lane
        // while Ballista is still working. Dropping a JoinHandle detaches it.
        tokio::spawn(async move {
            let (_guard, _shared, _exclusive) = (guard, shared, exclusive);
            if let Some(id) = request_id.as_deref() {
                if let Some(rows) = service.app.journal.request_result(id, &sql).await? {
                    return Ok(rows);
                }
            }
            service.execute_update_inner(&sql, request_id).await
        })
        .await
        .map_err(write_status)?
    }

    async fn execute_update_inner(
        &self,
        sql: &str,
        request_id: Option<String>,
    ) -> Result<i64, Status> {
        if crate::management::ddl_plan(&self.app.catalog, sql)
            .await
            .is_ok()
        {
            self.app.journal.admit_namespace_change().await?;
            let (change, reader) =
                crate::management::catalog_change(&self.app.catalog, sql).await?;
            let intent = lance::prepare_catalog_write(self.app.catalog.root())
                .await
                .map_err(internal)?;
            lance::validate_catalog_change(&intent, &change)
                .await
                .map_err(internal)?;
            let key = crate::writes::target(sql)?
                .unwrap_or_else(|| ["erica".into(), "system".into(), "namespace_ddl".into()]);
            let op = self
                .app
                .journal
                .begin_request(key, sql, intent.clone(), request_id)
                .await?;
            let rows = lance::publish_catalog_change(
                &intent,
                &change,
                reader,
                lance::WriteOptions::default(),
            )
            .await
            .map_err(|e| operation_error(&op.id, e))?;
            let rows = i64::try_from(rows).map_err(|e| operation_error(&op.id, e))?;
            self.app
                .journal
                .committed(&op.id, rows)
                .await
                .map_err(|e| operation_error(&op.id, e))?;
            return Ok(rows);
        }
        let ctx = self.app.session().await.map_err(internal)?;
        let plan = if crate::fts::is_index_statement(sql) {
            crate::fts::plan(&ctx, sql).await?
        } else {
            crate::management::mutation_plan(&ctx, sql).await?
        };
        let (plan, intent) = lance::prepare_write(plan).await.map_err(internal)?;
        let intent = intent.ok_or_else(|| Status::internal("Cannot track write target"))?;
        let key =
            crate::writes::target(sql)?.ok_or_else(|| Status::internal("Missing destination"))?;
        let operation = self
            .app
            .journal
            .begin_request(key, sql, intent, request_id)
            .await?;
        // The durable pending record exists before any remote execution.
        let result = tokio::time::timeout(self.app.execution_timeout, async {
            let batches = ctx
                .execute_logical_plan(plan)
                .await
                .map_err(write_status)?
                .collect()
                .await
                .map_err(write_status)?;
            mutation_rows(batches)
        }).await.unwrap_or_else(|_| Err(Status::deadline_exceeded("Scheduler/execution deadline exceeded; reconcile or fence the recorded write, never blindly resubmit")));
        match result {
            Ok(rows) => {
                self.app
                    .journal
                    .committed(&operation.id, rows)
                    .await
                    .map_err(|e| operation_error(&operation.id, e))?;
                Ok(rows)
            }
            Err(error) => {
                // A matching durable transaction can resolve a lost reply.
                // A conflict/absence cannot prove all old attempts stopped.
                self.app
                    .journal
                    .reconcile(Some(&operation.key))
                    .await
                    .map_err(|e| operation_error(&operation.id, e))?;
                if let Some(resolved) = self
                    .app
                    .journal
                    .operations()
                    .await?
                    .into_iter()
                    .find(|op| op.id == operation.id && op.state == "committed")
                {
                    return Ok(resolved.rows.expect("committed result"));
                }
                // Scheduler job graphs are volatile. Recover the WRITE outcome
                // through its immutable Lance slot, not by resubmitting the job.
                if let Ok(resolved) = self.app.journal.recover(&operation.id).await {
                    if resolved.state == "committed" {
                        return Ok(resolved.rows.expect("committed"));
                    }
                    if resolved.state == "fenced" {
                        let mut status = Status::aborted(format!("Operation {} was fenced without publication after execution failure; the old task cannot commit", operation.id));
                        status
                            .metadata_mut()
                            .insert("erica-operation-id", operation.id.parse().expect("UUID"));
                        return Err(status);
                    }
                }
                Err(operation_error(&operation.id, error))
            }
        }
    }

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

    fn info(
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

    fn prepared(&self, bytes: &[u8]) -> Result<ResultPlan, Status> {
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

    async fn output(&self, plan: ResultPlan) -> Result<Output, Status> {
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

    async fn catalogs(&self, query: CommandGetCatalogs) -> Result<ResultPlan, Status> {
        let mut builder = query.into_builder();
        for database in self.app.catalog.database_names().await.map_err(internal)? {
            builder.append(database);
        }
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }
    async fn schemas(&self, query: CommandGetDbSchemas) -> Result<ResultPlan, Status> {
        let mut builder = query.into_builder();
        for database in self.app.catalog.database_names().await.map_err(internal)? {
            let scoped = self
                .app
                .catalog
                .for_database(&database)
                .await
                .map_err(internal)?;
            for schema in scoped.schema_names().await.map_err(internal)? {
                builder.append(&database, schema);
            }
        }
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }
    async fn tables(&self, query: CommandGetTables) -> Result<ResultPlan, Status> {
        use datafusion::catalog::TableProvider;
        let mut builder = query.into_builder();
        for database in self.app.catalog.database_names().await.map_err(internal)? {
            let scoped = self
                .app
                .catalog
                .for_database(&database)
                .await
                .map_err(internal)?;
            for schema in scoped.schema_names().await.map_err(internal)? {
                for name in scoped.table_names_in(&schema).await.map_err(internal)? {
                    let table = scoped.table_in(&schema, &name).await.map_err(internal)?;
                    builder
                        .append(&database, &schema, name, "TABLE", &table.schema())
                        .map_err(internal)?;
                }
            }
        }
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }
    async fn table_types(&self, query: CommandGetTableTypes) -> Result<ResultPlan, Status> {
        let mut builder = query.into_builder();
        builder.append("TABLE");
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }
    async fn sql_info(&self, query: CommandGetSqlInfo) -> Result<ResultPlan, Status> {
        let mut builder = SqlInfoDataBuilder::new();
        builder.append(SqlInfo::FlightSqlServerName, "erica-lake");
        builder.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
        builder.append(SqlInfo::FlightSqlServerArrowVersion, "1.3");
        builder.append(SqlInfo::FlightSqlServerReadOnly, false);
        builder.append(SqlInfo::FlightSqlServerBulkIngestion, true);
        builder.append(SqlInfo::FlightSqlServerIngestTransactionsSupported, false);
        builder.append(SqlInfo::SqlDdlTable, true);
        builder.append(SqlInfo::SqlDdlSchema, true);
        builder.append(SqlInfo::SqlDdlCatalog, true);
        builder.append(SqlInfo::FlightSqlServerSql, true);
        builder.append(SqlInfo::FlightSqlServerSubstrait, false);
        builder.append(SqlInfo::FlightSqlServerTransaction, 0i32);
        let data = builder.build().map_err(internal)?;
        Ok(ResultPlan::Metadata(
            query.into_builder(&data).build().map_err(internal)?,
        ))
    }
}

fn client_request_id(metadata: &tonic::metadata::MetadataMap) -> Result<Option<String>, Status> {
    metadata
        .get("erica-request-id")
        .map(|v| {
            let value = v
                .to_str()
                .map_err(|_| Status::invalid_argument("Invalid erica-request-id"))?;
            uuid::Uuid::parse_str(value)
                .map(|id| id.to_string())
                .map_err(|_| Status::invalid_argument("erica-request-id must be a UUID"))
        })
        .transpose()
}

fn operation_error(id: &str, error: impl std::fmt::Display) -> Status {
    let mut status = Status::unknown(format!(
        "Operation {id} remains unresolved; do not resubmit SQL: {error}"
    ));
    status.metadata_mut().insert(
        "erica-write-outcome",
        "unknown".parse().expect("static metadata"),
    );
    status
        .metadata_mut()
        .insert("erica-operation-id", id.parse().expect("UUID metadata"));
    status
}

fn mutation_rows(batches: Vec<RecordBatch>) -> Result<i64, Status> {
    let mut rows = 0u64;
    for batch in batches {
        let counts = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            .ok_or_else(|| write_status("Unexpected mutation result after execution"))?;
        for count in counts.values() {
            rows = rows
                .checked_add(*count)
                .ok_or_else(|| write_status("Mutation count overflow after execution"))?;
        }
    }
    i64::try_from(rows).map_err(|_| write_status("Mutation count overflow after execution"))
}

fn internal(error: impl std::fmt::Display) -> Status {
    Status::internal(error.to_string())
}

// Execution errors cross Ballista as text. Never interpret an unrecognized
// transport/runtime failure as proof that a remote write did not happen.
fn write_status(error: impl std::fmt::Display) -> Status {
    let message = error.to_string();
    let (mut status, outcome) = match lance::WriteFailure::from_remote_error(&message) {
        lance::WriteFailure::Conflict => (
            Status::aborted(format!("Write conflict; replan required: {message}")),
            "conflict",
        ),
        lance::WriteFailure::OutcomeUnknown => (
            Status::unknown(format!(
                "Write outcome unknown; do not blindly resubmit the SQL statement: {message}"
            )),
            "unknown",
        ),
    };
    status.metadata_mut().insert(
        "erica-write-outcome",
        outcome.parse().expect("static metadata value"),
    );
    status
}

#[tonic::async_trait]
impl FlightSqlService for SqlService {
    type FlightService = Self;

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}

    async fn do_put_statement_update(
        &self,
        command: CommandStatementUpdate,
        mut request: Request<arrow_flight::sql::server::PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        if command.transaction_id.is_some() {
            return Err(Status::unimplemented("Transactions are not supported"));
        }
        // Consume the complete standard command stream before any mutation.
        while let Some(message) = request.get_mut().next().await {
            let message = message?;
            if !message.data_body.is_empty() || !message.data_header.is_empty() {
                return Err(Status::invalid_argument(
                    "StatementUpdate does not accept Arrow batches",
                ));
            }
        }
        self.execute_update(&command.query, client_request_id(request.metadata())?)
            .await
    }

    async fn do_put_statement_ingest(
        &self,
        command: CommandStatementIngest,
        request: Request<arrow_flight::sql::server::PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        if command.transaction_id.is_some() || command.temporary {
            return Err(Status::unimplemented(
                "Transactions and temporary tables are not supported",
            ));
        }
        crate::management::target(
            &command.table,
            command.catalog.as_deref(),
            command.schema.as_deref(),
        )?;
        let definition = command
            .table_definition_options
            .ok_or_else(|| Status::invalid_argument("Table definition options are required"))?;
        if definition.if_exists != TableExistsOption::Fail as i32
            || definition.if_not_exist != TableNotExistOption::Create as i32
        {
            return Err(Status::unimplemented(
                "Only create ingestion (if_exists=FAIL, if_not_exist=CREATE) is supported",
            ));
        }
        let request_id = client_request_id(request.metadata())?;
        let command_identity = format!(
            "{:?}",
            (
                &command.table,
                command.catalog.as_deref().unwrap_or(lance::DATABASE),
                command.schema.as_deref().unwrap_or(lance::DEFAULT_SCHEMA),
                command
                    .options
                    .iter()
                    .collect::<std::collections::BTreeMap<_, _>>()
            )
        );
        let options = crate::management::write_options(&command.options)?;
        let shared = self.namespace_gate.clone().write_owned().await;
        let key = crate::writes::key(
            &command.table,
            command.catalog.as_deref(),
            command.schema.as_deref(),
        )?;
        let guard = self.writes.acquire(key.clone()).await?;
        self.app.journal.admit(&key).await?;
        let app = self.app.clone();
        tokio::spawn(async move {
            let (_guard, _shared) = (guard, shared);
            let mut reader =
                crate::management::decode_ingest(app.max_upload_bytes, request.into_inner())
                    .await?;
            use sha2::{Digest, Sha256};
            use std::io::{Read, Seek, SeekFrom};
            let mut file = reader.get_ref().try_clone().map_err(internal)?;
            file.seek(SeekFrom::Start(0)).map_err(internal)?;
            let mut digest = Sha256::new();
            let mut buffer = [0u8; 65536];
            loop {
                let n = file.read(&mut buffer).map_err(internal)?;
                if n == 0 {
                    break;
                }
                digest.update(&buffer[..n]);
            }
            file.seek(SeekFrom::Start(0)).map_err(internal)?;
            // Include typed command/options and complete validated IPC bytes.
            let identity = format!(
                "Arrow ingest {command_identity} sha256:{:x}",
                digest.finalize()
            );
            if let Some(id) = request_id.as_deref() {
                if let Some(rows) = app.journal.request_result(id, &identity).await? {
                    return Ok(rows);
                }
            }
            // StreamReader buffered its first schema message; reset after cloning
            // the file descriptor (which shares a cursor on Unix).
            reader = datafusion::arrow::ipc::reader::StreamReader::try_new(file, None)
                .map_err(internal)?;
            let scoped = app
                .catalog
                .for_database(command.catalog.as_deref().unwrap_or(lance::DATABASE))
                .await
                .map_err(internal)?;
            if scoped
                .table_names_in(command.schema.as_deref().unwrap_or(lance::DEFAULT_SCHEMA))
                .await
                .map_err(internal)?
                .contains(&command.table)
            {
                return Err(Status::already_exists("Table already exists"));
            }
            // Complete/validate upload before admitting effects; an interrupted
            // upload creates no pending write and cannot publish a partial table.
            app.journal.admit_namespace_change().await?;
            let change = lance::CatalogChange::CreateTable {
                path: key.to_vec(),
                if_not_exists: false,
            };
            let intent = lance::prepare_catalog_write(app.catalog.root())
                .await
                .map_err(internal)?;
            lance::validate_catalog_change(&intent, &change)
                .await
                .map_err(internal)?;
            let op = app
                .journal
                .begin_request(key, &identity, intent.clone(), request_id)
                .await?;
            let rows =
                lance::publish_catalog_change(&intent, &change, Some(Box::new(reader)), options)
                    .await
                    .map_err(|e| operation_error(&op.id, e))?;
            let rows = i64::try_from(rows).map_err(|e| operation_error(&op.id, e))?;
            app.journal
                .committed(&op.id, rows)
                .await
                .map_err(|e| operation_error(&op.id, e))?;
            Ok(rows)
        })
        .await
        .map_err(internal)?
    }

    async fn do_put_prepared_statement_update(
        &self,
        command: CommandPreparedStatementUpdate,
        request: Request<arrow_flight::sql::server::PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let request_id = client_request_id(request.metadata())?;
        // Standard clients may send an empty parameter schema even when a
        // statement has no parameters. Decode it using the library instead of
        // treating every IPC header as a parameter binding.
        let mut parameters = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
            request
                .into_inner()
                .map(|message| message.map_err(arrow_flight::error::FlightError::from)),
        );
        while let Some(batch) = parameters.next().await {
            let batch = batch.map_err(|e| Status::invalid_argument(e.to_string()))?;
            if batch.num_columns() != 0 || batch.num_rows() != 0 {
                return Err(Status::unimplemented("Bound parameters are not supported"));
            }
        }
        if parameters
            .schema()
            .is_some_and(|schema| !schema.fields().is_empty())
        {
            return Err(Status::unimplemented("Bound parameters are not supported"));
        }
        let ResultPlan::Update(sql) = self.prepared(&command.prepared_statement_handle)? else {
            return Err(Status::invalid_argument(
                "Prepared statement is not an update statement",
            ));
        };
        self.execute_update(&sql, request_id).await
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
        let id = std::str::from_utf8(&ticket.statement_handle)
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

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        _request: Request<arrow_flight::Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        if query.transaction_id.is_some() {
            return Err(Status::unimplemented("Transactions are not supported"));
        }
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
        let id = std::str::from_utf8(&query.prepared_statement_handle)
            .map_err(|_| Status::invalid_argument("Invalid prepared handle"))?;
        self.prepared
            .lock()
            .map_err(|_| Status::internal("Handle registry poisoned"))?
            .remove(id);
        Ok(())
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

#[cfg(test)]
mod outcome_tests {
    use super::*;

    #[test]
    fn write_errors_do_not_claim_transport_failure_means_no_commit() {
        let id = uuid::Uuid::new_v4().to_string();
        let unresolved = operation_error(&id, "Remote: [ERICA_WRITE_CONFLICT] version advanced");
        assert_eq!(unresolved.code(), tonic::Code::Unknown);
        assert_eq!(
            unresolved.metadata().get("erica-operation-id").unwrap(),
            id.as_str()
        );
        assert_eq!(
            unresolved.metadata().get("erica-write-outcome").unwrap(),
            "unknown"
        );
        let conflict = write_status("Remote: [ERICA_WRITE_CONFLICT] version advanced");
        assert_eq!(conflict.code(), tonic::Code::Aborted);
        assert_eq!(
            conflict.metadata().get("erica-write-outcome").unwrap(),
            "conflict"
        );
        for message in [
            "connection reset",
            "Remote: [ERICA_WRITE_OUTCOME_UNKNOWN] readback failed",
        ] {
            let unknown = write_status(message);
            assert_eq!(unknown.code(), tonic::Code::Unknown);
            assert_eq!(
                unknown.metadata().get("erica-write-outcome").unwrap(),
                "unknown"
            );
            assert!(unknown.message().contains("do not blindly resubmit"));
        }
    }
}
