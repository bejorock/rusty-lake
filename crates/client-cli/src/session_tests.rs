use super::*;
use arrow_flight::{
    flight_service_server::{FlightService, FlightServiceServer},
    sql::{
        server::FlightSqlService, CommandStatementQuery, CommandStatementUpdate, ProstMessageExt,
        SqlInfo, TicketStatementQuery,
    },
    FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse, Ticket,
};
use prost::Message;
use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    Arc,
};
use tonic::{transport::Server, Request, Response, Status, Streaming};

#[derive(Clone, Copy)]
enum Failure {
    BeforePlanning,
    BeforeStream,
    DuringStream,
    Write,
}

#[derive(Clone)]
struct ServerProbe {
    failure: Failure,
    scoped_login: bool,
    counts: Arc<[AtomicUsize; 4]>,
}

#[tonic::async_trait]
impl FlightSqlService for ServerProbe {
    type FlightService = Self;

    async fn register_sql_info(&self, _: i32, _: &SqlInfo) {}

    async fn do_handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<<Self as FlightService>::HandshakeStream>, Status> {
        if request.metadata().get("authorization").unwrap() != "Basic YWxpY2U6dGVzdA==" {
            return Err(Status::unauthenticated("Expected a fresh Basic login"));
        }
        let metadata = request.metadata();
        assert!(!metadata.contains_key("erica-request-id"));
        if self.scoped_login {
            assert_eq!(metadata.get("x-test-scope").unwrap(), "west=1");
            assert_eq!(metadata.get("x-test-mode").unwrap(), "reader");
        } else {
            assert!(!metadata.contains_key("x-test-scope"));
            assert!(!metadata.contains_key("x-test-mode"));
        }
        let generation = self.counts[0].fetch_add(1, SeqCst);
        let mut response = Response::new(Box::pin(futures::stream::iter([Ok(
            HandshakeResponse::default(),
        )])) as <Self as FlightService>::HandshakeStream);
        response.metadata_mut().insert(
            "authorization",
            format!("Bearer {generation}").parse().unwrap(),
        );
        Ok(response)
    }

    async fn get_flight_info_statement(
        &self,
        _: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        assert_operation_metadata(&request);
        self.counts[1].fetch_add(1, SeqCst);
        if matches!(self.failure, Failure::BeforePlanning) && first_token(&request) {
            return Err(expired());
        }
        let ticket = Ticket::new(
            TicketStatementQuery {
                statement_handle: "test".into(),
            }
            .as_any()
            .encode_to_vec(),
        );
        Ok(Response::new(
            FlightInfo::new().with_endpoint(FlightEndpoint::new().with_ticket(ticket)),
        ))
    }

    async fn do_get_statement(
        &self,
        _: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        assert_operation_metadata(&request);
        self.counts[2].fetch_add(1, SeqCst);
        if matches!(self.failure, Failure::BeforeStream) && first_token(&request) {
            return Err(expired());
        }
        let stream = futures::stream::unfold(
            matches!(self.failure, Failure::DuringStream),
            |pending| async move {
                if !pending {
                    return None;
                }
                // Ensure a response stream has already been accepted by the client.
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                Some((Err(expired()), false))
            },
        );
        Ok(Response::new(Box::pin(stream)))
    }

    async fn do_put_statement_update(
        &self,
        _: CommandStatementUpdate,
        request: Request<arrow_flight::sql::server::PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        assert_operation_metadata(&request);
        self.counts[3].fetch_add(1, SeqCst);
        Err(expired())
    }
}

fn assert_operation_metadata<T>(request: &Request<T>) {
    let metadata = request.metadata();
    assert!(!metadata.contains_key("x-test-scope"));
    assert!(!metadata.contains_key("x-test-mode"));
    assert_eq!(metadata.get("erica-request-id").unwrap(), "operation-only");
}

fn first_token<T>(request: &Request<T>) -> bool {
    request.metadata().get("authorization").unwrap() == "Bearer 0"
}

fn expired() -> Status {
    Status::unauthenticated("Test session expired")
}

#[tokio::test]
async fn only_reads_that_have_not_started_streaming_are_retried() {
    for (failure, scoped_login, expected, success) in [
        (Failure::BeforePlanning, false, [2, 2, 1, 0], true),
        (Failure::BeforeStream, true, [2, 2, 2, 0], true),
        (Failure::DuringStream, false, [1, 1, 1, 0], false),
        (Failure::Write, true, [1, 0, 0, 1], false),
    ] {
        let counts = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
        let probe = ServerProbe {
            failure,
            scoped_login,
            counts: counts.clone(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        let task = tokio::spawn(
            Server::builder()
                .add_service(FlightServiceServer::new(probe))
                .serve_with_incoming(incoming),
        );
        let options: &[_] = if scoped_login {
            &[
                "--handshake-header",
                "x-test-scope=west=1",
                "--handshake-header",
                "x-test-mode=reader",
            ]
        } else {
            &[]
        };
        let mut args = options.iter().copied().map(str::to_owned).peekable();
        let headers = args::ConnectionArgs::parse(&mut args)
            .unwrap()
            .handshake_headers;
        let mut connection = connection::test_connection(addr, headers).await;
        connection
            .client
            .set_header("erica-request-id", "operation-only");
        let update = matches!(failure, Failure::Write);
        let result = run(
            &mut connection,
            "test".into(),
            false,
            update,
            std::iter::empty(),
        )
        .await;
        task.abort();
        assert_eq!(result.is_ok(), success, "{result:?}");
        assert_eq!(std::array::from_fn(|i| counts[i].load(SeqCst)), expected);
    }
}
