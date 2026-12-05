use crate::args::{ConnectionArgs, HandshakeHeader};
use arrow_flight::{error::FlightError, sql::client::FlightSqlServiceClient, Action};
use prost::Message;
use std::{io::Read, path::Path, time::Duration};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use zeroize::Zeroizing;

pub(super) struct Connection {
    pub(super) client: FlightSqlServiceClient<Channel>,
    credentials: Option<(String, Zeroizing<String>)>,
    handshake_headers: Vec<HandshakeHeader>,
}

#[derive(Clone, PartialEq, Message)]
struct CloseSessionResult {
    #[prost(int32, tag = "1")]
    status: i32,
}

pub(super) fn is_unauthenticated(error: &FlightError) -> bool {
    matches!(error, FlightError::Tonic(status) if status.code() == tonic::Code::Unauthenticated)
}

impl Connection {
    pub(super) fn can_login(&self) -> bool {
        self.credentials.is_some()
    }

    pub(super) async fn login(&mut self) -> anyhow::Result<()> {
        if let Some((user, password)) = &self.credentials {
            self.client.clear_token();
            // Arrow custom headers apply to every RPC on that client. Share
            // the transport, not the header map or bearer, with the handshake.
            let mut login = FlightSqlServiceClient::new_from_inner(self.client.inner().clone());
            for header in &self.handshake_headers {
                login.set_header(&header.name, &header.value);
            }
            login.handshake(user, password).await?;
            self.client.set_token(
                login
                    .token()
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("Flight SQL login returned no session token"))?,
            );
        }
        Ok(())
    }

    pub(super) async fn close(&mut self) -> anyhow::Result<()> {
        if self.client.token().is_none() {
            return Ok(());
        }
        // Arrow Rust 58's close() is a no-op. Send Flight's standard action.
        let closed = tokio::time::timeout(Duration::from_secs(2), async {
            let mut results = self
                .client
                .do_action(Action::new("CloseSession", ""))
                .await?;
            let result = results
                .message()
                .await?
                .ok_or_else(|| anyhow::anyhow!("Missing CloseSession result"))?;
            let status = CloseSessionResult::decode(result.body)?.status;
            let extra = results.message().await?;
            anyhow::ensure!(
                status == 1 && extra.is_none(),
                "Unexpected CloseSession response"
            );
            Ok::<_, anyhow::Error>(())
        })
        .await;
        self.client.clear_token();
        closed?
    }
}

#[cfg(test)]
pub(super) async fn test_connection(
    addr: std::net::SocketAddr,
    handshake_headers: Vec<HandshakeHeader>,
) -> Connection {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let mut connection = Connection {
        client: FlightSqlServiceClient::new(endpoint.connect().await.unwrap()),
        credentials: Some(("alice".into(), Zeroizing::new("test".into()))),
        handshake_headers,
    };
    connection.login().await.unwrap();
    connection
}

pub(super) async fn connect(args: ConnectionArgs) -> anyhow::Result<Connection> {
    let user = args.user.or_else(|| std::env::var("FLIGHT_SQL_USER").ok());
    let uri = args
        .uri
        .or_else(|| std::env::var("FLIGHT_SQL_URI").ok())
        .unwrap_or_else(|| "http://127.0.0.1:50060".into());
    let ca_cert = args
        .ca_cert
        .or_else(|| std::env::var_os("FLIGHT_SQL_CA_CERT").map(Into::into));
    anyhow::ensure!(
        !uri.contains('@'),
        "Pass credentials separately, not in the Flight SQL URI"
    );
    anyhow::ensure!(
        args.password_file.is_none() || user.is_some(),
        "A password file requires --user or FLIGHT_SQL_USER"
    );
    anyhow::ensure!(
        args.handshake_headers.is_empty() || user.is_some(),
        "--handshake-header requires --user or FLIGHT_SQL_USER and an https:// Flight SQL URI"
    );
    let mut endpoint =
        Endpoint::from_shared(uri).map_err(|_| anyhow::anyhow!("Invalid Flight SQL URI"))?;
    let tls = endpoint.uri().scheme_str() == Some("https");
    anyhow::ensure!(
        user.is_none() || tls,
        "Password login requires an https:// Flight SQL URI"
    );
    anyhow::ensure!(
        ca_cert.is_none() || tls,
        "A CA certificate requires an https:// Flight SQL URI"
    );
    if tls {
        let mut config = ClientTlsConfig::new().with_native_roots();
        if let Some(path) = ca_cert {
            config = config.ca_certificate(Certificate::from_pem(std::fs::read(path)?));
        }
        endpoint = endpoint.tls_config(config)?;
    }
    let credentials = user
        .map(|user| {
            let password = match args.password_file.as_deref() {
                Some(path) if path == Path::new("-") => read_password(std::io::stdin().lock())?,
                Some(path) => read_password(std::fs::File::open(path)?)?,
                None => Zeroizing::new(std::env::var("FLIGHT_SQL_PASSWORD").map_err(|_| {
                    anyhow::anyhow!(
                        "Supply --password-file (or - for stdin) or set FLIGHT_SQL_PASSWORD"
                    )
                })?),
            };
            anyhow::ensure!(
                !user.is_empty() && (1..=1024).contains(&password.len()),
                "Username must be nonempty and password must be 1–1024 bytes"
            );
            Ok::<_, anyhow::Error>((user, password))
        })
        .transpose()?;
    let mut connection = Connection {
        client: FlightSqlServiceClient::new(endpoint.connect().await?),
        credentials,
        handshake_headers: args.handshake_headers,
    };
    connection.login().await?;
    Ok(connection)
}

fn read_password(source: impl Read) -> anyhow::Result<Zeroizing<String>> {
    // Read at most the server's password limit, a line ending, and one extra
    // byte to detect overflow; preserve all other whitespace.
    let mut value = Zeroizing::new(String::new());
    source.take(1027).read_to_string(&mut value)?;
    if value.ends_with('\n') {
        let new_len = value.len() - if value.ends_with("\r\n") { 2 } else { 1 };
        value.truncate(new_len);
    }
    anyhow::ensure!(
        (1..=1024).contains(&value.len()),
        "Password file must contain 1–1024 bytes excluding the final line ending"
    );
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_password_without_trimming_significant_whitespace() {
        assert_eq!(
            &**read_password(&b" a secret \r\n"[..]).unwrap(),
            " a secret "
        );
        assert_eq!(read_password(&vec![b'x'; 1024][..]).unwrap().len(), 1024);
        assert!(read_password(&vec![b'x'; 1025][..]).is_err());
        assert!(read_password(&b"\n"[..]).is_err());
    }
}
