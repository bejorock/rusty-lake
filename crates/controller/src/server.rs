use std::{future::Future, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{anyhow, ensure};
use arrow_flight::flight_service_server::FlightServiceServer;
use lance::LanceCatalog;
use tokio::net::TcpListener;
use tonic::transport::{Identity, Server, ServerTlsConfig};

use crate::{
    auth::{Auth, AuthLayer, SessionLimits},
    configuration::App,
    control::{Control, Journal, Postgres},
    flight::SqlService,
    IdentityProvider, QueryExtensions,
};

/// Configuration for a single warehouse. Construction doesn't open storage or
/// a socket; [`FrontendServer::start`] does that.
pub struct FrontendConfig {
    pub catalog_root: String,
    pub scheduler: String,
    pub flight_bind: SocketAddr,
    pub state_dir: PathBuf,
    pub control_database: Option<String>,
    pub max_upload_bytes: u64,
    pub execution_timeout: Duration,
    pub auth: FrontendAuth,
    /// Isolated authorization preview for namespaces, tables, and views.
    pub namespace_authorization_preview: bool,
    pub tls: Option<FrontendTls>,
    pub auth_session_ttl_seconds: u32,
    pub auth_max_sessions: u32,
    pub auth_max_password_checks: u32,
}

impl FrontendConfig {
    /// Local defaults matching the OSS executable. Supply a separate journal
    /// directory when running multiple independent warehouses on one host.
    pub fn new(catalog_root: impl Into<String>) -> Self {
        Self {
            catalog_root: catalog_root.into(),
            scheduler: "df://127.0.0.1:51050".into(),
            flight_bind: ([127, 0, 0, 1], 50060).into(),
            state_dir: ".erica-state".into(),
            control_database: None,
            max_upload_bytes: 4 * 1024 * 1024 * 1024,
            execution_timeout: Duration::from_secs(60),
            auth: FrontendAuth::None,
            namespace_authorization_preview: false,
            tls: None,
            auth_session_ttl_seconds: 900,
            auth_max_sessions: 1024,
            auth_max_password_checks: 2,
        }
    }

    fn validate(&self) -> anyhow::Result<()> {
        if matches!(self.auth, FrontendAuth::None) {
            ensure!(self.flight_bind.ip().is_loopback(), "An unauthenticated Flight SQL frontend may bind only to loopback; configure password authentication and TLS");
        } else {
            ensure!(self.tls.is_some(), "Password authentication requires TLS");
        }
        ensure!(
            !self.namespace_authorization_preview || matches!(self.auth, FrontendAuth::Managed),
            "Namespace authorization preview requires managed accounts and TLS"
        );
        if matches!(self.auth, FrontendAuth::Managed) {
            ensure!(
                self.control_database.is_some(),
                "Managed accounts require PostgreSQL"
            );
        }
        ensure!(
            self.auth_session_ttl_seconds > 0
                && self.auth_max_sessions > 0
                && (1..=1024).contains(&self.auth_max_password_checks),
            "Invalid authentication session limits"
        );
        Ok(())
    }
}

/// The same authentication modes offered by the OSS binary.
pub enum FrontendAuth {
    None,
    PasswordFile(PathBuf),
    /// Use accounts in the configured PostgreSQL control database.
    Managed,
}

/// PEM server identity files, as used by the OSS binary.
pub struct FrontendTls {
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// A bound Flight SQL server that holds the warehouse's write-control owner.
/// Dropping it before serving releases its listener and state.
pub struct FrontendServer {
    server: Server,
    service: SqlService,
    auth: Option<Arc<Auth>>,
    listener: TcpListener,
}

impl FrontendServer {
    /// Open and reconcile the control state, check the catalog and scheduler,
    /// and bind the listener. This does not parse arguments, install a tracing
    /// subscriber, or register signal handlers. Storage and PostgreSQL use the
    /// same environment-based configuration as the OSS server.
    pub async fn start(config: FrontendConfig) -> anyhow::Result<Self> {
        Self::start_with_extensions(config, QueryExtensions::default()).await
    }

    /// Start the same warehouse server with extra SQL read capabilities.
    /// Deploy the matching execution bundle on the scheduler and executors.
    pub async fn start_with_extensions(
        config: FrontendConfig,
        extensions: QueryExtensions,
    ) -> anyhow::Result<Self> {
        Self::start_configured(config, extensions, None).await
    }

    /// Replace Basic credential verification, not managed accounts or local
    /// permissions. The provider must link to an existing enabled account.
    /// In this mode, a rejected or unavailable provider never falls back to
    /// the account's stored password.
    pub async fn start_with_identity_provider(
        config: FrontendConfig,
        extensions: QueryExtensions,
        identity: impl IdentityProvider,
    ) -> anyhow::Result<Self> {
        ensure!(
            matches!(config.auth, FrontendAuth::Managed) && config.namespace_authorization_preview,
            "Identity providers require managed accounts and protected warehouse authorization"
        );
        Self::start_configured(config, extensions, Some(Arc::new(identity))).await
    }

    async fn start_configured(
        config: FrontendConfig,
        extensions: QueryExtensions,
        identity: Option<Arc<dyn IdentityProvider>>,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        ensure!(
            extensions.warehouse_read_policy().is_none() || config.namespace_authorization_preview,
            "Warehouse read policies require protected warehouse authorization"
        );
        let mut server = Server::builder();
        if let Some(FrontendTls { cert, key }) = config.tls {
            // AWS storage also enables AWS-LC. Select ring only when the
            // host hasn't already selected a rustls provider.
            if rustls::crypto::CryptoProvider::get_default().is_none() {
                let _ = rustls::crypto::ring::default_provider().install_default();
            }
            let identity = Identity::from_pem(std::fs::read(cert)?, std::fs::read(key)?);
            server = server.tls_config(ServerTlsConfig::new().identity(identity))?;
        }
        let limits = SessionLimits {
            ttl: Duration::from_secs(config.auth_session_ttl_seconds.into()),
            max_sessions: config.auth_max_sessions as usize,
            max_password_checks: config.auth_max_password_checks as usize,
        };
        let auth = match config.auth {
            FrontendAuth::None => None,
            FrontendAuth::PasswordFile(path) => Some(Auth::load(&path, limits)?),
            FrontendAuth::Managed => {
                let database = config
                    .control_database
                    .as_deref()
                    .ok_or_else(|| anyhow!("Managed accounts require PostgreSQL"))?;
                Some(match identity {
                    Some(provider) => {
                        Auth::managed_with_identity(database, limits, provider).await?
                    }
                    None => Auth::managed(database, limits).await?,
                })
            }
        };
        let journal = match config.control_database.as_deref() {
            Some(database) => Control::Postgres(
                Postgres::open_for_serving(
                    database,
                    &config.catalog_root,
                    config.namespace_authorization_preview,
                )
                .await?,
            ),
            None => Control::Local(Journal::open(&config.state_dir, &config.catalog_root)?),
        };
        journal.reconcile(None).await?;
        let app = App {
            journal: Arc::new(journal),
            scheduler: config.scheduler,
            catalog: Arc::new(LanceCatalog::open(&config.catalog_root).await?),
            max_upload_bytes: config.max_upload_bytes,
            execution_timeout: config.execution_timeout.max(Duration::from_secs(1)),
            extensions,
        };
        app.extensions.check_catalog_names(&app.catalog).await?;
        if !config.namespace_authorization_preview {
            app.session().await?;
        }
        Ok(Self {
            server,
            service: SqlService::new(app)
                .with_auth(auth.clone())
                .with_namespace_preview(config.namespace_authorization_preview),
            auth,
            listener: TcpListener::bind(config.flight_bind).await?,
        })
    }

    /// The actual listener address, including the assigned port if configured as `0`.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serve the stock Flight SQL protocol until the caller's shutdown future resolves.
    pub async fn serve(self, shutdown: impl Future<Output = ()>) -> anyhow::Result<()> {
        let incoming = futures::stream::unfold(self.listener, |listener| async {
            Some((listener.accept().await.map(|(socket, _)| socket), listener))
        });
        self.server
            .layer(AuthLayer(self.auth))
            .add_service(
                FlightServiceServer::new(self.service).max_decoding_message_size(64 * 1024 * 1024),
            )
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await?;
        Ok(())
    }
}

pub(crate) async fn open_control(
    root: &str,
    database: Option<&str>,
    state_dir: &std::path::Path,
) -> anyhow::Result<Control> {
    Ok(match database {
        Some(database) => Control::Postgres(Postgres::open(database, root).await?),
        None => Control::Local(Journal::open(state_dir, root)?),
    })
}
