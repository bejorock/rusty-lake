use clap::Parser;
use std::net::SocketAddr;

#[derive(Parser)]
#[command(
    about = "rusty-lake SQL service over Arrow Flight SQL",
    version,
    subcommand_negates_reqs = true
)]
pub(crate) struct Args {
    #[arg(
        long,
        env = "BALLISTA_SCHEDULER",
        default_value = "df://127.0.0.1:51050"
    )]
    pub(crate) scheduler: String,
    #[arg(
        long,
        env = "LANCE_CATALOG_ROOT",
        required_unless_present = "password_verifier"
    )]
    pub(crate) catalog_root: Option<String>,
    /// Print a salted password verifier from stdin and exit without opening storage.
    #[arg(long)]
    pub(crate) password_verifier: bool,
    /// Private file of usernames and password verifiers. Enables Flight SQL login.
    #[arg(long, requires_all = ["tls_cert", "tls_key"])]
    pub(crate) auth_users: Option<std::path::PathBuf>,
    /// Enable live PostgreSQL-backed Flight SQL accounts instead of a verifier file.
    #[arg(long, requires_all = ["control_database", "tls_cert", "tls_key"], conflicts_with = "auth_users")]
    pub(crate) auth_managed_users: bool,
    /// Preview namespace, table and view permissions. Use a disposable control database and catalog.
    #[arg(long, requires = "auth_managed_users")]
    pub(crate) namespace_authorization_preview: bool,
    #[command(subcommand)]
    pub(crate) command: Option<crate::users::Command>,
    /// Password login lifetime before the client needs to reconnect.
    #[arg(long, default_value_t = 900, value_parser = clap::value_parser!(u32).range(1..))]
    pub(crate) auth_session_ttl_seconds: u32,
    /// Maximum simultaneous active password sessions (not TCP connections).
    #[arg(long, default_value_t = 1024, value_parser = clap::value_parser!(u32).range(1..))]
    pub(crate) auth_max_sessions: u32,
    /// Maximum concurrent password verifications.
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u32).range(1..=1024))]
    pub(crate) auth_max_password_checks: u32,
    /// PEM server certificate and optional certificate chain.
    #[arg(long, requires = "tls_key")]
    pub(crate) tls_cert: Option<std::path::PathBuf>,
    /// PEM TLS private key.
    #[arg(long, requires = "tls_cert")]
    pub(crate) tls_key: Option<std::path::PathBuf>,
    #[arg(long, default_value = "127.0.0.1:50060")]
    pub(crate) flight_bind: SocketAddr,
    /// Maximum cumulative Arrow Flight payload bytes per ingestion.
    #[arg(long, default_value_t = 4 * 1024 * 1024 * 1024u64)]
    pub(crate) max_upload_bytes: u64,
    /// Durable local write journal; preserve this directory across restarts.
    #[arg(long, default_value = ".erica-state")]
    pub(crate) state_dir: std::path::PathBuf,
    /// Bound remote query/write execution so a lost scheduler cannot hang a request indefinitely.
    #[arg(long, default_value_t = 60)]
    pub(crate) execution_timeout_seconds: u64,
    /// PostgreSQL control database (PG_HOST/PG_PORT/PG_USER/PG_PASSWORD).
    /// Omit only for explicitly local, single-host development.
    #[arg(long, env = "ERICA_CONTROL_DATABASE", global = true)]
    pub(crate) control_database: Option<String>,
    /// Offline import of --state-dir into an EMPTY PostgreSQL ledger, then exit.
    /// Stop the old frontend first. The local journal is retained unchanged.
    #[arg(long, requires = "control_database", conflicts_with = "recover_write")]
    pub(crate) import_local_state: bool,
    /// Offline recovery of one journaled DML/index/catalog write; fence or recover its
    /// result, then exit without starting the SQL server. Same state/root required.
    #[arg(long)]
    pub(crate) recover_write: Option<uuid::Uuid>,
    /// Print ownership and grants for the stopped, bound protected warehouse.
    #[arg(long, requires_all = ["catalog_root", "control_database"], conflicts_with_all = ["cleanup_table", "recover_write", "import_local_state", "password_verifier", "namespace_authorization_preview"])]
    pub(crate) access_inventory: bool,
    /// Offline cleanup preview for database.schema.table; stop the frontend first.
    #[arg(long, conflicts_with_all = ["recover_write", "import_local_state"])]
    pub(crate) cleanup_table: Option<String>,
    #[arg(long, default_value_t = 30)]
    pub(crate) retain_days: u32,
    /// Only consider orphan files; retain every manifest version.
    #[arg(long, requires = "cleanup_table")]
    pub(crate) orphans_only: bool,
    /// Delete candidates instead of previewing. Requires explicit quiescence confirmation.
    #[arg(long, requires_all = ["cleanup_table", "confirm_quiescent"])]
    pub(crate) execute_cleanup: bool,
    /// Operator confirms all readers/writers/old workers are stopped, including external SDK clients.
    #[arg(long, requires = "cleanup_table")]
    pub(crate) confirm_quiescent: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_auth_requires_tls_and_cannot_mix_with_files() {
        assert!(
            Args::try_parse_from(["server", "users", "list", "--control-database", "test"]).is_ok()
        );
        assert!(Args::try_parse_from([
            "server",
            "--catalog-root",
            "/tmp/catalog",
            "--control-database",
            "test",
            "--auth-managed-users",
        ])
        .is_err());
        assert!(Args::try_parse_from([
            "server",
            "--catalog-root",
            "/tmp/catalog",
            "--control-database",
            "test",
            "--auth-managed-users",
            "--tls-cert",
            "cert",
            "--tls-key",
            "key",
            "--auth-users",
            "users.txt",
        ])
        .is_err());
        assert!(Args::try_parse_from([
            "server",
            "--catalog-root",
            "/tmp/catalog",
            "--control-database",
            "test",
            "--auth-managed-users",
            "--tls-cert",
            "cert",
            "--tls-key",
            "key",
        ])
        .is_ok());
    }

    #[test]
    fn cleanup_cli_defaults_to_preview_and_requires_explicit_quiescence() {
        let args = Args::try_parse_from([
            "server",
            "--catalog-root",
            "/tmp/catalog",
            "--cleanup-table",
            "erica.public.docs",
        ])
        .unwrap();
        assert!(!args.execute_cleanup);
        assert_eq!(args.retain_days, 30);
        assert!(Args::try_parse_from([
            "server",
            "--catalog-root",
            "/tmp/catalog",
            "--cleanup-table",
            "erica.public.docs",
            "--execute-cleanup"
        ])
        .is_err());
        assert!(Args::try_parse_from([
            "server",
            "--catalog-root",
            "/tmp/catalog",
            "--orphans-only"
        ])
        .is_err());
        assert!(Args::try_parse_from([
            "server",
            "--catalog-root",
            "/tmp/catalog",
            "--cleanup-table",
            "erica.public.docs",
            "--execute-cleanup",
            "--confirm-quiescent"
        ])
        .is_ok());
    }
}
