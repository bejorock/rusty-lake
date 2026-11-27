//! Shared connection settings for the control database and account store.
use std::time::Duration;
use tokio_postgres::Config;

pub(crate) fn config(database: &str, application: &str) -> anyhow::Result<Config> {
    super::environment::load()?;
    let mut config = Config::new();
    config.host(std::env::var("PG_HOST").unwrap_or_else(|_| "127.0.0.1".into()));
    config.port(
        std::env::var("PG_PORT")
            .unwrap_or_else(|_| "5432".into())
            .parse()?,
    );
    config.user(std::env::var("PG_USER").unwrap_or_else(|_| "postgres".into()));
    config.password(std::env::var("PG_PASSWORD").unwrap_or_default());
    config.dbname(database);
    config.application_name(application);
    config.connect_timeout(Duration::from_secs(5));
    config.tcp_user_timeout(Duration::from_secs(15));
    Ok(config)
}
