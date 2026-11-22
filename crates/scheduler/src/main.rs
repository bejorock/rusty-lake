use std::sync::Arc;

use ballista_scheduler::{
    cluster::BallistaCluster,
    config::{Config, SchedulerConfig},
    scheduler_process::start_server,
};
use clap::Parser;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let mut config: SchedulerConfig = Config::parse().try_into()?;
    config.override_session_builder = Some(Arc::new(lance::scheduler_session_state));
    config.override_logical_codec = Some(lance::logical_codec());
    config.override_physical_codec = Some(lance::physical_codec());
    let addr = format!("{}:{}", config.bind_host, config.bind_port).parse()?;
    let cluster = BallistaCluster::new_from_config(&config).await?;
    start_server(cluster, addr, Arc::new(config)).await?;
    Ok(())
}
