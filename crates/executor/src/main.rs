use std::sync::Arc;

use ballista_executor::{
    config::Config,
    executor_process::{start_executor_process, ExecutorProcessConfig},
};
use clap::Parser;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let mut config: ExecutorProcessConfig = Config::parse().try_into()?;
    config.override_logical_codec = Some(lance::logical_codec());
    config.override_physical_codec = Some(lance::physical_codec());
    start_executor_process(Arc::new(config)).await?;
    Ok(())
}
