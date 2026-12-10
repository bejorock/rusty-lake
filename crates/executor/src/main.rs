use clap::Parser;
use query_runtime::{start_executor, stock_execution_from_env, ExecutorArgs};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    start_executor(
        ExecutorArgs::parse().try_into()?,
        stock_execution_from_env()?,
    )
    .await
}
