use clap::Parser;
use query_runtime::{start_scheduler, ExecutionExtensions, SchedulerArgs};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    start_scheduler(
        SchedulerArgs::parse().try_into()?,
        ExecutionExtensions::default(),
    )
    .await
}
