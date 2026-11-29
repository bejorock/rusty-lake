//! OSS entry point for the rusty-lake server.
mod args;
mod cli;
mod users;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    cli::run_oss_cli().await
}
