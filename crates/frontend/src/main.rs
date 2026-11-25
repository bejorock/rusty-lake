//! Erica lake frontend: Flight SQL service over a Ballista cluster and a Lance
//! catalog, with durable write control.
mod catalog;
mod cleanup;
mod configuration;
mod control;
mod flight;
#[cfg(test)]
mod tests;

use clap::Parser;
use configuration::{App, Args};
use control::{Control, Journal, Postgres};
use flight::SqlService;
use lance::LanceCatalog;
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    configuration::environment::load()?;
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let journal = Arc::new(match &args.control_database {
        Some(database) => Control::Postgres(Postgres::open(database, &args.catalog_root).await?),
        None => Control::Local(Journal::open(&args.state_dir, &args.catalog_root)?),
    });
    if args.import_local_state {
        let local = Journal::open(&args.state_dir, &args.catalog_root)?;
        if let Control::Postgres(pg) = journal.as_ref() {
            pg.import(local.operations()?).await?;
        }
        println!("Local operation ledger imported; keep the original state backup. Run only PostgreSQL-backed frontends for this root.");
        return Ok(());
    }
    journal.reconcile(None).await?;
    if let Some(target) = &args.cleanup_table {
        cleanup::run(&args, &journal, target).await?;
        return Ok(());
    }
    if let Some(id) = args.recover_write {
        let operation = journal.recover(&id.to_string()).await?;
        println!(
            "operation={} state={} affected_rows={:?}",
            operation.id, operation.state, operation.rows
        );
        return Ok(());
    }
    let app = App {
        journal,
        scheduler: args.scheduler,
        catalog: Arc::new(LanceCatalog::open(&args.catalog_root).await?),
        max_upload_bytes: args.max_upload_bytes,
        execution_timeout: std::time::Duration::from_secs(args.execution_timeout_seconds.max(1)),
    };
    app.session().await?;
    let flight =
        arrow_flight::flight_service_server::FlightServiceServer::new(SqlService::new(app))
            .max_decoding_message_size(64 * 1024 * 1024);
    let listener = tokio::net::TcpListener::bind(args.flight_bind).await?;
    eprintln!(
        "Arrow Flight SQL available at grpc://{}",
        listener.local_addr()?
    );
    let incoming = futures::stream::unfold(listener, |listener| async {
        Some((listener.accept().await.map(|(socket, _)| socket), listener))
    });
    tonic::transport::Server::builder()
        .add_service(flight)
        .serve_with_incoming_shutdown(incoming, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
