//! Standalone Flight SQL client: cargo run -p client-cli --
//! 'SELECT * FROM events ORDER BY id'
use arrow::util::pretty::print_batches;
mod args;
mod connection;
mod interactive;
#[cfg(test)]
mod session_tests;
use futures::TryStreamExt;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1).peekable();
    let connection_args = args::ConnectionArgs::parse(&mut args)?;
    let first = args.next().unwrap_or_else(|| "SELECT 1 AS value".into());
    if first == "--help" {
        println!("{}", args::USAGE);
        return Ok(());
    }
    if first == "--version" {
        anyhow::ensure!(args.next().is_none(), "--version takes no arguments");
        println!("rusty-lake client-cli {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if first == "--interactive" {
        anyhow::ensure!(
            args.next().is_none(),
            "--interactive takes no SQL arguments"
        );
        anyhow::ensure!(
            connection_args.password_file.as_deref() != Some(std::path::Path::new("-")),
            "Interactive SQL uses stdin; supply a password file instead of --password-file -"
        );
        anyhow::ensure!(
            std::env::var_os("ERICA_REQUEST_ID").is_none(),
            "ERICA_REQUEST_ID is only supported for one-shot operations"
        );
        let mut connection = connection::connect(connection_args).await?;
        let result = interactive::run_shell(&mut connection).await;
        let _ = connection.close().await;
        return result;
    }
    let ingest = first == "--ingest";
    let update = first == "--update";
    let sql = if update {
        args.next()
            .ok_or_else(|| anyhow::anyhow!("Usage: client-cli --update 'CREATE TABLE ...'"))?
    } else {
        first
    };
    let mut connection = connection::connect(connection_args).await?;
    if let Ok(id) = std::env::var("ERICA_REQUEST_ID") {
        connection.client.set_header("erica-request-id", id);
    }
    let result = run(&mut connection, sql, ingest, update, args).await;
    // Do not turn a successful query or write into a failure if only its
    // best-effort cleanup failed. The server also expires abandoned sessions.
    let _ = connection.close().await;
    result
}

async fn run(
    connection: &mut connection::Connection,
    sql: String,
    ingest: bool,
    update: bool,
    mut args: impl Iterator<Item = String>,
) -> anyhow::Result<()> {
    let client = &mut connection.client;
    if ingest {
        use arrow_flight::sql::{
            CommandStatementIngest, TableDefinitionOptions, TableExistsOption, TableNotExistOption,
        };
        let name = args.next().ok_or_else(|| {
            anyhow::anyhow!("Usage: client-cli --ingest TABLE FILE.arrow [max_rows_per_file]")
        })?;
        let path = args
            .next()
            .ok_or_else(|| anyhow::anyhow!("Arrow IPC stream file is required"))?;
        let mut options = std::collections::HashMap::new();
        if let Some(rows) = args.next() {
            options.insert("max_rows_per_file".to_owned(), rows);
        }
        let reader = arrow::ipc::reader::StreamReader::try_new(std::fs::File::open(path)?, None)?;
        let batches = futures::stream::iter(
            reader.map(|batch| batch.map_err(arrow_flight::error::FlightError::from)),
        );
        let parts: Vec<_> = name.split('.').collect();
        if parts.iter().any(|part| part.is_empty()) {
            anyhow::bail!("Use TABLE or a dot-separated namespace path ending in TABLE");
        }
        let (catalog, schema, table) = match parts.as_slice() {
            [table] => (None, None, *table),
            [namespace, table] => (None, Some((*namespace).to_owned()), *table),
            [catalog, schemas @ .., table] => {
                (Some((*catalog).to_owned()), Some(schemas.join(".")), *table)
            }
            [] => unreachable!(),
        };
        let command = CommandStatementIngest {
            table: table.into(),
            catalog,
            schema,
            table_definition_options: Some(TableDefinitionOptions {
                if_not_exist: TableNotExistOption::Create as i32,
                if_exists: TableExistsOption::Fail as i32,
            }),
            options,
            ..Default::default()
        };
        println!(
            "Ingested rows: {}",
            client.execute_ingest(command, batches).await?
        );
        return Ok(());
    }
    if update {
        println!("Affected rows: {}", client.execute_update(sql, None).await?);
        return Ok(());
    }
    let mut may_retry = connection.can_login();
    loop {
        let info = match connection.client.execute(sql.clone(), None).await {
            Err(error) if may_retry && connection::is_unauthenticated(&error) => {
                may_retry = false;
                connection.login().await?;
                continue;
            }
            result => result?,
        };
        let mut reconnect = false;
        for endpoint in info.endpoint {
            let ticket = endpoint
                .ticket
                .ok_or_else(|| anyhow::anyhow!("Missing result ticket"))?;
            let mut batches = match connection.client.do_get(ticket).await {
                Err(error) if may_retry && connection::is_unauthenticated(&error) => {
                    reconnect = true;
                    break;
                }
                result => result?,
            };
            // Never restart once a result stream has been accepted, including
            // streams that fail before returning their first batch.
            may_retry = false;
            while let Some(batch) = batches.try_next().await? {
                print_batches(&[batch])?;
            }
        }
        if !reconnect {
            return Ok(());
        }
        may_retry = false;
        connection.login().await?;
    }
}
