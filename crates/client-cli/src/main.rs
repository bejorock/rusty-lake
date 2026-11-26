//! Standalone Flight SQL client: cargo run -p client-cli --
//! 'SELECT * FROM events ORDER BY id'
use arrow::util::pretty::print_batches;
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::TryStreamExt;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let first = args.next().unwrap_or_else(|| "SELECT 1 AS value".into());
    let ingest = first == "--ingest";
    let update = first == "--update";
    let sql = if update {
        args.next()
            .ok_or_else(|| anyhow::anyhow!("Usage: client-cli --update 'CREATE TABLE ...'"))?
    } else {
        first
    };
    let uri = std::env::var("FLIGHT_SQL_URI").unwrap_or_else(|_| "http://127.0.0.1:50060".into());
    let channel = tonic::transport::Endpoint::from_shared(uri)?
        .connect()
        .await?;
    let mut client = FlightSqlServiceClient::new(channel);
    if let Ok(id) = std::env::var("ERICA_REQUEST_ID") {
        client.set_header("erica-request-id", id);
    }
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
    let info = client.execute(sql, None).await?;
    for endpoint in info.endpoint {
        let ticket = endpoint
            .ticket
            .ok_or_else(|| anyhow::anyhow!("Missing result ticket"))?;
        let mut batches = client.do_get(ticket).await?;
        while let Some(batch) = batches.try_next().await? {
            print_batches(&[batch])?;
        }
    }
    Ok(())
}
