//! Standard Arrow Flight upload decoding. Batches are validated and spooled to
//! a private IPC file before any table is declared.
use arrow_flight::{decode::FlightRecordBatchStream, error::FlightError, FlightData};
use datafusion::arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use futures::{Stream, StreamExt};
#[cfg(test)]
use lance::{LanceCatalog, WriteOptions};
use sha2::{Digest, Sha256};
#[cfg(test)]
use std::sync::Arc;
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
};
use tonic::Status;

use super::{internal, invalid};

/// Decode with Arrow's official Flight decoder. Spool validated batches to a
/// private IPC file before declaring a table. Network interruption/invalid input
/// therefore cannot commit a partial upload. At most one decoded batch is queued.
#[cfg(test)]
pub async fn ingest<S>(
    catalog: &Arc<LanceCatalog>,
    table: &str,
    options: WriteOptions,
    limit: u64,
    stream: S,
) -> Result<i64, Status>
where
    S: Stream<Item = Result<FlightData, Status>> + Send + 'static,
{
    ingest_in(
        catalog,
        lance::DEFAULT_SCHEMA,
        table,
        options,
        limit,
        stream,
    )
    .await
}

#[cfg(test)]
pub async fn ingest_in<S>(
    catalog: &Arc<LanceCatalog>,
    schema: &str,
    table: &str,
    options: WriteOptions,
    limit: u64,
    stream: S,
) -> Result<i64, Status>
where
    S: Stream<Item = Result<FlightData, Status>> + Send + 'static,
{
    let (reader, _) = decode_ingest(limit, stream).await?.into_parts();
    let change = lance::CatalogChange::CreateTable {
        path: vec![catalog.database().into(), schema.into(), table.into()],
        if_not_exists: false,
    };
    let intent = lance::prepare_catalog_write(catalog.root())
        .await
        .map_err(internal)?;
    lance::validate_catalog_change(&intent, &change)
        .await
        .map_err(invalid)?;
    let rows = lance::publish_catalog_change(&intent, &change, Some(Box::new(reader)), options)
        .await
        .map_err(internal)?;
    i64::try_from(rows).map_err(internal)
}

/// A complete, validated upload and its canonical IPC digest. Owning the
/// reader retains the private spool file until publication or cancellation.
pub(crate) struct DecodedUpload {
    reader: StreamReader<File>,
    digest: String,
}

impl DecodedUpload {
    pub(crate) fn into_parts(self) -> (StreamReader<File>, String) {
        (self.reader, self.digest)
    }
}

pub(crate) async fn decode_ingest<S>(limit: u64, stream: S) -> Result<DecodedUpload, Status>
where
    S: Stream<Item = Result<FlightData, Status>> + Send + 'static,
{
    let mut received = 0u64;
    let stream = stream.map(move |message| {
        message.map_err(FlightError::from).and_then(|data| {
            received = received
                .checked_add(
                    (data.data_header.len() + data.data_body.len() + data.app_metadata.len())
                        as u64,
                )
                .ok_or_else(|| {
                    FlightError::from(Status::resource_exhausted("Upload size overflow"))
                })?;
            if received > limit {
                return Err(FlightError::from(Status::resource_exhausted(
                    "Upload exceeds max-upload-bytes",
                )));
            }
            Ok(data)
        })
    });
    let mut batches = FlightRecordBatchStream::new_from_flight_data(stream);
    let mut writer: Option<StreamWriter<std::fs::File>> = None;
    let mut rows = 0i64;
    while let Some(batch) = batches.next().await {
        let batch = batch.map_err(Status::from)?;
        rows = rows
            .checked_add(i64::try_from(batch.num_rows()).map_err(internal)?)
            .ok_or_else(|| Status::out_of_range("Too many rows"))?;
        writer = Some(
            tokio::task::spawn_blocking(move || -> Result<_, Status> {
                let mut writer = match writer {
                    Some(writer) => writer,
                    None => StreamWriter::try_new(
                        tempfile::tempfile().map_err(internal)?,
                        &batch.schema(),
                    )
                    .map_err(invalid)?,
                };
                writer.write(&batch).map_err(invalid)?;
                Ok(writer)
            })
            .await
            .map_err(internal)??,
        );
    }
    let arrow_schema = batches
        .schema()
        .cloned()
        .ok_or_else(|| Status::invalid_argument("Arrow schema is required"))?;
    tokio::task::spawn_blocking(move || -> Result<_, Status> {
        let mut writer = match writer {
            Some(writer) => writer,
            None => StreamWriter::try_new(tempfile::tempfile().map_err(internal)?, &arrow_schema)
                .map_err(invalid)?,
        };
        writer.finish().map_err(invalid)?;
        let mut file = writer.into_inner().map_err(invalid)?;
        file.seek(SeekFrom::Start(0)).map_err(internal)?;
        let mut digest = Sha256::new();
        let mut buffer = [0; 65536];
        loop {
            let n = file.read(&mut buffer).map_err(internal)?;
            if n == 0 {
                break;
            }
            digest.update(&buffer[..n]);
        }
        file.seek(SeekFrom::Start(0)).map_err(internal)?;
        Ok(DecodedUpload {
            reader: StreamReader::try_new(file, None).map_err(invalid)?,
            digest: format!("{:x}", digest.finalize()),
        })
    })
    .await
    .map_err(internal)?
}
