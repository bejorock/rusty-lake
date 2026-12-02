//! Host-owned SQL handling for explicitly selected sessions without a catalog.
use std::time::Duration;

use tonic::{metadata::MetadataMap, Status};
use uuid::Uuid;

/// Flight SQL handshake header for selecting a non-warehouse session.
/// The sole supported value is `catalog-free`, without a warehouse header.
pub const SESSION_HEADER: &str = "x-rusty-lake-session";

/// Opt-in handler for SQL updates in catalog-free, delegated-identity sessions.
/// The controller never plans these statements or sends them to workers.
#[tonic::async_trait]
pub trait CatalogFreeSql: Send + Sync + 'static {
    /// Check whether the verified UUID is currently allowed a catalog-free
    /// session. Called at login, before each RPC, and again before dispatching
    /// a statement after reading its complete Flight stream.
    async fn authorize(&self, principal: Uuid) -> anyhow::Result<bool>;

    /// Parse and authorize the individual operation. The host owns execution
    /// deadlines, idempotency for any request ID, and safe cancellation or
    /// recovery. Return only client-safe statuses and an affected row count.
    async fn execute_update(
        &self,
        principal: Uuid,
        sql: &str,
        request_id: Option<&str>,
    ) -> Result<i64, Status>;
}

pub(crate) fn requested(metadata: &MetadataMap) -> Result<bool, Status> {
    let headers = metadata.get_all(SESSION_HEADER);
    let mut values = headers.iter();
    let Some(value) = values.next() else {
        return Ok(false);
    };
    if value.as_bytes() != b"catalog-free"
        || values.next().is_some()
        || metadata.contains_key(crate::WAREHOUSE_HEADER)
    {
        return Err(Status::invalid_argument(
            "Select catalog-free mode without a warehouse at login",
        ));
    }
    Ok(true)
}

pub(crate) async fn authorized(handler: &dyn CatalogFreeSql, id: Uuid) -> Result<bool, Status> {
    if id.is_nil() {
        return Ok(false);
    }
    let unavailable = || Status::unavailable("Catalog-free authorization unavailable");
    tokio::time::timeout(Duration::from_secs(5), handler.authorize(id))
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())
}

pub(crate) fn denied() -> Status {
    Status::permission_denied("Catalog-free session access denied")
}
