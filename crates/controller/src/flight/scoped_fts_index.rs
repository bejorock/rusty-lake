//! Owner-only, journaled native index and table maintenance in the bound warehouse.
use std::sync::Arc;

use datafusion::common::DataFusionError;
use tonic::Status;

use super::{
    scoped_write::scoped_write_state, status::write_status, write::JournaledMutation, SqlService,
};
use crate::{
    auth::Caller,
    authorization::Access,
    catalog::indexes::{ScopedFtsIndex, ScopedFtsIndexAction},
};

impl SqlService {
    pub(super) async fn execute_scoped_fts_index(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: Caller,
        index: ScopedFtsIndex,
    ) -> Result<i64, Status> {
        let write = scoped_write_state(&caller)?;
        let request_id = request_id.ok_or_else(|| {
            Status::invalid_argument(match index.action {
                ScopedFtsIndexAction::Maintenance(_) => {
                    "Scoped table maintenance requires an erica-request-id UUID"
                }
                ScopedFtsIndexAction::Create { .. } => {
                    "Scoped FTS index creation requires an erica-request-id UUID"
                }
                ScopedFtsIndexAction::Optimize => {
                    "Scoped FTS index optimization requires an erica-request-id UUID"
                }
                ScopedFtsIndexAction::Drop => {
                    "Scoped FTS index drop requires an erica-request-id UUID"
                }
            })
        })?;
        let key = lance::ledger_key(&index.path);
        let timeout = self.app.execution_timeout;
        let gate = tokio::time::timeout(timeout, write.namespace_gate.clone().read_owned())
            .await
            .map_err(|_| Status::deadline_exceeded("Warehouse namespace write gate timed out"))?;
        let lane = tokio::time::timeout(timeout, write.lanes.acquire(key.clone()))
            .await
            .map_err(|_| Status::deadline_exceeded("Warehouse write lane timed out"))??;
        let (caller, snapshot) = self.current_scoped_write(&caller, &write).await?;
        let policy = Access::for_snapshot(snapshot.ownership());
        let authorize = |caller: &Caller| {
            let principal = &Self::warehouse_reader(caller)?.access.principal;
            policy.require_table_owner(principal, &index.path)?;
            Ok::<_, Status>(principal.ownership_subject.to_string())
        };
        let owner = authorize(&caller)?;
        // Replays look up the original receipt before preflight or scheduling.
        let replay = tokio::time::timeout(
            timeout,
            write
                .journal
                .request_result(&request_id, sql, Some(&key), Some(&owner)),
        )
        .await;
        authorize(&self.current_scoped_caller(&caller, &write).await?)?;
        if let Some(rows) = replay
            .map_err(|_| Status::deadline_exceeded("Warehouse FTS index evidence timed out"))??
        {
            return Ok(rows);
        }
        tokio::time::timeout(timeout, write.journal.admit(&key))
            .await
            .map_err(|_| Status::deadline_exceeded("Warehouse write admission timed out"))??;
        let mutation = tokio::time::timeout(timeout, async {
            let prepared = match &index.action {
                ScopedFtsIndexAction::Maintenance(action)=>snapshot.prepare_table_maintenance(&index.path,action).await,
                ScopedFtsIndexAction::Create { column } =>
                    snapshot.prepare_create_fts_index(&index.path, column, &index.name).await,
                ScopedFtsIndexAction::Optimize =>
                    snapshot.prepare_optimize_fts_index(&index.path, &index.name).await,
                ScopedFtsIndexAction::Drop =>
                    snapshot.prepare_drop_fts_index(&index.path, &index.name).await,
            };
            let (provider, intent) = prepared.map_err(|err| match err {
                DataFusionError::Plan(_) | DataFusionError::ArrowError(..) => {
                    Status::invalid_argument(match index.action {
                        ScopedFtsIndexAction::Maintenance(_) => "Invalid scoped table maintenance target or operation",
                        ScopedFtsIndexAction::Create { .. } => "Invalid scoped FTS index target, column or name, or index already exists",
                        ScopedFtsIndexAction::Optimize | ScopedFtsIndexAction::Drop => "Target is not a supported scoped inverted index",
                    })
                }
                _ => Status::unavailable("Warehouse FTS index target unavailable"),
            })?;
            let ctx = self.app.remote_session().await.map_err(|_| Status::unavailable("Warehouse scheduler unavailable"))?;
            let plan = ctx.read_table(Arc::new(provider)).map_err(write_status)?.into_unoptimized_plan();
            Ok::<_, Status>(JournaledMutation { ctx, plan, intent, key })
        }).await.map_err(|_| Status::deadline_exceeded("Warehouse FTS index planning timed out"))??;
        authorize(&self.current_scoped_caller(&caller, &write).await?)?;

        let service = self.clone();
        let sql = sql.to_owned();
        // Do not release the lane on client disconnect while publication is possible.
        tokio::spawn(async move {
            let (_gate, _lane) = (gate, lane);
            service
                .execute_journaled_mutation(
                    &write.journal,
                    mutation,
                    &sql,
                    Some(request_id),
                    Some(owner),
                )
                .await
        })
        .await
        .map_err(write_status)?
    }
}
