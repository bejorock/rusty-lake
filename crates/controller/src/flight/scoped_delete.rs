//! Filtered DELETE is admitted only against the bound warehouse and journal.
use datafusion::common::DataFusionError;
use lance::RelationKind;
use tonic::Status;

use super::{
    scoped_write::scoped_write_state, status::write_status, write::JournaledMutation, SqlService,
};
use crate::{
    auth::Caller,
    authorization::{Access, Privilege},
    catalog::management::ScopedDelete,
};

impl SqlService {
    pub(super) async fn execute_scoped_delete(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: Caller,
        delete: ScopedDelete,
    ) -> Result<i64, Status> {
        let write = scoped_write_state(&caller)?;
        let request_id = request_id.ok_or_else(|| {
            Status::invalid_argument("Scoped DELETE requires an erica-request-id UUID")
        })?;
        let key = lance::ledger_key(&delete.path);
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
            if !policy.allows_relation(
                principal,
                &delete.path,
                RelationKind::Table,
                Privilege::Delete,
            ) {
                return Err(Status::permission_denied(
                    "Insufficient warehouse privileges",
                ));
            }
            Ok(principal.ownership_subject.to_string())
        };
        let owner = authorize(&caller)?;
        let replay = tokio::time::timeout(
            timeout,
            write
                .journal
                .request_result(&request_id, sql, Some(&key), Some(&owner)),
        )
        .await;
        authorize(&self.current_scoped_caller(&caller, &write).await?)?;
        if let Some(rows) = replay
            .map_err(|_| Status::deadline_exceeded("Warehouse DELETE evidence timed out"))??
        {
            return Ok(rows);
        }
        tokio::time::timeout(timeout, write.journal.admit(&key))
            .await
            .map_err(|_| Status::deadline_exceeded("Warehouse write admission timed out"))??;
        let mutation = tokio::time::timeout(timeout, async {
            let (plan, intent) = snapshot
                .prepare_delete(&delete.path, &delete.predicate)
                .await
                .map_err(|err| match err {
                    DataFusionError::Plan(_) => {
                        Status::invalid_argument("Invalid scoped DELETE target or predicate")
                    }
                    _ => Status::unavailable("Warehouse DELETE target unavailable"),
                })?;
            let ctx = self
                .app
                .remote_session()
                .await
                .map_err(|_| Status::unavailable("Warehouse scheduler unavailable"))?;
            Ok::<_, Status>(JournaledMutation {
                ctx,
                plan,
                intent,
                key,
            })
        })
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse DELETE planning timed out"))??;
        authorize(&self.current_scoped_caller(&caller, &write).await?)?;

        let service = self.clone();
        let sql = sql.to_owned();
        // Submission is detached like INSERT: a disconnected client cannot
        // release the lane while the pinned worker commit may still publish.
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
