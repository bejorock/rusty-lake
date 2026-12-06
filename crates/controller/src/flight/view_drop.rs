//! Metadata-only deletion of an owned view, with replay bound to its original identity.
use lance::ViewPath;
use tonic::{Code, Status};

use super::{
    scoped_write::scoped_write_state,
    status::{operation_error, write_status},
    SqlService,
};
use crate::{auth::Caller, authorization::Access};

fn journal_error(status: Status) -> Status {
    if status.code() == Code::Internal {
        Status::unavailable("Warehouse journal unavailable")
    } else {
        status
    }
}

impl SqlService {
    pub(super) async fn execute_scoped_drop_view(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: Caller,
        path: ViewPath,
    ) -> Result<i64, Status> {
        let write = scoped_write_state(&caller)?;
        let request_id = request_id.ok_or_else(|| {
            Status::invalid_argument("Scoped DROP VIEW requires an erica-request-id UUID")
        })?;
        let gate = tokio::time::timeout(
            self.app.execution_timeout,
            write.namespace_gate.clone().write_owned(),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse namespace write gate timed out"))?;
        let (caller, snapshot) = self.current_scoped_write(&caller, &write).await?;
        let principal = &Self::warehouse_reader(&caller)?.access.principal;
        let owner = principal.id.to_string();
        let policy = Access::for_snapshot(snapshot.ownership());
        let key = lance::ledger_key(&path);
        let journal = write.journal.scoped_journal()?.clone();

        if let Some(op) = journal
            .view_drop_request(&request_id, &key, sql, &owner)
            .map_err(journal_error)?
        {
            let original = op.dropped_view.ok_or_else(|| {
                Status::failed_precondition("Missing original view drop identity")
            })?;
            // Do not resolve a current view with this name, even if it has the
            // same owner. A request ID never authorizes new publication.
            policy.authorize_view_drop_replay(principal, &path, original)?;
            let proof = tokio::time::timeout(
                self.app.execution_timeout,
                journal.verify_scoped_commit(&op.id),
            )
            .await;
            let current = self.current_scoped_caller(&caller, &write).await?;
            policy.authorize_view_drop_replay(
                &Self::warehouse_reader(&current)?.access.principal,
                &path,
                original,
            )?;
            if let Some(proof) = proof.map_err(|_| {
                Status::deadline_exceeded("Warehouse view drop evidence timed out")
            })?? {
                tokio::task::spawn_blocking(move || {
                    let _gate = gate;
                    proof.record()
                })
                .await
                .map_err(write_status)??;
            }
            return Ok(0);
        }

        let original = policy.require_view_owner(principal, &path)?;
        let intent = tokio::time::timeout(self.app.execution_timeout, async {
            journal.reconcile(None).await.map_err(journal_error)?;
            journal.admit_namespace_change().map_err(journal_error)?;
            snapshot
                .prepare_drop_view(&path, original)
                .await
                .map_err(|_| {
                    Status::failed_precondition("Warehouse view drop preconditions were not met")
                })
        })
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse view drop validation timed out"))??;
        let current = self.current_scoped_caller(&caller, &write).await?;
        policy.require_view_owner(&Self::warehouse_reader(&current)?.access.principal, &path)?;

        // Keep the warehouse write gate across both durable records and Lance
        // publication, even if the client disconnects after admission.
        let sql = sql.to_owned();
        tokio::spawn(async move {
            let _gate = gate;
            let store = journal.clone();
            let publish_intent = intent.clone();
            let op = tokio::task::spawn_blocking(move || {
                store
                    .begin_view_drop(key, &sql, intent, &request_id, &owner, original)
                    .map_err(journal_error)
            })
            .await
            .map_err(write_status)??;
            if snapshot
                .publish_drop_view(&publish_intent, &path, original)
                .await
                .is_err()
            {
                let proof = journal.verify_scoped_commit(&op.id).await.map_err(|_| {
                    operation_error(
                        &op.id,
                        "Warehouse view drop publication could not be confirmed",
                    )
                })?;
                if let Some(proof) = proof {
                    tokio::task::spawn_blocking(move || proof.record())
                        .await
                        .map_err(write_status)??;
                }
            } else {
                tokio::task::spawn_blocking(move || {
                    journal.committed(&op.id, 0).map_err(|_| {
                        operation_error(
                            &op.id,
                            "Warehouse view drop completion could not be recorded",
                        )
                    })
                })
                .await
                .map_err(write_status)??;
            }
            Ok(0)
        })
        .await
        .map_err(write_status)?
    }
}
