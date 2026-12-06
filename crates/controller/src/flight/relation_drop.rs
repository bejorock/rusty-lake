//! Metadata-only relation deletion, with replay bound to the original identity.
use lance::{ObjectPath, RelationKind};
use tonic::{Code, Status};

use super::{
    scoped_write::scoped_write_state,
    status::{operation_error, write_status},
    SqlService,
};
use crate::{auth::Caller, authorization::Access, control::journal::DroppedRelation};

fn journal_error(status: Status) -> Status {
    if status.code() == Code::Internal {
        Status::unavailable("Warehouse journal unavailable")
    } else {
        status
    }
}

impl SqlService {
    pub(super) async fn execute_scoped_relation_drop(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: Caller,
        kind: RelationKind,
        path: ObjectPath,
    ) -> Result<i64, Status> {
        let write = scoped_write_state(&caller)?;
        let command = match kind {
            RelationKind::View => "DROP VIEW",
            RelationKind::Table => "DROP TABLE",
        };
        let request_id = request_id.ok_or_else(|| {
            Status::invalid_argument(format!(
                "Scoped {command} requires an erica-request-id UUID"
            ))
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

        if let Some((operation_id, dropped)) = journal
            .relation_drop_request(&request_id, &key, sql, &owner, kind)
            .map_err(journal_error)?
        {
            let original = dropped.identity();
            // Do not resolve a current relation with this name, even if it has
            // the same owner. A request ID never authorizes new publication.
            policy.authorize_relation_drop_replay(principal, &path, original)?;
            let proof = tokio::time::timeout(
                self.app.execution_timeout,
                journal.verify_scoped_commit(&operation_id),
            )
            .await;
            let current = self.current_scoped_caller(&caller, &write).await?;
            policy.authorize_relation_drop_replay(
                &Self::warehouse_reader(&current)?.access.principal,
                &path,
                original,
            )?;
            if let Some(proof) = proof.map_err(|_| {
                Status::deadline_exceeded(format!("Warehouse {command} evidence timed out"))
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

        let original = policy.require_drop_owner(principal, &path, kind)?;
        let intent = tokio::time::timeout(self.app.execution_timeout, async {
            journal.reconcile(None).await.map_err(journal_error)?;
            journal.admit_namespace_change().map_err(journal_error)?;
            let prepared = match kind {
                RelationKind::View => snapshot.prepare_drop_view(&path, original).await,
                RelationKind::Table => snapshot.prepare_drop_table(&path, original).await,
            };
            prepared.map_err(|_| {
                Status::failed_precondition(format!(
                    "Warehouse {command} preconditions were not met"
                ))
            })
        })
        .await
        .map_err(|_| {
            Status::deadline_exceeded(format!("Warehouse {command} validation timed out"))
        })??;
        let current = self.current_scoped_caller(&caller, &write).await?;
        policy.require_drop_owner(
            &Self::warehouse_reader(&current)?.access.principal,
            &path,
            kind,
        )?;

        // Keep the warehouse write gate across both durable records and Lance
        // publication, even if the client disconnects after admission.
        let sql = sql.to_owned();
        tokio::spawn(async move {
            let _gate = gate;
            let store = journal.clone();
            let publish_intent = intent.clone();
            let op = tokio::task::spawn_blocking(move || {
                store
                    .begin_relation_drop(
                        key,
                        &sql,
                        intent,
                        &request_id,
                        &owner,
                        DroppedRelation::new(kind, original),
                    )
                    .map_err(journal_error)
            })
            .await
            .map_err(write_status)??;
            let published = match kind {
                RelationKind::View => {
                    snapshot
                        .publish_drop_view(&publish_intent, &path, original)
                        .await
                }
                RelationKind::Table => {
                    snapshot
                        .publish_drop_table(&publish_intent, &path, original)
                        .await
                }
            };
            if published.is_err() {
                let proof = journal.verify_scoped_commit(&op.id).await.map_err(|_| {
                    operation_error(
                        &op.id,
                        &format!("Warehouse {command} publication could not be confirmed"),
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
                            &format!("Warehouse {command} completion could not be recorded"),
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
