//! Offline operator actions using the same ownership and recovery checks as the server.
use std::path::Path;

#[cfg(test)]
mod cold_journal_tests;

use crate::{
    control::{Journal, Postgres},
    server::open_control,
};

pub use crate::authorization::inventory::{
    access_inventory, AccessInventory, AccountEntry, GrantEntry, MembershipEntry, ResourceEntry,
    RoleEntry,
};
pub use crate::control::journal::ColdScopedJournal;
pub use lance::CleanupReport;

/// Select a table and the offline cleanup policy.
pub struct CleanupOptions<'a> {
    pub target: &'a str,
    pub retain_days: u32,
    pub orphans_only: bool,
    pub execute: bool,
    pub confirm_quiescent: bool,
}

/// Imports into an empty PostgreSQL journal without changing the local journal.
pub async fn import_local_state(
    root: &str,
    database: &str,
    state_dir: &Path,
) -> anyhow::Result<()> {
    let postgres = Postgres::open(database, root).await?;
    let local = Journal::open(state_dir, root)?;
    postgres.import(local.operations()?).await?;
    Ok(())
}

/// Verified durable outcome of an offline recovery operation.
pub struct RecoveryResult {
    pub id: String,
    pub state: String,
    pub rows: Option<i64>,
}

/// Recover an interrupted write using the same state used by the server. The
/// active frontend must be stopped before this function will acquire ownership.
pub async fn recover_write(
    root: &str,
    database: Option<&str>,
    state_dir: &Path,
    id: uuid::Uuid,
) -> anyhow::Result<RecoveryResult> {
    let journal = open_control(root, database, state_dir).await?;
    journal.reconcile(None).await?;
    let operation = journal.recover(&id.to_string()).await?;
    Ok(RecoveryResult {
        id: operation.id,
        state: operation.state,
        rows: operation.rows,
    })
}

/// Preview cleanup and optionally execute it. `write_report` receives the
/// preview before destructive work and the final report after a successful
/// execution. Destructive cleanup requires caller-confirmed quiescence.
pub async fn cleanup_table(
    root: &str,
    database: Option<&str>,
    state_dir: &Path,
    options: CleanupOptions<'_>,
    write_report: impl Fn(&CleanupReport) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let journal = open_control(root, database, state_dir).await?;
    journal.reconcile(None).await?;
    crate::cleanup::run(&options, root, &journal, write_report).await
}
