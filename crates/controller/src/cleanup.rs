//! Offline cleanup only: ownership lock plus an explicit operator quiescence
//! assertion. Destructive partial failure retains an opaque global write barrier.
use crate::control::Control;

pub(crate) async fn run(
    options: &crate::maintenance::CleanupOptions<'_>,
    root: &str,
    control: &Control,
    write_report: impl Fn(&lance::CleanupReport) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let target = options.target;
    control.admit_namespace_change().await?;
    let path = lance::parse_path(target)?;
    let catalog = lance::LanceCatalog::open(root).await?;
    let provider = catalog.table_at(&path).await?;
    let target_identity = lance::prepare_cleanup(&provider).await?;
    // Preview and all validation happen before an irreversible-operation barrier.
    let preview = lance::cleanup_table(
        &target_identity,
        options.retain_days,
        options.orphans_only,
        false,
    )
    .await?;
    write_report(&preview)?;
    if !options.execute {
        return Ok(());
    }
    anyhow::ensure!(
        options.confirm_quiescent,
        "Cleanup requires stopped readers/writers and explicit confirmation"
    );
    let intent = lance::WriteIntent {
        kind: lance::WriteKind::Dml,
        uri: crate::control::postgres::OPAQUE_URI.into(),
        read_version: 1,
        mutation_id: String::new(),
        creation_transaction: "opaque".into(),
    };
    let key = lance::ledger_key(&path);
    let op = control
        .begin_request(
            key,
            &format!(
                "OFFLINE CLEANUP {target} retain_days={} orphans_only={}",
                options.retain_days, options.orphans_only
            ),
            intent,
            None,
            None,
        )
        .await?;
    // Never clear this barrier on a partial error. An operator must investigate;
    // automatic fencing of a manifest cannot stop already-running file deletions.
    let report = lance::cleanup_table(
        &target_identity,
        options.retain_days,
        options.orphans_only,
        true,
    )
    .await?;
    anyhow::ensure!(
        report.failed_deletes == Some(0),
        "Some deletes failed; cleanup barrier retained as {}",
        op.id
    );
    control.committed(&op.id, 0).await?;
    write_report(&report)
}
