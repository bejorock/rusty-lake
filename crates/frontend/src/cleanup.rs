//! Offline cleanup only: ownership lock plus an explicit operator quiescence
//! assertion. Destructive partial failure retains an opaque global write barrier.
use crate::{configuration::Args, control::Control};

pub(crate) async fn run(args: &Args, control: &Control, target: &str) -> anyhow::Result<()> {
    control.admit_namespace_change().await?;
    let parts: Vec<_> = target.split('.').collect();
    let [database, schema, table] = parts.as_slice() else {
        anyhow::bail!("Cleanup target must be database.schema.table");
    };
    for part in &parts {
        lance::validate_schema(part)?;
    }
    let catalog = lance::LanceCatalog::open(&args.catalog_root).await?;
    let catalog = catalog.for_database(database).await?;
    let provider = catalog.table_in(schema, table).await?;
    let target_identity = lance::prepare_cleanup(&provider).await?;
    // Preview and all validation happen before an irreversible-operation barrier.
    let preview =
        lance::cleanup_table(&target_identity, args.retain_days, args.orphans_only, false).await?;
    println!("{}", serde_json::to_string_pretty(&preview)?);
    if !args.execute_cleanup {
        return Ok(());
    }
    anyhow::ensure!(
        args.confirm_quiescent,
        "Cleanup requires stopped readers/writers and explicit confirmation"
    );
    let intent = lance::WriteIntent {
        kind: lance::WriteKind::Dml,
        uri: crate::control::postgres::OPAQUE_URI.into(),
        read_version: 1,
        mutation_id: String::new(),
        creation_transaction: "opaque".into(),
    };
    let key = [database.to_string(), schema.to_string(), table.to_string()];
    let op = control
        .begin_request(
            key,
            &format!(
                "OFFLINE CLEANUP {target} retain_days={} orphans_only={}",
                args.retain_days, args.orphans_only
            ),
            intent,
            None,
        )
        .await?;
    // Never clear this barrier on a partial error. An operator must investigate;
    // automatic fencing of a manifest cannot stop already-running file deletions.
    let report =
        lance::cleanup_table(&target_identity, args.retain_days, args.orphans_only, true).await?;
    anyhow::ensure!(
        report.failed_deletes == Some(0),
        "Some deletes failed; cleanup barrier retained as {}",
        op.id
    );
    control.committed(&op.id, 0).await?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
