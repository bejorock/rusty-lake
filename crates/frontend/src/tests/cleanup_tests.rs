use crate::{
    configuration::Args,
    control::{postgres::OPAQUE_URI, Journal},
};
use clap::Parser;

#[test]
fn cleanup_cli_defaults_to_preview_and_requires_explicit_quiescence() {
    let args = Args::try_parse_from([
        "frontend",
        "--catalog-root",
        "/tmp/catalog",
        "--cleanup-table",
        "erica.public.docs",
    ])
    .unwrap();
    assert!(!args.execute_cleanup);
    assert_eq!(args.retain_days, 30);
    assert!(Args::try_parse_from([
        "frontend",
        "--catalog-root",
        "/tmp/catalog",
        "--cleanup-table",
        "erica.public.docs",
        "--execute-cleanup"
    ])
    .is_err());
    assert!(Args::try_parse_from([
        "frontend",
        "--catalog-root",
        "/tmp/catalog",
        "--orphans-only"
    ])
    .is_err());
    assert!(Args::try_parse_from([
        "frontend",
        "--catalog-root",
        "/tmp/catalog",
        "--cleanup-table",
        "erica.public.docs",
        "--execute-cleanup",
        "--confirm-quiescent"
    ])
    .is_ok());
}
#[tokio::test]
async fn interrupted_cleanup_barrier_survives_restart_and_blocks_every_destination() {
    let dir = tempfile::tempdir().unwrap();
    let key = ["erica".into(), "public".into(), "docs".into()];
    let other = ["erica".into(), "public".into(), "other".into()];
    let intent = lance::WriteIntent {
        kind: lance::WriteKind::Dml,
        uri: OPAQUE_URI.into(),
        read_version: 1,
        mutation_id: String::new(),
        creation_transaction: "opaque".into(),
    };
    let journal = Journal::open(dir.path(), "local-root").unwrap();
    journal
        .begin_request(key, "OFFLINE CLEANUP", intent.clone(), None)
        .unwrap();
    assert!(journal.admit(&other).await.is_err());
    assert!(journal
        .begin_request(other.clone(), "another cleanup", intent, None)
        .is_err());
    drop(journal);
    let journal = Journal::open(dir.path(), "local-root").unwrap();
    assert!(journal.admit(&other).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
    assert_eq!(journal.operations().unwrap()[0].state, "pending");
}
