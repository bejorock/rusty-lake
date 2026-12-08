use super::ColdScopedJournal;
use std::{fs, path::Path};
use uuid::Uuid;

fn image(root: &str, generation: Uuid) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({"format":2,"root":root,"scoped":{"warehouse_id":"alpha","catalog_generation":generation},"operations":{}})).unwrap()
}

#[test]
fn cold_journal_enforces_native_lock_exact_binding_and_empty_destination() {
    let tmp = tempfile::tempdir().unwrap();
    let root = "s3://a-test/catalog";
    let generation = Uuid::new_v4();
    let path = tmp.path().join("a");
    let bytes = image(root, generation);
    let claim = ColdScopedJournal::install_new(&path, root, "alpha", generation, &bytes).unwrap();
    assert_eq!(claim.bytes(), bytes);
    assert!(ColdScopedJournal::open_existing(&path, root, "alpha", generation).is_err());
    drop(claim);
    assert!(ColdScopedJournal::open_existing(&path, root, "beta", generation).is_err());
    assert!(ColdScopedJournal::open_existing(&path, root, "alpha", Uuid::new_v4()).is_err());
    let _source = ColdScopedJournal::open_existing(&path, root, "alpha", generation).unwrap();
    assert!(ColdScopedJournal::install_new(&path, root, "alpha", generation, &bytes).is_err());
    let missing = tmp.path().join("missing");
    assert!(ColdScopedJournal::open_existing(&missing, root, "alpha", generation).is_err());
    assert!(!missing.exists());
    assert_eq!(fs::read(path.join("operations.json")).unwrap(), bytes);
}

#[test]
fn cold_journal_refuses_pending_before_touching_destination() {
    let tmp = tempfile::tempdir().unwrap();
    let root = "s3://a-test/catalog";
    let generation = Uuid::new_v4();
    let mut value: serde_json::Value = serde_json::from_slice(&image(root, generation)).unwrap();
    let id = Uuid::new_v4().to_string();
    value["operations"][&id] = serde_json::json!({"id":id,"state":"pending","key":["db","public","x"],"sql":"INSERT INTO x VALUES (1)","intent":{"kind":"Dml","uri":"s3://a-test/catalog/ds","read_version":1,"creation_transaction":Uuid::new_v4().to_string(),"mutation_id":Uuid::new_v4().to_string()}});
    let target = tmp.path().join(Path::new("new"));
    assert!(ColdScopedJournal::install_new(
        &target,
        root,
        "alpha",
        generation,
        &serde_json::to_vec(&value).unwrap()
    )
    .is_err());
    assert!(!target.exists());
}
