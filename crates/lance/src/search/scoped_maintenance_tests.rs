use super::*;
use crate::{MaintenanceKind, ScanStorage, ScanStorageResolver, TableMaintenance as M};
use futures::TryStreamExt;

struct Worker(MaintenanceKind, String);
#[async_trait]
impl ScanStorageResolver for Worker {
    async fn resolve(&self, _: &str, _: &str) -> Option<ScanStorage> {
        None
    }
    async fn resolve_table_maintenance(
        &self,
        scope: &str,
        uri: &str,
        kind: MaintenanceKind,
    ) -> Option<ScanStorage> {
        (scope == "bound" && uri == self.1 && self.0 == kind).then_some(ScanStorage::Local)
    }
}

#[tokio::test]
async fn scoped_table_maintenance_requires_exact_worker_authority_and_original_slot() {
    for (label, action) in [
        (
            "vector_create",
            M::CreateVectorIndex {
                column: "v".into(),
                name: "idx".into(),
                partitions: 1,
                metric: "l2".into(),
            },
        ),
        (
            "vector_optimize",
            M::OptimizeVectorIndex { name: "idx".into() },
        ),
        ("vector_noop", M::OptimizeVectorIndex { name: "idx".into() }),
        ("vector_drop", M::DropVectorIndex { name: "idx".into() }),
        (
            "compact",
            M::Compact {
                target_rows: 1000000,
            },
        ),
        (
            "compact_noop",
            M::Compact {
                target_rows: 1000000,
            },
        ),
        (
            "rewrite",
            M::Rewrite {
                column: "body".into(),
                target_rows: 1000000,
            },
        ),
    ] {
        let (_root, mut table, mut intent) = fixture(label).await;
        intent.kind = crate::WriteKind::ScopedMaintenance;
        table.operation = Operation::MaintenanceScoped(action.clone());
        let table = table.with_index_scope("bound".into()).unwrap();
        let mut bytes = Vec::new();
        let exec = Arc::new(FtsExec::new(table.clone(), None).unwrap());
        crate::physical_codec()
            .try_encode(exec, &mut bytes)
            .unwrap();
        let worker =
            |kind| Arc::new(Worker(kind, intent.uri.clone())) as Arc<dyn ScanStorageResolver>;
        let run = |grant| {
            let bytes = bytes.clone();
            async move {
                let exec = crate::physical_codec_for_executor(None, grant).try_decode(
                    &bytes,
                    &[],
                    &TaskContext::default(),
                )?;
                exec.execute(0, Arc::new(TaskContext::default()))?
                    .try_collect::<Vec<_>>()
                    .await
            }
        };
        let wrong = if action.kind() == MaintenanceKind::Compact {
            MaintenanceKind::DropVectorIndex
        } else {
            MaintenanceKind::Compact
        };
        assert!(run(None).await.is_err());
        assert!(run(Some(worker(wrong))).await.is_err());
        assert_eq!(
            lance_sdk::Dataset::open(&intent.uri)
                .await
                .unwrap()
                .version_id(),
            intent.read_version
        );
        assert!(crate::resolve_write(&intent).await.is_err());
        run(Some(worker(action.kind())))
            .await
            .unwrap_or_else(|e| panic!("{label}: {e}"));
        run(Some(worker(action.kind())))
            .await
            .unwrap_or_else(|e| panic!("replay {label}: {e}"));
        let ds = lance_sdk::Dataset::open(&intent.uri).await.unwrap();
        assert_eq!(ds.version_id(), intent.read_version + 1);
        assert_eq!(action.committed(&ds, &intent).await.unwrap(), Some(0));
        assert_eq!(
            M::Compact { target_rows: 7 }
                .committed(&ds, &intent)
                .await
                .unwrap(),
            None
        );
        let mut wrong = intent.clone();
        wrong.creation_transaction = uuid::Uuid::new_v4().to_string();
        assert_eq!(action.committed(&ds, &wrong).await.unwrap(), None);
    }
}
