//! One-host durable intent ledger. Atomic replacement + fsync before submission.
//! This does not elect an owner across independent hosts. Explicit offline write
//! recovery can occupy a worker's fixed manifest slot with a durable fence.
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, TryLockError},
};
use tonic::Status;

pub(crate) type Key = [String; 3];
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Operation {
    pub id: String,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    pub key: Key,
    pub sql: String,
    pub intent: lance::WriteIntent,
    pub state: String,
    pub rows: Option<i64>,
}

pub(crate) const MAX_INSPECTED_OPERATIONS: usize = 100;

pub(crate) struct PendingOperation {
    pub id: String,
    pub blocks_all_writes: bool,
}

pub(crate) struct PendingOperations {
    pub entries: Vec<PendingOperation>,
    pub truncated: bool,
}

#[derive(Default, Serialize, Deserialize)]
struct Ledger {
    format: u32,
    root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scoped: Option<ScopedIdentity>,
    operations: BTreeMap<String, Operation>,
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ScopedIdentity {
    warehouse_id: String,
    catalog_generation: String,
}
struct State {
    ledger: Ledger,
    // Derived, never serialized. Inspection must not walk a potentially long
    // history of terminal operations or clone raw operation records.
    pending: BTreeSet<String>,
    poisoned: bool,
}
pub(crate) struct Journal {
    directory: PathBuf,
    state: Mutex<State>,
    scoped: Option<ScopedRecovery>,
    _lock: File,
}

struct ScopedRecovery {
    identity: ScopedIdentity,
    catalog: Arc<lance::LanceCatalog>,
}

fn error(e: impl std::fmt::Display) -> Status {
    Status::internal(format!("Write journal: {e}"))
}
impl Journal {
    pub(crate) fn open(directory: &Path, root: &str) -> anyhow::Result<Self> {
        Self::open_with_identity(directory, root, None)
    }

    pub(crate) fn open_scoped(
        directory: &Path,
        catalog: Arc<lance::LanceCatalog>,
        warehouse_id: String,
        catalog_generation: String,
    ) -> anyhow::Result<Self> {
        Self::open_with_identity(
            directory,
            catalog.root(),
            Some(ScopedRecovery {
                catalog: catalog.clone(),
                identity: ScopedIdentity {
                    warehouse_id,
                    catalog_generation,
                },
            }),
        )
    }

    fn open_with_identity(
        directory: &Path,
        root: &str,
        scoped: Option<ScopedRecovery>,
    ) -> anyhow::Result<Self> {
        // Sync every newly created parent, including nested --state-dir paths.
        let mut created = Vec::new();
        let mut ancestor = directory;
        while !ancestor.exists() {
            created.push(ancestor.to_path_buf());
            ancestor = ancestor
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
        }
        fs::create_dir_all(directory)?;
        for path in created.iter().rev() {
            let path = fs::canonicalize(path)?;
            if let Some(parent) = path.parent() {
                File::open(parent)?.sync_all()?;
            }
            File::open(path)?.sync_all()?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(directory, fs::Permissions::from_mode(0o700))?;
        }
        // Persist creation of the state directory itself, not just its contents.
        let directory = fs::canonicalize(directory)?;
        if let Some(parent) = directory.parent() {
            File::open(parent)?.sync_all()?;
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("owner.lock"))?;
        lock.try_lock()
            .map_err(|_| anyhow::anyhow!("Journal is already owned by another frontend"))?;
        let identity = scoped.as_ref().map(|scope| scope.identity.clone());
        // Keep stock format 1 unchanged; older stock binaries reject format 2.
        let format = if scoped.is_some() { 2 } else { 1 };
        let path = directory.join("operations.json");
        let (ledger, fresh): (Ledger, bool) = match fs::read(path) {
            Ok(bytes) => {
                let ledger: Ledger = serde_json::from_slice(&bytes)?;
                anyhow::ensure!(
                    ledger.format == format && ledger.root == root,
                    "Journal format/catalog root mismatch"
                );
                anyhow::ensure!(
                    ledger.scoped == identity,
                    "Journal warehouse binding mismatch"
                );
                (ledger, false)
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => (
                Ledger {
                    format,
                    root: root.to_owned(),
                    scoped: identity,
                    ..Default::default()
                },
                true,
            ),
            Err(err) => return Err(err.into()),
        };
        for (id, op) in &ledger.operations {
            anyhow::ensure!(
                id == &op.id && uuid::Uuid::parse_str(id).is_ok(),
                "Invalid operation identity"
            );
            anyhow::ensure!(
                matches!(op.state.as_str(), "pending" | "committed" | "fenced"),
                "Invalid operation state"
            );
            anyhow::ensure!(
                (matches!(op.state.as_str(), "pending" | "fenced") && op.rows.is_none())
                    || (op.state == "committed" && op.rows.is_some_and(|rows| rows >= 0)),
                "Invalid operation result"
            );
            // Schema is a reversible projection of the namespace suffix.
            for (i, component) in op.key.iter().enumerate() {
                anyhow::ensure!(
                    component
                        .split(if i == 1 { '.' } else { '\0' })
                        .all(|part| !part.is_empty()
                            && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'))
                        && !component.contains('\0'),
                    "Invalid destination key"
                );
            }
            anyhow::ensure!(!op.intent.uri.is_empty(), "Missing dataset URI");
            anyhow::ensure!(
                op.intent.read_version > 0 && !op.intent.creation_transaction.is_empty(),
                "Invalid dataset identity"
            );
            anyhow::ensure!(
                op.intent.mutation_id.is_empty()
                    || uuid::Uuid::parse_str(&op.intent.mutation_id).is_ok(),
                "Invalid mutation identity"
            );
        }
        let pending = ledger
            .operations
            .iter()
            .filter(|(_, op)| op.state == "pending")
            .map(|(id, _)| id.clone())
            .collect();
        let mut state = State {
            ledger,
            pending,
            poisoned: false,
        };
        // Persist a scoped binding even before admitting the first operation.
        if fresh && scoped.is_some() {
            Self::persist(&directory, &mut state)?;
        }
        Ok(Self {
            directory,
            state: Mutex::new(state),
            scoped,
            _lock: lock,
        })
    }
    fn persist(directory: &Path, state: &mut State) -> Result<(), Status> {
        let result = (|| -> anyhow::Result<()> {
            let mut file = tempfile::NamedTempFile::new_in(directory)?;
            file.write_all(&serde_json::to_vec(&state.ledger)?)?;
            file.as_file().sync_all()?;
            file.persist(directory.join("operations.json"))?;
            File::open(directory)?.sync_all()?;
            Ok(())
        })();
        if let Err(e) = result {
            state.poisoned = true;
            return Err(error(e));
        }
        Ok(())
    }
    pub(crate) fn operations(&self) -> Result<Vec<Operation>, Status> {
        let state = self.state.lock().map_err(error)?;
        if state.poisoned {
            return Err(error(
                "I/O failure: restart with the same journal before any writes",
            ));
        }
        Ok(state.ledger.operations.values().cloned().collect())
    }
    /// Snapshot only unresolved operations. No persistence, reconciliation, or
    /// storage I/O. Refuse a busy journal rather than waiting for disk under a
    /// write lock or revealing a partial in-memory write.
    pub(crate) fn pending_scoped_operations(&self) -> Result<PendingOperations, Status> {
        if self.scoped.is_none() {
            return Err(Status::permission_denied("No bound warehouse journal"));
        }
        let unavailable = || Status::unavailable("Warehouse journal unavailable");
        let state = self.state.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => Status::unavailable("Warehouse journal busy; try again"),
            TryLockError::Poisoned(_) => unavailable(),
        })?;
        if state.poisoned {
            return Err(unavailable());
        }
        let entries = state
            .pending
            .iter()
            .take(MAX_INSPECTED_OPERATIONS)
            .map(|id| {
                let op = state.ledger.operations.get(id).ok_or_else(unavailable)?;
                Ok(PendingOperation {
                    id: id.clone(),
                    blocks_all_writes: op.intent.kind == lance::WriteKind::Catalog
                        || op.intent.uri == super::postgres::OPAQUE_URI,
                })
            })
            .collect::<Result<_, Status>>()?;
        Ok(PendingOperations {
            entries,
            truncated: state.pending.len() > MAX_INSPECTED_OPERATIONS,
        })
    }

    #[cfg(test)]
    pub(crate) fn begin(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
    ) -> Result<Operation, Status> {
        self.begin_request(key, sql, intent, None, None)
    }
    pub(crate) fn begin_request(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
        request_id: Option<String>,
        owner: Option<String>,
    ) -> Result<Operation, Status> {
        let mut state = self.state.lock().map_err(error)?;
        if state.poisoned {
            return Err(error("journal unavailable"));
        }
        if request_id.as_ref().is_some_and(|id| {
            state
                .ledger
                .operations
                .values()
                .any(|o| o.request_id.as_ref() == Some(id))
        }) {
            return Err(Status::already_exists("Request identity already admitted"));
        }
        if state.ledger.operations.values().any(|op| {
            op.state == "pending"
                && (op.key == key
                    || op.intent.kind == lance::WriteKind::Catalog
                    || intent.kind == lance::WriteKind::Catalog
                    || op.intent.uri == super::postgres::OPAQUE_URI
                    || intent.uri == super::postgres::OPAQUE_URI)
        }) {
            return Err(Status::failed_precondition("Table has an unresolved write"));
        }
        let op = Operation {
            id: uuid::Uuid::new_v4().to_string(),
            request_id,
            owner,
            key,
            sql: sql.into(),
            intent,
            state: "pending".into(),
            rows: None,
        };
        state.pending.insert(op.id.clone());
        state.ledger.operations.insert(op.id.clone(), op.clone());
        Self::persist(&self.directory, &mut state)?;
        Ok(op)
    }
    pub(crate) fn committed(&self, id: &str, rows: i64) -> Result<(), Status> {
        let mut state = self.state.lock().map_err(error)?;
        if state.poisoned {
            return Err(error("journal unavailable"));
        }
        let op = state
            .ledger
            .operations
            .get_mut(id)
            .ok_or_else(|| error("Missing operation"))?;
        op.state = "committed".into();
        op.rows = Some(rows);
        state.pending.remove(id);
        Self::persist(&self.directory, &mut state)
    }
    pub(crate) async fn reconcile(&self, key: Option<&Key>) -> Result<(), Status> {
        let pending: Vec<_> = self
            .operations()?
            .into_iter()
            .filter(|op| op.state == "pending" && key.is_none_or(|key| key == &op.key))
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        if let Some(scope) = &self.scoped {
            return self.reconcile_scoped(scope, pending).await;
        }
        for op in pending {
            // Failure to read evidence is not evidence of non-publication.
            if let Ok(resolution) = lance::resolve_write(&op.intent).await {
                self.record_resolution(&op.id, resolution)?;
            }
        }
        Ok(())
    }
    async fn reconcile_scoped(
        &self,
        scope: &ScopedRecovery,
        pending: Vec<Operation>,
    ) -> Result<(), Status> {
        // Errors and catalog replacements are not evidence of non-publication.
        let Ok(snapshot) = scope.catalog.scoped_snapshot().await else {
            return Ok(());
        };
        if snapshot.generation() != scope.identity.catalog_generation {
            return Ok(());
        }
        for op in pending {
            let [catalog, schema, table] = &op.key;
            let outcome = if op.intent.kind != lance::WriteKind::Catalog {
                snapshot
                    .committed_append(&lance::resolved_path(catalog, schema, table), &op.intent)
                    .await
            } else if let Ok(Some(lance::CatalogChange::CreateNamespace {
                path,
                database: false,
                ..
            })) = crate::catalog::management::namespace_change(&op.sql)
            {
                // The immutable SQL gives the native path. The ledger key
                // must agree, and namespace commits have a distinct marker.
                if lance::ledger_key(&path) != op.key {
                    continue;
                }
                snapshot
                    .committed_namespace_creation(&path, &op.intent)
                    .await
            } else {
                // Existing table and Arrow entries keep their original format.
                snapshot
                    .committed_table_creation(
                        &lance::resolved_path(catalog, schema, table),
                        &op.intent,
                    )
                    .await
            };
            if let Ok(Some(rows)) = outcome {
                self.record_resolution(&op.id, lance::WriteResolution::Committed(rows))?;
            }
        }
        Ok(())
    }

    fn record_resolution(
        &self,
        id: &str,
        resolution: lance::WriteResolution,
    ) -> Result<(), Status> {
        match resolution {
            lance::WriteResolution::Committed(rows) => {
                let rows = i64::try_from(rows).map_err(error)?;
                self.committed(id, rows)
            }
            lance::WriteResolution::Fenced => {
                let mut state = self.state.lock().map_err(error)?;
                if state.poisoned {
                    return Err(error("journal unavailable"));
                }
                let op = state
                    .ledger
                    .operations
                    .get_mut(id)
                    .ok_or_else(|| error("Missing operation"))?;
                op.state = "fenced".into();
                op.rows = None;
                state.pending.remove(id);
                Self::persist(&self.directory, &mut state)
            }
            lance::WriteResolution::Unresolved => Ok(()),
        }
    }
    /// Run only while holding the exclusive journal owner lock, before serving.
    /// Does not resubmit SQL. Legacy index intents without IDs remain blocked.
    pub(crate) async fn recover(&self, id: &str) -> Result<Operation, Status> {
        let op = self
            .operations()?
            .into_iter()
            .find(|op| op.id == id)
            .ok_or_else(|| Status::not_found("Unknown write operation"))?;
        if op.state == "pending" {
            if self.scoped.is_some() {
                // Read commit evidence only; never place the ambient stock fence.
                self.reconcile(Some(&op.key)).await?;
            } else {
                if op.intent.mutation_id.is_empty() {
                    return Err(Status::failed_precondition(
                        "Legacy operation without commit identity cannot be fenced",
                    ));
                }
                let resolution = lance::fence_write(&op.intent).await.map_err(|e| {
                    Status::unknown(format!("Recovery unresolved; barrier retained: {e}"))
                })?;
                self.record_resolution(id, resolution)?;
            }
        }
        let op = self
            .operations()?
            .into_iter()
            .find(|op| op.id == id)
            .expect("record retained");
        if op.state == "pending" {
            return Err(Status::failed_precondition(
                "Recovery has no conclusive evidence; barrier retained",
            ));
        }
        Ok(op)
    }
    pub(crate) async fn admit(&self, key: &Key) -> Result<(), Status> {
        self.reconcile(Some(key)).await?;
        if let Some(op) = self.operations()?.into_iter().find(|op| {
            op.state == "pending"
                && (&op.key == key
                    || op.intent.kind == lance::WriteKind::Catalog
                    || op.intent.uri == super::postgres::OPAQUE_URI)
        }) {
            let inspection = if self.scoped.is_some() {
                "use SHOW WRITE OPERATIONS if authorized"
            } else {
                "inspect system.write_operations"
            };
            let mut status = Status::failed_precondition(format!("Table write blocked by unresolved operation {}; {inspection}. No automatic retry or timeout unlock.", op.id));
            status
                .metadata_mut()
                .insert("erica-operation-id", op.id.parse().expect("UUID metadata"));
            return Err(status);
        }
        Ok(())
    }
    pub(crate) fn admit_namespace_change(&self) -> Result<(), Status> {
        if self.operations()?.iter().any(|op| op.state == "pending") {
            return Err(Status::failed_precondition(
                "Namespace changes blocked while write operations remain unresolved",
            ));
        }
        Ok(())
    }
}
