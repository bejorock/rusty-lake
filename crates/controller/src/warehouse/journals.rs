//! Exclusive local journals, keyed by the same IDs used at login.
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::ensure;
use lance::LanceCatalog;
use tokio::sync::{Mutex, OnceCell};

use super::valid_warehouse_id;
use crate::control::{writes::WriteLanes, Control, Journal};

pub(crate) type JournalConfig = (String, Arc<LanceCatalog>, PathBuf);
pub(crate) type JournalDirectory =
    dyn Fn(&str, &LanceCatalog) -> anyhow::Result<Option<PathBuf>> + Send + Sync;

struct Binding {
    catalog: Arc<LanceCatalog>,
    write_state: Arc<WarehouseWrite>,
}

impl Binding {
    fn open(
        id: &str,
        catalog: Arc<LanceCatalog>,
        directory: &Path,
        generation: String,
    ) -> anyhow::Result<Self> {
        let journal = Journal::open_scoped(
            directory,
            catalog.clone(),
            id.to_owned(),
            generation.clone(),
        )?;
        Ok(Self {
            catalog,
            write_state: Arc::new(WarehouseWrite {
                generation,
                journal: journal.into(),
                lanes: WriteLanes::default(),
                namespace_gate: Default::default(),
                reconciled: OnceCell::new(),
            }),
        })
    }
}

pub(crate) struct WarehouseWrite {
    pub(crate) generation: String,
    pub(crate) journal: Control,
    pub(crate) lanes: WriteLanes,
    pub(crate) namespace_gate: Arc<tokio::sync::RwLock<()>>,
    reconciled: OnceCell<()>,
}

impl WarehouseWrite {
    async fn ready(&self) -> anyhow::Result<()> {
        self.reconciled
            .get_or_try_init(|| self.journal.reconcile(None))
            .await?;
        Ok(())
    }
}

pub(crate) struct LocalWriteJournals {
    bindings: Arc<Mutex<BTreeMap<String, Binding>>>,
    directory: Option<Box<JournalDirectory>>,
}

impl LocalWriteJournals {
    pub(crate) async fn open(config: Vec<JournalConfig>) -> anyhow::Result<Self> {
        let mut ids = BTreeSet::new();
        let mut roots = BTreeSet::new();
        let mut generations = BTreeSet::new();
        let mut prepared = Vec::new();
        for (id, catalog, directory) in config {
            ensure!(valid_warehouse_id(&id), "Invalid journal warehouse ID");
            ensure!(ids.insert(id.clone()), "Duplicate journal warehouse ID");
            ensure!(
                catalog.has_explicit_storage_scope(),
                "A warehouse journal requires a scoped catalog"
            );
            ensure!(
                roots.insert(catalog.root().to_owned()),
                "Duplicate journal catalog root"
            );
            let generation = catalog.scoped_snapshot().await?.generation().to_owned();
            ensure!(
                generations.insert(generation.clone()),
                "Duplicate journal catalog generation"
            );
            prepared.push((id, catalog, directory, generation));
        }
        let mut bindings = BTreeMap::new();
        for (id, catalog, directory, generation) in prepared {
            let binding = Binding::open(&id, catalog, &directory, generation)?;
            binding.write_state.ready().await?;
            bindings.insert(id, binding);
        }
        Ok(Self {
            bindings: Arc::new(Mutex::new(bindings)),
            directory: None,
        })
    }

    pub(crate) fn with_directory_resolver(
        mut self,
        directory: Option<Box<JournalDirectory>>,
    ) -> Self {
        self.directory = directory;
        self
    }

    pub(super) async fn select(
        &self,
        id: &str,
        catalog: &Arc<LanceCatalog>,
    ) -> anyhow::Result<Option<Arc<WarehouseWrite>>> {
        let existing = matching(&*self.bindings.lock().await, id, catalog)?;
        let state = match existing {
            Some(state) => state,
            None => {
                let Some(resolve) = &self.directory else {
                    return Ok(None);
                };
                let Some(directory) = resolve(id, catalog)? else {
                    return Ok(None);
                };
                ensure!(
                    directory.is_absolute(),
                    "Journal directory must be absolute"
                );
                self.open_late(id, catalog, directory).await?
            }
        };
        state.ready().await?;
        Ok(Some(state))
    }

    async fn open_late(
        &self,
        id: &str,
        catalog: &Arc<LanceCatalog>,
        directory: PathBuf,
    ) -> anyhow::Result<Arc<WarehouseWrite>> {
        // Do not hold the local registry lock during object-store I/O. Double
        // check the bindings in the same critical section as the durable open.
        let generation = catalog.scoped_snapshot().await?.generation().to_owned();
        let id = id.to_owned();
        let catalog = catalog.clone();
        let mut bindings = self.bindings.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            if let Some(state) = matching(&bindings, &id, &catalog)? {
                ensure!(
                    state.generation == generation,
                    "Journal catalog generation changed"
                );
                return Ok(state);
            }
            ensure!(
                bindings
                    .values()
                    .all(|binding| binding.catalog.root() != catalog.root()),
                "Duplicate journal catalog root"
            );
            ensure!(
                bindings
                    .values()
                    .all(|binding| binding.write_state.generation != generation),
                "Duplicate journal catalog generation"
            );
            let binding = Binding::open(&id, catalog, &directory, generation)?;
            let state = binding.write_state.clone();
            bindings.insert(id, binding);
            Ok(state)
        })
        .await?
    }
}

fn matching(
    bindings: &BTreeMap<String, Binding>,
    id: &str,
    catalog: &Arc<LanceCatalog>,
) -> anyhow::Result<Option<Arc<WarehouseWrite>>> {
    let Some(binding) = bindings.get(id) else {
        return Ok(None);
    };
    // Only the authorized instance may reuse this journal. A new connection
    // could point to different storage or use different credentials.
    ensure!(
        Arc::ptr_eq(catalog, &binding.catalog),
        "Journal catalog instance changed"
    );
    Ok(Some(binding.write_state.clone()))
}
