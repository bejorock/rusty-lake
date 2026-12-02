//! Startup-owned local journals, keyed by the same IDs used at login.
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
};

use anyhow::ensure;
use lance::LanceCatalog;

use super::valid_warehouse_id;
use crate::control::{writes::WriteLanes, Control, Journal};

pub(crate) type JournalConfig = (String, Arc<LanceCatalog>, PathBuf);

struct Binding {
    catalog: Arc<LanceCatalog>,
    write_state: Arc<WarehouseWrite>,
}

pub(crate) struct WarehouseWrite {
    pub(crate) generation: String,
    pub(crate) journal: Control,
    pub(crate) lanes: WriteLanes,
    pub(crate) namespace_gate: Arc<tokio::sync::RwLock<()>>,
}

pub(crate) struct LocalWriteJournals(BTreeMap<String, Binding>);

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
        let mut journals = BTreeMap::new();
        for (id, catalog, directory, generation) in prepared {
            let journal =
                Journal::open_scoped(&directory, catalog.clone(), id.clone(), generation.clone())?;
            journal.reconcile(None).await?;
            journals.insert(
                id,
                Binding {
                    catalog,
                    write_state: Arc::new(WarehouseWrite {
                        generation,
                        journal: journal.into(),
                        lanes: WriteLanes::default(),
                        namespace_gate: Default::default(),
                    }),
                },
            );
        }
        Ok(Self(journals))
    }

    pub(super) fn select(
        &self,
        id: &str,
        catalog: &Arc<LanceCatalog>,
    ) -> Result<Option<Arc<WarehouseWrite>>, ()> {
        let Some(binding) = self.0.get(id) else {
            return Ok(None);
        };
        // The selecting host must return precisely the instance registered at
        // startup, not a new connection that could have different credentials.
        if !Arc::ptr_eq(catalog, &binding.catalog) {
            return Err(());
        }
        Ok(Some(binding.write_state.clone()))
    }
}
