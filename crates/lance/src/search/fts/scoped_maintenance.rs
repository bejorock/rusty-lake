//! Typed, fixed-slot table maintenance. The journal re-parses the SQL; it never
//! treats a worker reply, a missing index or a later manifest as commit proof.
use super::*;
use lance_sdk::Dataset;
use lance_table::transaction::Operation as Tx;

pub(super) const PROPERTY: &str = "erica.scoped_table_maintenance.v1";

/// Independent frontend and worker opt-ins. A read or a different kind grants none of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintenanceKind {
    CreateVectorIndex,
    OptimizeVectorIndex,
    DropVectorIndex,
    Compact,
    Rewrite,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum TableMaintenance {
    CreateVectorIndex {
        column: String,
        name: String,
        partitions: usize,
        metric: String,
    },
    OptimizeVectorIndex {
        name: String,
    },
    DropVectorIndex {
        name: String,
    },
    Compact {
        target_rows: u64,
    },
    Rewrite {
        column: String,
        target_rows: u64,
    },
}
impl TableMaintenance {
    pub fn kind(&self) -> MaintenanceKind {
        match self {
            Self::CreateVectorIndex { .. } => MaintenanceKind::CreateVectorIndex,
            Self::OptimizeVectorIndex { .. } => MaintenanceKind::OptimizeVectorIndex,
            Self::DropVectorIndex { .. } => MaintenanceKind::DropVectorIndex,
            Self::Compact { .. } => MaintenanceKind::Compact,
            Self::Rewrite { .. } => MaintenanceKind::Rewrite,
        }
    }
    pub(super) fn descriptor(&self) -> Operation {
        match self {
            Self::CreateVectorIndex {
                column,
                name,
                partitions,
                metric,
            } => Operation::CreateVector {
                column: column.clone(),
                name: name.clone(),
                partitions: *partitions,
                metric: metric.clone(),
            },
            Self::OptimizeVectorIndex { name } => Operation::OptimizeVector { name: name.clone() },
            Self::DropVectorIndex { name } => Operation::DropVector { name: name.clone() },
            Self::Compact { target_rows } => Operation::Compact {
                target_rows: *target_rows,
            },
            Self::Rewrite {
                column,
                target_rows,
            } => Operation::SortedRewrite {
                column: column.clone(),
                target_rows: *target_rows,
            },
        }
    }
    pub(crate) async fn preflight(&self, ds: &Dataset) -> Result<()> {
        if !ds.manifest().base_paths.is_empty() {
            return Err(invalid("External base paths are not supported"));
        }
        match self {
            Self::Compact { .. } | Self::Rewrite { .. } => {
                if ds.manifest().uses_stable_row_ids()
                    || ds.manifest().index_section.is_some()
                    || !ds.load_indices().await.map_err(external)?.is_empty()
                {
                    return Err(invalid(
                        "Rewrite requires an unindexed table without stable row IDs",
                    ));
                }
                Ok(())
            }
            _ => super::scoped_vector_admin::preflight(ds, self).await,
        }
    }
    pub(super) fn marker(&self, mutation: &str) -> Result<String> {
        serde_json::to_string(&(mutation, self)).map_err(external)
    }
    pub(super) async fn stage(&self, ds: &mut Dataset, snapshot: &Snapshot) -> Result<Tx> {
        self.preflight(ds).await?;
        let op = match self {
            Self::Compact { target_rows } => {
                super::compaction::stage(ds, snapshot, *target_rows).await?
            }
            Self::Rewrite {
                column,
                target_rows,
            } => super::sorted::stage(ds, snapshot, column, *target_rows).await?,
            _ => super::scoped_vector_admin::stage(ds, self).await?,
        };
        if !self.matches(ds, &op).await? {
            return Err(invalid(
                "Staged operation does not match maintenance intent",
            ));
        }
        Ok(op)
    }
    async fn matches(&self, original: &Dataset, op: &Tx) -> Result<bool> {
        if !matches!(self, Self::Compact { .. } | Self::Rewrite { .. }) {
            return super::scoped_vector_admin::matches_commit(original, self, op).await;
        }
        self.preflight(original).await?;
        let fragments = original.manifest().fragments.as_ref();
        match op {
            Tx::Append { fragments: empty } if empty.is_empty() => match self {
                Self::Rewrite { .. } => Ok(fragments.is_empty()),
                Self::Compact { target_rows } => {
                    Ok(super::compaction::plan(original, *target_rows)
                        .await?
                        .tasks
                        .is_empty())
                }
                _ => unreachable!(),
            },
            Tx::Rewrite {
                groups,
                rewritten_indices,
                frag_reuse_index: None,
            } if !groups.is_empty() && rewritten_indices.is_empty() => {
                let actual = groups
                    .iter()
                    .map(|g| g.old_fragments.iter().map(|f| f.id).collect::<Vec<_>>())
                    .collect::<Vec<_>>();
                if groups.iter().any(|g| {
                    g.old_fragments.is_empty()
                        || g.old_fragments.iter().any(|f| !fragments.contains(f))
                }) {
                    return Ok(false);
                }
                match self {
                    Self::Rewrite { .. } => {
                        Ok(groups.len() == 1 && &groups[0].old_fragments == fragments)
                    }
                    Self::Compact { target_rows } => {
                        let plan = super::compaction::plan(original, *target_rows).await?;
                        let expected = plan
                            .tasks
                            .iter()
                            .map(|t| t.fragments.iter().map(|f| f.id).collect::<Vec<_>>())
                            .collect::<Vec<_>>();
                        Ok(actual == expected)
                    }
                    _ => unreachable!(),
                }
            }
            _ => Ok(false),
        }
    }
    pub(crate) async fn committed(
        &self,
        ds: &Dataset,
        intent: &crate::WriteIntent,
    ) -> Result<Option<u64>> {
        let Some(slot) = intent.read_version.checked_add(1) else {
            return Ok(None);
        };
        if intent.kind != crate::WriteKind::ScopedMaintenance
            || intent.read_version == 0
            || uuid::Uuid::parse_str(&intent.mutation_id).is_err()
            || ds.version_id() < slot
            || crate::recovery::creation_transaction(ds).await? != intent.creation_transaction
        {
            return Ok(None);
        }
        let Some(tx) = ds
            .read_transaction_by_version(slot)
            .await
            .map_err(external)?
        else {
            return Ok(None);
        };
        let Some(props) = tx.transaction_properties else {
            return Ok(None);
        };
        if tx.read_version != intent.read_version
            || props.get(PROPERTY) != Some(&self.marker(&intent.mutation_id)?)
            || props.get("erica.rows").map(String::as_str) != Some("0")
        {
            return Ok(None);
        }
        let original = ds
            .checkout_version(intent.read_version)
            .await
            .map_err(external)?;
        Ok(self.matches(&original, &tx.operation).await?.then_some(0))
    }
}
