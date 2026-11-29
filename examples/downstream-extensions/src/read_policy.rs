//! Fixture only: simulate the current company policy with a local file.
use std::{collections::BTreeSet, path::PathBuf};

use controller::{WarehouseReadPolicy, WarehouseReadRelation};
use uuid::Uuid;

pub struct FixtureReadPolicy {
    flag: PathBuf,
    reader: Uuid,
}

impl FixtureReadPolicy {
    pub fn new(flag: PathBuf, reader: Uuid) -> Self {
        Self { flag, reader }
    }
}

#[async_trait::async_trait]
impl WarehouseReadPolicy for FixtureReadPolicy {
    async fn denied_relations(
        &self,
        account_id: Uuid,
        readable: &[WarehouseReadRelation],
    ) -> anyhow::Result<BTreeSet<Uuid>> {
        if account_id != self.reader {
            return Ok(BTreeSet::new());
        }
        let mode = match std::fs::read_to_string(&self.flag) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(error) => return Err(error.into()),
        };
        match mode.trim() {
            "" => Ok(BTreeSet::from([Uuid::nil()])), // Cannot change access to an unknown ID.
            "deny" => Ok(readable
                .iter()
                .filter(|relation| relation.path == ["policy_data", "orders"])
                .map(|relation| relation.id)
                .collect()),
            "error" => anyhow::bail!("fixture internal policy diagnostic"),
            _ => anyhow::bail!("invalid fixture policy"),
        }
    }
}
