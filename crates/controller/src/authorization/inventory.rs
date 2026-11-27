//! Offline operator snapshot. Flight discovery remains caller-scoped.
use serde::Serialize;
use tokio_postgres::{IsolationLevel, NoTls};
use uuid::Uuid;

use crate::{configuration::postgres, control::postgres::LOCK_CLASS};
use lance::{NamespaceIdentity, RelationKind};

#[derive(Serialize)]
pub struct AccessInventory {
    pub catalog_version: u64,
    pub catalog_generation: String,
    pub pending_operations: i64,
    pub resources: Vec<ResourceEntry>,
    pub accounts: Vec<AccountEntry>,
    pub roles: Vec<RoleEntry>,
    pub memberships: Vec<MembershipEntry>,
    pub grants: Vec<GrantEntry>,
}

#[derive(Serialize)]
pub struct ResourceEntry {
    pub kind: &'static str,
    pub path: Vec<String>,
    pub identity: Option<NamespaceIdentity>,
}

#[derive(Serialize)]
pub struct AccountEntry {
    pub id: Uuid,
    pub username: String,
    pub enabled: bool,
    pub is_admin: bool,
}

#[derive(Serialize)]
pub struct RoleEntry {
    pub id: Uuid,
    pub name: String,
}

#[derive(Serialize)]
pub struct MembershipEntry {
    pub role_id: Uuid,
    pub user_id: Uuid,
}

#[derive(Serialize)]
pub struct GrantEntry {
    pub resource_kind: &'static str,
    pub resource_id: Uuid,
    pub user_id: Option<Uuid>,
    pub role_id: Option<Uuid>,
    pub privilege: String,
}

/// Report explicit authorization state for an already-bound protected warehouse.
/// Uses operator PostgreSQL and storage credentials, never a Flight login. The
/// service must be stopped. No initialization, reconciliation or writes occur.
pub async fn access_inventory(root: &str, database: &str) -> anyhow::Result<AccessInventory> {
    let config = postgres::config(database, "erica-access-inventory")?;
    let result = async {
        let (mut client, connection) = config.connect(NoTls).await?;
        // This future and its dedicated driver are scoped to this call.
        tokio::try_join!(
            async move {
                let tx = client.build_transaction().isolation_level(IsolationLevel::RepeatableRead)
                    .read_only(true).start().await?;
                tx.batch_execute("SET LOCAL statement_timeout = '15s'; SET LOCAL lock_timeout = '5s'").await?;
                let root_id: i32 = tx.query_opt(
                    "SELECT r.id FROM erica_control.namespace_preview p JOIN erica_control.catalog_roots r USING(root) WHERE p.singleton AND r.root=$1",
                    &[&root],
                ).await?.ok_or_else(|| anyhow::anyhow!("Inventory requires the bound protected root"))?.get(0);
                let acquired: bool = tx.query_one("SELECT pg_try_advisory_xact_lock($1,$2)", &[&LOCK_CLASS, &root_id]).await?.get(0);
                anyhow::ensure!(acquired, "Catalog root already owned; stop serving before taking inventory");
                let intent = lance::prepare_catalog_write(root).await?;
                let ownership = lance::catalog_ownership(&intent).await?;
                let resources = ownership.namespaces.into_iter().map(|(path, identity)| ResourceEntry { kind: "namespace", path, identity })
                    .chain(ownership.relations.into_iter().map(|(path, (kind, identity))| ResourceEntry {
                        kind: match kind { RelationKind::Table => "table", RelationKind::View => "view" }, path, identity,
                    })).collect();
                let pending_operations = tx.query_one("SELECT count(*) FROM erica_control.write_operations WHERE root_id=$1 AND state='pending'", &[&root_id]).await?.get(0);
                let accounts = tx.query("SELECT id,username,enabled,is_admin FROM erica_auth.accounts ORDER BY username", &[]).await?.into_iter().map(|r| AccountEntry { id:r.get(0), username:r.get(1), enabled:r.get(2), is_admin:r.get(3) }).collect();
                let roles = tx.query("SELECT id,name FROM erica_access.roles ORDER BY name", &[]).await?.into_iter().map(|r| RoleEntry { id:r.get(0), name:r.get(1) }).collect();
                let memberships = tx.query("SELECT role_id,user_id FROM erica_access.memberships ORDER BY role_id,user_id", &[]).await?.into_iter().map(|r| MembershipEntry { role_id:r.get(0), user_id:r.get(1) }).collect();
                let mut grants = Vec::new();
                for (kind, sql) in [
                    ("namespace", "SELECT namespace_id,user_id,role_id,privilege FROM erica_access.grants ORDER BY 1,2,3,4"),
                    ("relation", "SELECT relation_id,user_id,role_id,privilege FROM erica_access.relation_grants ORDER BY 1,2,3,4"),
                ] {
                    grants.extend(tx.query(sql, &[]).await?.into_iter().map(|r| GrantEntry { resource_kind:kind, resource_id:r.get(0), user_id:r.get(1), role_id:r.get(2), privilege:r.get(3) }));
                }
                tx.commit().await?;
                Ok::<_, anyhow::Error>(AccessInventory { catalog_version: intent.read_version, catalog_generation: intent.creation_transaction, pending_operations, resources, accounts, roles, memberships, grants })
            },
            async { connection.await.map_err(anyhow::Error::from) },
        ).map(|(inventory, ())| inventory)
    }.await;
    result.map_err(|err| {
        if err.downcast_ref::<tokio_postgres::Error>().is_some() {
            anyhow::anyhow!("PostgreSQL authorization inventory unavailable")
        } else {
            err
        }
    })
}
