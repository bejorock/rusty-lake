//! Durable accounts. A revision changes on every credential/enable transition.
//! The Flight frontend checks it at admission, not once per login or on a timer.
use std::{collections::HashMap, future::Future, time::Duration};
use tokio_postgres::{Client, NoTls};
use tonic::Status;
use uuid::Uuid;

use super::password::Verifier;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct AccountStamp {
    pub(crate) id: Uuid,
    pub(crate) revision: i64,
}

/// Public account status; no credential or verifier fields are exposed.
pub struct AccountSummary {
    pub id: Uuid,
    pub username: String,
    pub enabled: bool,
    pub is_admin: bool,
}

pub(crate) struct Accounts {
    client: Client,
    connection: tokio::task::JoinHandle<()>,
}

impl Drop for Accounts {
    fn drop(&mut self) {
        self.connection.abort();
    }
}

fn unavailable(_: impl std::fmt::Display) -> Status {
    Status::unavailable("PostgreSQL account store unavailable")
}

impl Accounts {
    pub(crate) async fn open(database: &str) -> anyhow::Result<Self> {
        Self::connect(crate::configuration::postgres::config(
            database,
            "erica-auth",
        )?)
        .await
    }

    pub(super) async fn connect(config: tokio_postgres::Config) -> anyhow::Result<Self> {
        let (mut client, connection) =
            tokio::time::timeout(Duration::from_secs(10), config.connect(NoTls))
                .await
                .map_err(unavailable)?
                .map_err(unavailable)?;
        let connection = tokio::spawn(async move {
            let _ = connection.await;
        });
        let setup = async {
            client.batch_execute("SET synchronous_commit = on; SET statement_timeout = '5s'; SET lock_timeout = '5s';").await?;
            let tx = client.transaction().await?;
            tx.query_one("SELECT pg_advisory_xact_lock(1163020611, -1)", &[])
                .await?;
            tx.batch_execute(include_str!("accounts.sql")).await?;
            tx.commit().await
        };
        match tokio::time::timeout(Duration::from_secs(10), setup).await {
            Ok(Ok(())) => Ok(Self { client, connection }),
            _ => {
                connection.abort();
                Err(anyhow::anyhow!(
                    "Cannot initialize PostgreSQL account store"
                ))
            }
        }
    }

    async fn run<T>(
        &self,
        work: impl Future<Output = Result<T, tokio_postgres::Error>>,
    ) -> Result<T, Status> {
        tokio::time::timeout(Duration::from_secs(5), work)
            .await
            .map_err(unavailable)?
            .map_err(unavailable)
    }

    pub(super) async fn credentials(
        &self,
        username: &str,
    ) -> Result<Option<(AccountStamp, Verifier)>, Status> {
        self.run(self.client.query_opt(
            "SELECT id, revision, verifier FROM erica_auth.accounts WHERE username=$1 AND enabled",
            &[&username],
        ))
        .await?
        .map(|row| {
            Ok((
                AccountStamp {
                    id: row.get(0),
                    revision: row.get(1),
                },
                Verifier::parse(row.get::<_, &str>(2)).map_err(unavailable)?,
            ))
        })
        .transpose()
    }

    pub(super) async fn enabled_stamp(&self, id: Uuid) -> Result<Option<AccountStamp>, Status> {
        Ok(self
            .run(self.client.query_opt(
                "SELECT revision FROM erica_auth.accounts WHERE id=$1 AND enabled",
                &[&id],
            ))
            .await?
            .map(|row| AccountStamp {
                id,
                revision: row.get(0),
            }))
    }

    pub(super) async fn is_current(&self, stamp: AccountStamp) -> Result<bool, Status> {
        Ok(self
            .run(self.client.query_opt(
                "SELECT 1 FROM erica_auth.accounts WHERE id=$1 AND revision=$2 AND enabled",
                &[&stamp.id, &stamp.revision],
            ))
            .await?
            .is_some())
    }

    pub(super) async fn active_revisions(
        &self,
        ids: &[Uuid],
    ) -> Result<HashMap<Uuid, i64>, Status> {
        Ok(self
            .run(self.client.query(
                "SELECT id, revision FROM erica_auth.accounts WHERE enabled AND id=ANY($1)",
                &[&ids],
            ))
            .await?
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect())
    }

    pub(crate) async fn create(
        &mut self,
        username: &str,
        verifier: &Verifier,
        first: bool,
    ) -> anyhow::Result<Uuid> {
        let id = Uuid::new_v4();
        let verifier = verifier.encode();
        // Serialize create and bootstrap against each other. No lock is shared
        // with the write ledger or with ordinary authentication reads.
        let tx = self.client.transaction().await.map_err(unavailable)?;
        tx.query_one("SELECT pg_advisory_xact_lock(1163020611, -1)", &[])
            .await
            .map_err(unavailable)?;
        let empty: bool = tx
            .query_one("SELECT NOT EXISTS (SELECT 1 FROM erica_auth.accounts)", &[])
            .await
            .map_err(unavailable)?
            .get(0);
        if first {
            anyhow::ensure!(empty, "Accounts already initialized; use users create");
        } else {
            anyhow::ensure!(!empty, "Create the first account with users bootstrap");
        }
        let changed = insert(&tx, id, username, &verifier, first)
            .await
            .map_err(unavailable)?;
        anyhow::ensure!(changed == 1, "Account already exists");
        tx.commit().await.map_err(unavailable)?;
        Ok(id)
    }

    pub(super) async fn is_admin(&self, stamp: AccountStamp) -> Result<bool, Status> {
        Ok(self.run(self.client.query_opt(
            "SELECT 1 FROM erica_auth.accounts WHERE id=$1 AND revision=$2 AND enabled AND is_admin",
            &[&stamp.id, &stamp.revision],
        )).await?.is_some())
    }

    pub(crate) async fn grant_admin(&self, username: &str) -> anyhow::Result<()> {
        let changed = self.run(self.client.execute(
            "UPDATE erica_auth.accounts SET is_admin=true, revision=revision + CASE WHEN is_admin THEN 0 ELSE 1 END WHERE username=$1 AND enabled",
            &[&username],
        )).await?;
        anyhow::ensure!(changed == 1, "Enabled account not found");
        Ok(())
    }

    pub(super) async fn create_member(
        &self,
        username: &str,
        verifier: &Verifier,
    ) -> Result<(), Status> {
        let changed = self
            .run(insert(
                &self.client,
                Uuid::new_v4(),
                username,
                &verifier.encode(),
                false,
            ))
            .await?;
        if changed != 1 {
            return Err(Status::already_exists("Account already exists"));
        }
        Ok(())
    }

    pub(crate) async fn list(&self) -> Result<Vec<AccountSummary>, Status> {
        Ok(self
            .run(self.client.query(
                "SELECT id, username, enabled, is_admin FROM erica_auth.accounts ORDER BY username",
                &[],
            ))
            .await?
            .into_iter()
            .map(|row| AccountSummary {
                id: row.get(0),
                username: row.get(1),
                enabled: row.get(2),
                is_admin: row.get(3),
            })
            .collect())
    }

    pub(super) async fn set_member_enabled(
        &self,
        username: &str,
        enabled: bool,
    ) -> Result<(), Status> {
        let changed = self.run(self.client.execute(
            "UPDATE erica_auth.accounts SET enabled=$2, revision=revision + CASE WHEN enabled <> $2 THEN 1 ELSE 0 END WHERE username=$1 AND NOT is_admin",
            &[&username, &enabled],
        )).await?;
        member_changed(changed)
    }

    pub(super) async fn reset_member(
        &self,
        username: &str,
        verifier: &Verifier,
    ) -> Result<(), Status> {
        let changed = self.run(self.client.execute(
            "UPDATE erica_auth.accounts SET verifier=$2, revision=revision+1 WHERE username=$1 AND NOT is_admin",
            &[&username, &verifier.encode()],
        )).await?;
        member_changed(changed)
    }

    pub(super) async fn drop_member(&self, username: &str, if_exists: bool) -> Result<i64, Status> {
        tokio::time::timeout(
            Duration::from_secs(5),
            drop_member(&self.client, username, if_exists),
        )
        .await
        .map_err(unavailable)?
    }

    pub(crate) async fn set_enabled(&self, username: &str, enabled: bool) -> anyhow::Result<()> {
        let changed = self
            .run(self.client.execute(
                "UPDATE erica_auth.accounts SET enabled=$2, revision=revision + CASE WHEN enabled <> $2 THEN 1 ELSE 0 END WHERE username=$1",
                &[&username, &enabled],
            ))
            .await?;
        anyhow::ensure!(changed == 1, "Account not found");
        Ok(())
    }

    pub(crate) async fn reset(&self, username: &str, verifier: &Verifier) -> anyhow::Result<()> {
        let changed = self
            .run(self.client.execute(
                "UPDATE erica_auth.accounts SET verifier=$2, revision=revision+1 WHERE username=$1",
                &[&username, &verifier.encode()],
            ))
            .await?;
        anyhow::ensure!(changed == 1, "Account not found");
        Ok(())
    }
}

pub(crate) async fn drop_member(
    client: &impl tokio_postgres::GenericClient,
    username: &str,
    if_exists: bool,
) -> Result<i64, Status> {
    // Serialize classification with concurrent operator promotion.
    let result = client.query_one(
            "WITH target AS (SELECT id,is_admin FROM erica_auth.accounts WHERE username=$1 FOR UPDATE),
             removed AS (DELETE FROM erica_auth.accounts a USING target t WHERE a.id=t.id AND NOT t.is_admin RETURNING 1)
             SELECT EXISTS (SELECT 1 FROM removed), EXISTS (SELECT 1 FROM target)",
            &[&username],
        ).await.map_err(unavailable)?;
    if result.get::<_, bool>(0) {
        Ok(1)
    } else if result.get::<_, bool>(1) {
        Err(Status::failed_precondition(
            "Target must be a regular user to drop",
        ))
    } else if if_exists {
        Ok(0)
    } else {
        Err(Status::not_found("Account not found"))
    }
}

async fn insert(
    client: &impl tokio_postgres::GenericClient,
    id: Uuid,
    username: &str,
    verifier: &str,
    is_admin: bool,
) -> Result<u64, tokio_postgres::Error> {
    client.execute(
        "INSERT INTO erica_auth.accounts (id, username, verifier, is_admin) VALUES ($1, $2, $3, $4) ON CONFLICT (username) DO NOTHING",
        &[&id, &username, &verifier, &is_admin],
    ).await
}

fn member_changed(changed: u64) -> Result<(), Status> {
    if changed == 1 {
        Ok(())
    } else {
        Err(Status::failed_precondition(
            "Target must be an existing regular user; use the operator CLI for admin accounts",
        ))
    }
}
