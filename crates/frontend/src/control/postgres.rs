//! PostgreSQL control database. One non-reconnecting owner session per catalog
//! root; durable pending records survive owner death. A released advisory lock
//! never implies that a previously dispatched Ballista worker has stopped.
use super::journal::{Key, Operation};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio_postgres::{Client, Config, NoTls};
use tonic::Status;

const LOCK_CLASS: i32 = 0x45524943;
pub(crate) const OPAQUE_URI: &str = "erica-control:opaque";

pub(crate) struct Postgres {
    client: Mutex<Client>,
    connection: tokio::task::JoinHandle<()>,
    root_id: i32,
    epoch: i64,
}
impl Drop for Postgres {
    fn drop(&mut self) {
        self.connection.abort();
    }
}
fn error(_: impl std::fmt::Display) -> Status {
    // Connection/config errors can contain endpoint details; never emit DSNs.
    Status::unavailable("PostgreSQL control database unavailable or ownership lost; retain pending barriers and reconnect by restarting the frontend")
}
impl Postgres {
    pub(crate) async fn open(database: &str, root: &str) -> anyhow::Result<Self> {
        crate::configuration::environment::load()?;
        // Separate environment values avoid URI escaping and password-bearing CLI arguments.
        let mut config = Config::new();
        config.host(std::env::var("PG_HOST").unwrap_or_else(|_| "127.0.0.1".into()));
        config.port(
            std::env::var("PG_PORT")
                .unwrap_or_else(|_| "5432".into())
                .parse()?,
        );
        config.user(std::env::var("PG_USER").unwrap_or_else(|_| "postgres".into()));
        config.password(std::env::var("PG_PASSWORD").unwrap_or_default());
        config.dbname(database);
        config.application_name("erica-control");
        config.connect_timeout(Duration::from_secs(5));
        config.tcp_user_timeout(Duration::from_secs(15));
        // Development/private-network transport only. No silent TLS downgrade promise.
        let (mut client, connection) = config.connect(NoTls).await.map_err(error)?;
        let connection = tokio::spawn(async move {
            let _ = connection.await;
        });
        // Ensure errors/drop during setup also close the dedicated session.
        let setup = async {
            let tx = client.transaction().await?;
            tx.batch_execute("SET LOCAL synchronous_commit = on; SET LOCAL lock_timeout = '5s';").await?;
            tx.query_one("SELECT pg_advisory_xact_lock($1, 0)", &[&LOCK_CLASS]).await?;
            tx.batch_execute(include_str!("control.sql")).await?;
            let version: i32 = tx.query_one("SELECT version FROM erica_control.schema_version WHERE singleton", &[]).await?.get(0);
            anyhow::ensure!(version == 1, "Unsupported control database schema version");
            tx.execute("INSERT INTO erica_control.catalog_roots(root) VALUES ($1) ON CONFLICT DO NOTHING", &[&root]).await?;
            let root_id: i32 = tx.query_one("SELECT id FROM erica_control.catalog_roots WHERE root=$1", &[&root]).await?.get(0);
            tx.commit().await?;
            let owned: bool = client.query_one("SELECT pg_try_advisory_lock($1,$2)", &[&LOCK_CLASS, &root_id]).await?.get(0);
            anyhow::ensure!(owned, "Catalog root already owned by another frontend");
            client.batch_execute("SET synchronous_commit = on; SET statement_timeout = '15s'; SET lock_timeout = '5s'").await?;
            let epoch: i64 = client.query_one("UPDATE erica_control.catalog_roots SET epoch=epoch+1 WHERE id=$1 RETURNING epoch", &[&root_id]).await?.get(0);
            Ok::<_, anyhow::Error>((root_id, epoch))
        }.await;
        match setup {
            Ok((root_id, epoch)) => Ok(Self {
                client: Mutex::new(client),
                connection,
                root_id,
                epoch,
            }),
            Err(e) => {
                connection.abort();
                Err(e)
            }
        }
    }
    /// Offline, explicit migration; refuses to merge unrelated ledgers.
    pub(crate) async fn import(&self, operations: Vec<Operation>) -> Result<(), Status> {
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(error)?;
        self.check(&tx).await?;
        let count: i64 = tx
            .query_one(
                "SELECT count(*) FROM erica_control.write_operations WHERE root_id=$1",
                &[&self.root_id],
            )
            .await
            .map_err(error)?
            .get(0);
        if count != 0 {
            return Err(Status::failed_precondition(
                "Control ledger must be empty before importing local state",
            ));
        }
        for op in operations {
            let payload = serde_json::to_value(&op).map_err(error)?;
            tx.execute(
                "INSERT INTO erica_control.write_operations(root_id,id,payload) VALUES ($1,$2,$3)",
                &[&self.root_id, &op.id, &payload],
            )
            .await
            .map_err(error)?;
        }
        tx.commit().await.map_err(error)
    }
    async fn check(&self, tx: &tokio_postgres::Transaction<'_>) -> Result<(), Status> {
        let row = tx
            .query_one(
                "SELECT epoch FROM erica_control.catalog_roots WHERE id=$1 FOR UPDATE",
                &[&self.root_id],
            )
            .await
            .map_err(error)?;
        if row.get::<_, i64>(0) != self.epoch {
            return Err(error("stale owner"));
        }
        Ok(())
    }
    pub(crate) async fn operations(&self) -> Result<Vec<Operation>, Status> {
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(error)?;
        self.check(&tx).await?;
        let rows = tx
            .query(
                "SELECT payload FROM erica_control.write_operations WHERE root_id=$1 ORDER BY id",
                &[&self.root_id],
            )
            .await
            .map_err(error)?;
        let result = rows
            .into_iter()
            .map(|row| serde_json::from_value(row.get(0)).map_err(error))
            .collect();
        tx.commit().await.map_err(error)?;
        result
    }
    #[cfg(test)]
    pub(crate) async fn begin(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
    ) -> Result<Operation, Status> {
        self.begin_request(key, sql, intent, None).await
    }
    pub(crate) async fn begin_request(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
        request_id: Option<String>,
    ) -> Result<Operation, Status> {
        let op = Operation {
            id: uuid::Uuid::new_v4().to_string(),
            request_id,
            key,
            sql: sql.into(),
            intent,
            state: "pending".into(),
            rows: None,
        };
        let payload = serde_json::to_value(&op).map_err(error)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(error)?;
        self.check(&tx).await?;
        let blocked: bool = tx.query_one("SELECT EXISTS(SELECT 1 FROM erica_control.write_operations WHERE root_id=$1 AND state='pending' AND (payload->'intent'->>'uri'=$2 OR payload->'intent'->>'kind'='Catalog' OR (database_name=$3 AND schema_name=$4 AND table_name=$5) OR $6))", &[&self.root_id,&OPAQUE_URI,&op.key[0],&op.key[1],&op.key[2],&(op.intent.uri==OPAQUE_URI || op.intent.kind==lance::WriteKind::Catalog)]).await.map_err(error)?.get(0);
        if blocked {
            return Err(Status::failed_precondition(
                "Unresolved operation blocks write admission; inspect system.write_operations",
            ));
        }
        tx.execute(
            "INSERT INTO erica_control.write_operations(root_id,id,payload) VALUES ($1,$2,$3)",
            &[&self.root_id, &op.id, &payload],
        )
        .await
        .map_err(error)?;
        // Do not dispatch on a lost commit acknowledgement. The record may exist.
        tx.commit().await.map_err(error)?;
        Ok(op)
    }
    pub(crate) async fn terminal(
        &self,
        id: &str,
        state: &str,
        rows: Option<i64>,
    ) -> Result<(), Status> {
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(error)?;
        self.check(&tx).await?;
        let row = tx.query_opt("SELECT payload FROM erica_control.write_operations WHERE root_id=$1 AND id=$2 FOR UPDATE", &[&self.root_id,&id]).await.map_err(error)?.ok_or_else(|| Status::not_found("Unknown write operation"))?;
        let mut op: Operation = serde_json::from_value(row.get(0)).map_err(error)?;
        if op.state != "pending" {
            if op.state == state && op.rows == rows {
                return Ok(());
            }
            return Err(Status::failed_precondition(
                "Terminal write outcome cannot be changed",
            ));
        }
        op.state = state.into();
        op.rows = rows;
        let payload = serde_json::to_value(op).map_err(error)?;
        tx.execute("UPDATE erica_control.write_operations SET payload=$3,updated_at=now() WHERE root_id=$1 AND id=$2", &[&self.root_id,&id,&payload]).await.map_err(error)?;
        tx.commit().await.map_err(error)
    }
}
