//! Single-frontend table write lanes. No storage/network work while choosing a
//! lane: the catalog snapshot must be loaded only after acquiring it.
use datafusion::sql::{
    parser::{DFParser, Statement},
    sqlparser::ast::{FromTable, ObjectType, Statement as Ast, TableFactor, TableObject},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tonic::Status;

type Key = [String; 3];
#[derive(Clone, Default)]
pub(crate) struct WriteLanes(Arc<Mutex<HashMap<Key, Weak<AsyncMutex<()>>>>>);
impl WriteLanes {
    pub(crate) async fn acquire(&self, key: Key) -> Result<OwnedMutexGuard<()>, Status> {
        let lane = {
            let mut lanes = self
                .0
                .lock()
                .map_err(|_| Status::internal("Write lanes poisoned"))?;
            lanes.retain(|_, lane| lane.strong_count() > 0);
            if let Some(lane) = lanes.get(&key).and_then(Weak::upgrade) {
                lane
            } else {
                let lane = Arc::new(AsyncMutex::new(()));
                lanes.insert(key, Arc::downgrade(&lane));
                lane
            }
        };
        Ok(lane.lock_owned().await)
    }
}
#[cfg(test)]
pub(crate) fn key(table: &str, catalog: Option<&str>, schema: Option<&str>) -> Result<Key, Status> {
    Ok(lance::ledger_key(&crate::catalog::management::target(
        table, catalog, schema,
    )?))
}
fn reference(name: &str) -> Result<Key, Status> {
    let path = lance::parse_path(name).map_err(|e| Status::invalid_argument(e.to_string()))?;
    Ok(lance::ledger_key(&path))
}
/// Extract only the destination from syntax. Full semantic validation and
/// planning happen later, while holding the lane. INSERT sources are not locked.
pub(crate) fn target(sql: &str) -> Result<Option<Key>, Status> {
    if crate::catalog::indexes::is_index_statement(sql) {
        return reference(&crate::catalog::indexes::target(sql)?).map(Some);
    }
    if crate::catalog::management::is_namespace_ddl(sql) {
        return Ok(None);
    }
    let mut parsed =
        DFParser::parse_sql(sql).map_err(|e| Status::invalid_argument(e.to_string()))?;
    if parsed.len() != 1 {
        return Err(Status::invalid_argument(
            "Exactly one statement is required",
        ));
    }
    let Statement::Statement(ast) = parsed.pop_front().unwrap() else {
        return Ok(None);
    };
    let name = match ast.as_ref() {
        Ast::Insert(insert) => match &insert.table {
            TableObject::TableName(name) => Some(name.to_string()),
            _ => return Err(Status::unimplemented("INSERT requires a named table")),
        },
        Ast::Delete(delete) => {
            let (FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables)) =
                &delete.from;
            if tables.len() != 1 || !tables[0].joins.is_empty() {
                return Err(Status::unimplemented("DELETE requires one target table"));
            }
            match &tables[0].relation {
                TableFactor::Table { name, .. } => Some(name.to_string()),
                _ => return Err(Status::unimplemented("DELETE requires a named table")),
            }
        }
        Ast::CreateTable(create) => Some(create.name.to_string()),
        Ast::CreateView(view) => Some(view.name.to_string()),
        Ast::Drop {
            object_type: ObjectType::Table | ObjectType::View,
            names,
            ..
        } if names.len() == 1 => Some(names[0].to_string()),
        _ => None,
    };
    name.map(|n| reference(&n)).transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn qualified_targets_share_lanes_but_preserve_quoted_case() {
        let expected = Some([
            lance::ROOT_CATALOG.into(),
            lance::ROOT_SCHEMA.into(),
            "docs".into(),
        ]);
        for sql in [
            "INSERT INTO DOCS VALUES (1)",
            "DELETE FROM docs WHERE id=1",
            "CREATE INDEX f ON docs USING INVERTED (body)",
            "CALL optimize_fts_index('docs','f')",
            "CALL drop_fts_index('docs','f')",
            "CREATE INDEX v ON docs USING IVF_FLAT (embedding) WITH (num_partitions=1)",
            "CALL optimize_vector_index('docs','v')",
            "CALL drop_vector_index('docs','v')",
            "DROP TABLE docs",
            "CREATE TABLE docs (id BIGINT)",
        ] {
            assert_eq!(target(sql).unwrap(), expected, "{sql}");
        }
        assert_eq!(
            target("DROP TABLE sales.eu.raw.docs").unwrap(),
            target("DROP TABLE sales.\"eu.raw\".docs").unwrap()
        );
        for sql in [
            "DELETE FROM \"Docs\"",
            "DELETE FROM erica.public.docs",
            "DELETE FROM erica.docs",
        ] {
            assert_ne!(target(sql).unwrap(), expected);
        }
        assert!(target("DELETE FROM docs; DELETE FROM other").is_err());
        assert!(target("CALL optimize_fts_index('docs','f', 'bad')").is_err());
    }
    #[tokio::test]
    async fn same_table_waits_other_tables_progress_and_cancelled_waiters_release() {
        let lanes = WriteLanes::default();
        let docs = key("docs", None, None).unwrap();
        let held = lanes.acquire(docs.clone()).await.unwrap();
        let mut waiting = Box::pin(lanes.acquire(docs.clone()));
        assert!(futures::poll!(&mut waiting).is_pending());
        let other = lanes
            .acquire(key("other", None, None).unwrap())
            .await
            .unwrap();
        drop(other);
        drop(waiting);
        drop(held);
        let held = lanes.acquire(docs).await.unwrap();
        drop(held);
        let _other = lanes
            .acquire(key("other", None, None).unwrap())
            .await
            .unwrap();
        assert_eq!(lanes.0.lock().unwrap().len(), 1, "unused keys are pruned");
    }
}
