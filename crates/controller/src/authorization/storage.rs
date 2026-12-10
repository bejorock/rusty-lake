//! Shared storage-grant grammar and fixed-warehouse grant persistence.
use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser, tokenizer::Token};
use query_runtime::{StorageObject, StoragePrefix};
use tonic::Status;

use super::{command, store};
use crate::{auth::AccountStamp, control::Postgres};

/// A read grant on a canonical bucket root or key prefix, to an ordinary role.
#[derive(Debug)]
pub struct StorageReadGrant {
    pub grant: bool,
    pub prefix: StoragePrefix,
    pub role: String,
}

pub(crate) fn parse(sql: &str) -> Result<Option<StorageReadGrant>, Status> {
    let mut p = Parser::new(&GenericDialect {})
        .try_with_sql(sql)
        .map_err(|_| command::invalid())?;
    let [first, privilege, on, storage] = p.peek_tokens_ref::<4>();
    let grant = command::word(&first.token, "GRANT");
    if !(grant || command::word(&first.token, "REVOKE"))
        || !command::word(&privilege.token, "READ")
        || !command::word(&on.token, "ON")
        || !command::word(&storage.token, "STORAGE")
    {
        return Ok(None);
    }
    if sql.len() > 4096 {
        return Err(Status::invalid_argument(
            "Storage grant statement is too large",
        ));
    }
    for _ in 0..4 {
        p.next_token();
    }
    let Token::SingleQuotedString(uri) = p.next_token().token else {
        return Err(command::invalid());
    };
    let prefix = uri.parse().map_err(|_| {
        Status::invalid_argument("Expected a canonical s3://bucket/ or s3://bucket/prefix/")
    })?;
    command::expect(&mut p, if grant { "TO" } else { "FROM" })?;
    command::expect(&mut p, "ROLE")?;
    let role = command::name(&mut p)?;
    command::finish(&mut p)?;
    Ok(Some(StorageReadGrant {
        grant,
        prefix,
        role,
    }))
}

pub(crate) async fn allows(
    pg: &Postgres,
    stamp: AccountStamp,
    files: &[StorageObject],
) -> Result<bool, Status> {
    let mut client = pg.client.lock().await;
    let tx = client.transaction().await.map_err(store::unavailable)?;
    pg.check(&tx).await?;
    let principal = store::principal(&tx, stamp).await?;
    let role_ids: Vec<_> = principal.roles.into_iter().collect();
    let buckets: Vec<_> = files.iter().map(StorageObject::bucket).collect();
    let rows = tx
        .query(
            "SELECT bucket, key_prefix FROM erica_access.role_storage_read_grants
             WHERE role_id=ANY($1) AND bucket=ANY($2)",
            &[&role_ids, &buckets],
        )
        .await
        .map_err(store::unavailable)?;
    tx.commit().await.map_err(store::unavailable)?;
    let prefixes = rows
        .into_iter()
        .map(|row| {
            format!("s3://{}/{}", row.get::<_, &str>(0), row.get::<_, &str>(1))
                .parse::<StoragePrefix>()
                .map_err(|_| Status::failed_precondition("Invalid stored storage grant"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(files
        .iter()
        .all(|file| prefixes.iter().any(|prefix| prefix.contains(file))))
}

pub(crate) async fn change(
    pg: &Postgres,
    stamp: AccountStamp,
    change: StorageReadGrant,
) -> Result<i64, Status> {
    let mut client = pg.client.lock().await;
    let tx = client.transaction().await.map_err(store::unavailable)?;
    pg.check(&tx).await?;
    if !store::principal(&tx, stamp).await?.admin {
        return Err(Status::permission_denied(
            "Storage grant administration denied",
        ));
    }
    let role = store::role(&tx, &change.role).await?;
    let sql = if change.grant {
        "INSERT INTO erica_access.role_storage_read_grants(role_id,bucket,key_prefix)
         VALUES ($1,$2,$3) ON CONFLICT DO NOTHING"
    } else {
        "DELETE FROM erica_access.role_storage_read_grants
         WHERE role_id=$1 AND bucket=$2 AND key_prefix=$3"
    };
    let rows = tx
        .execute(
            sql,
            &[&role, &change.prefix.bucket(), &change.prefix.key_prefix()],
        )
        .await
        .map_err(store::unavailable)?;
    tx.commit().await.map_err(store::unavailable)?;
    Ok(rows as i64)
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn parses_a_bucket_or_nested_prefix_and_an_explicit_role() {
        let grant = parse(
            "/* authorize */ GRANT READ ON STORAGE 's3://raw-data/sales/2026/' TO ROLE Readers;",
        )
        .unwrap()
        .unwrap();
        assert!(grant.grant);
        assert_eq!(grant.role, "readers");
        assert_eq!(grant.prefix.bucket(), "raw-data");
        assert_eq!(grant.prefix.key_prefix(), "sales/2026/");
        let revoke = parse("REVOKE READ ON STORAGE 's3://raw-data/' FROM ROLE \"CaseRole\"")
            .unwrap()
            .unwrap();
        assert!(!revoke.grant);
        assert_eq!(revoke.role, "CaseRole");
        assert_eq!(revoke.prefix.key_prefix(), "");
        assert!(parse("GRANT SELECT ON TABLE sales TO ROLE readers")
            .unwrap()
            .is_none());
    }

    #[test]
    fn storage_updates_cannot_target_users_files_or_more_than_one_statement() {
        for sql in [
            "GRANT READ ON STORAGE 's3://raw-data/x/' TO USER reader",
            "GRANT READ ON STORAGE 's3://raw-data/x/' TO ROLE PUBLIC",
            "GRANT READ ON STORAGE 's3://raw-data/x.csv' TO ROLE readers",
            "GRANT READ ON STORAGE 's3://raw-data/x/' TO ROLE readers; SELECT 1",
            "REVOKE READ ON STORAGE 's3://raw-data/x/' TO ROLE readers",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
    }
}
