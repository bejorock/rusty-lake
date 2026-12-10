//! Durable membership and grants; all policy mutations use the controller's
//! existing root owner connection rather than acquiring a second owner lease.
use std::collections::HashSet;

use lance::NamespaceOwner;
use tokio_postgres::Transaction;
use tonic::Status;
use uuid::Uuid;

use super::{Grantee, Privilege, Resource, RoleChange};
use crate::auth::AccountStamp;

#[derive(Debug)]
pub(crate) struct Principal {
    pub id: Uuid,
    /// Native user ownership and durable write receipts; never an authentication identity.
    pub(crate) ownership_subject: Uuid,
    pub admin: bool,
    pub roles: HashSet<Uuid>,
    pub(super) grants: HashSet<(Uuid, Privilege)>,
}

impl Principal {
    pub(super) fn owns(&self, owner: NamespaceOwner) -> bool {
        match owner {
            NamespaceOwner::User(id) => id == self.ownership_subject,
            NamespaceOwner::Role(id) => self.roles.contains(&id),
        }
    }

    pub(super) fn has(&self, id: Uuid, privilege: Privilege) -> bool {
        self.grants.contains(&(id, privilege))
    }
}

pub(super) fn unavailable(_: tokio_postgres::Error) -> Status {
    Status::unavailable("PostgreSQL namespace authorization store unavailable")
}

pub(super) async fn principal(
    tx: &Transaction<'_>,
    stamp: AccountStamp,
) -> Result<Principal, Status> {
    let admin = tx.query_opt(
        "SELECT is_admin FROM erica_auth.accounts WHERE id=$1 AND revision=$2 AND enabled FOR SHARE",
        &[&stamp.id, &stamp.revision],
    ).await.map_err(unavailable)?.ok_or_else(|| Status::unauthenticated("Account session is no longer active"))?.get(0);
    let roles = tx
        .query(
            "SELECT role_id FROM erica_access.memberships WHERE user_id=$1",
            &[&stamp.id],
        )
        .await
        .map_err(unavailable)?
        .iter()
        .map(|r| r.get(0))
        .collect::<HashSet<Uuid>>();
    let role_ids: Vec<Uuid> = roles.iter().copied().collect();
    let grants = tx.query("SELECT namespace_id,privilege FROM erica_access.grants WHERE user_id=$1 OR role_id=ANY($2) UNION ALL SELECT relation_id,privilege FROM erica_access.relation_grants WHERE user_id=$1 OR role_id=ANY($2)", &[&stamp.id, &role_ids])
        .await.map_err(unavailable)?.iter().map(|r| {
            let privilege = Privilege::parse(r.get::<_, &str>(1))
                .ok_or_else(|| Status::failed_precondition("Unsupported stored privilege"))?;
            Ok::<_, Status>((r.get(0), privilege))
        }).collect::<Result<_, _>>()?;
    Ok(Principal {
        id: stamp.id,
        ownership_subject: stamp.id,
        admin,
        roles,
        grants,
    })
}

pub(super) async fn role(tx: &Transaction<'_>, name: &str) -> Result<Uuid, Status> {
    ordinary_role(name)?;
    Ok(tx
        .query_opt("SELECT id FROM erica_access.roles WHERE name=$1", &[&name])
        .await
        .map_err(unavailable)?
        .ok_or_else(|| Status::not_found("Role not found"))?
        .get(0))
}

fn ordinary_role(name: &str) -> Result<(), Status> {
    if name.eq_ignore_ascii_case(super::ADMIN) {
        return Err(Status::permission_denied(
            "lakehouse_admin is managed by the trusted operator",
        ));
    }
    Ok(())
}

pub(super) async fn target(
    tx: &Transaction<'_>,
    grantee: &Grantee,
) -> Result<NamespaceOwner, Status> {
    Ok(match grantee {
        Grantee::Role(name) => NamespaceOwner::Role(role(tx, name).await?),
        Grantee::User(name) => NamespaceOwner::User(
            tx.query_opt(
                "SELECT id FROM erica_auth.accounts WHERE username=$1",
                &[name],
            )
            .await
            .map_err(unavailable)?
            .ok_or_else(|| Status::not_found("Account not found"))?
            .get(0),
        ),
    })
}

pub(super) async fn roles(
    tx: &Transaction<'_>,
    change: &RoleChange,
    owned: impl Fn(NamespaceOwner) -> Result<(), Status>,
) -> Result<i64, Status> {
    let rows = match change {
        RoleChange::Create(name) => {
            ordinary_role(name)?;
            let count = tx.execute("INSERT INTO erica_access.roles(id,name) VALUES ($1,$2) ON CONFLICT (name) DO NOTHING", &[&Uuid::new_v4(), name]).await.map_err(unavailable)?;
            if count == 0 {
                return Err(Status::already_exists("Role already exists"));
            }
            count
        }
        RoleChange::Drop(name) => {
            let id = role(tx, name).await?;
            owned(NamespaceOwner::Role(id))?;
            tx.execute("DELETE FROM erica_access.roles WHERE id=$1", &[&id])
                .await
                .map_err(unavailable)?
        }
        RoleChange::Membership {
            grant,
            role: name,
            user,
        } => {
            let id = role(tx, name).await?;
            let NamespaceOwner::User(user) = target(tx, &Grantee::User(user.clone())).await? else {
                unreachable!()
            };
            let sql = if *grant {
                "INSERT INTO erica_access.memberships(role_id,user_id) VALUES ($1,$2) ON CONFLICT DO NOTHING"
            } else {
                "DELETE FROM erica_access.memberships WHERE role_id=$1 AND user_id=$2"
            };
            tx.execute(sql, &[&id, &user]).await.map_err(unavailable)?
        }
    };
    Ok(rows as i64)
}

pub(super) async fn grants(
    tx: &Transaction<'_>,
    grant: bool,
    resource: Resource,
    scope: Uuid,
    grantee: NamespaceOwner,
    privileges: &[Privilege],
) -> Result<i64, Status> {
    let (table, key) = match resource {
        Resource::Namespace => ("grants", "namespace_id"),
        Resource::Relation(_) => ("relation_grants", "relation_id"),
    };
    let (column, id) = match grantee {
        NamespaceOwner::User(id) => ("user_id", id),
        NamespaceOwner::Role(id) => ("role_id", id),
    };
    let sql = if grant {
        format!("INSERT INTO erica_access.{table}({key},{column},privilege) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING")
    } else {
        format!("DELETE FROM erica_access.{table} WHERE {key}=$1 AND {column}=$2 AND privilege=$3")
    };
    let mut rows = 0;
    for privilege in privileges {
        rows += tx
            .execute(&sql, &[&scope, &id, &privilege.as_str()])
            .await
            .map_err(unavailable)?;
    }
    Ok(rows as i64)
}
