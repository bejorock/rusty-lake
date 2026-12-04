//! Optional native SQL authorization commands for a host-owned warehouse registry.
use std::sync::Arc;

use lance::{CatalogOwnership, NamespaceOwner};
use tonic::Status;
use uuid::Uuid;

use super::{Access, Change, Grantee, Privilege, Resource, RoleChange, ScopedReadAccess};

/// Persist native role changes and read grants for one authenticated warehouse.
/// Hosts must check current role-management privileges and target membership in
/// their registry. For grants, use the context to authorize the current actor
/// and bind the grant to a native resource ID before persisting it.
#[tonic::async_trait]
pub trait WarehouseAccessAdmin: Send + Sync + 'static {
    async fn apply(
        &self,
        context: WarehouseAccessContext,
        command: WarehouseAccessCommand,
    ) -> Result<(), Status>;
}

/// The immutable session binding and ownership snapshot of a warehouse update.
pub struct WarehouseAccessContext {
    warehouse_id: Arc<str>,
    principal_id: Uuid,
    policy: Access,
}

impl WarehouseAccessContext {
    pub(crate) fn new(
        warehouse_id: Arc<str>,
        principal_id: Uuid,
        ownership: Arc<CatalogOwnership>,
    ) -> Self {
        Self {
            warehouse_id,
            principal_id,
            policy: Access::for_snapshot(ownership),
        }
    }

    pub fn warehouse_id(&self) -> &str {
        &self.warehouse_id
    }

    pub fn principal_id(&self) -> Uuid {
        self.principal_id
    }

    /// Resolve a grant to a native resource ID. Only an owner with USAGE on the
    /// resource's ancestors can grant or revoke its privileges. Supply the
    /// current actor's access from the same transaction as the grant change.
    pub fn authorize_read_grant(
        &self,
        grant: &WarehouseReadGrant,
        current: &ScopedReadAccess,
    ) -> Result<Uuid, Status> {
        if current.principal.id != self.principal_id {
            return Err(Status::permission_denied(
                "Insufficient warehouse privileges",
            ));
        }
        Ok(self
            .policy
            .owner(&current.principal, &grant.path, grant.resource)?
            .id)
    }

    /// Fail if dropping or delegating this role would affect native ownership.
    /// Do not reveal protected paths to a role manager without data access.
    pub fn require_unowned_role(&self, role_id: Uuid) -> Result<(), Status> {
        self.policy
            .reject_owning(NamespaceOwner::Role(role_id))
            .map_err(|_| Status::failed_precondition("Role owns a warehouse resource"))
    }
}

/// Only ordinary roles and read grants are dispatched; no ownership transfer,
/// delegation options, or write grants are supported on this path.
pub enum WarehouseAccessCommand {
    CreateRole(String),
    DropRole(String),
    RoleMembership {
        grant: bool,
        role: String,
        login: String,
    },
    ReadGrant(WarehouseReadGrant),
}

pub struct WarehouseReadGrant {
    pub grant: bool,
    pub role: String,
    pub privilege: WarehouseReadPrivilege,
    resource: Resource,
    path: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WarehouseReadPrivilege {
    Usage,
    Select,
}

pub(crate) fn parse(sql: &str) -> Result<Option<WarehouseAccessCommand>, Status> {
    let Some(command) = super::parse(sql)? else {
        return Ok(None);
    };
    if sql.len() > 4096 {
        return Err(Status::invalid_argument(
            "Warehouse access statement is too large",
        ));
    }
    use WarehouseAccessCommand as Command;
    Ok(Some(match command {
        Change::Role(RoleChange::Create(role)) if !role.eq_ignore_ascii_case(super::ADMIN) => {
            Command::CreateRole(role)
        }
        Change::Role(RoleChange::Drop(role)) if !role.eq_ignore_ascii_case(super::ADMIN) => {
            Command::DropRole(role)
        }
        Change::Role(RoleChange::Membership { grant, role, user })
            if !role.eq_ignore_ascii_case(super::ADMIN) =>
        {
            Command::RoleMembership {
                grant,
                role,
                login: user,
            }
        }
        Change::Grant {
            grant,
            privileges,
            resource,
            path,
            grantee: Grantee::Role(role),
        } if !role.eq_ignore_ascii_case(super::ADMIN) => {
            let privilege = match privileges.as_slice() {
                [Privilege::Usage] => WarehouseReadPrivilege::Usage,
                [Privilege::Select] => WarehouseReadPrivilege::Select,
                _ => return Err(unsupported()),
            };
            Command::ReadGrant(WarehouseReadGrant {
                grant,
                role,
                privilege,
                resource,
                path,
            })
        }
        _ => return Err(unsupported()),
    }))
}

fn unsupported() -> Status {
    Status::unimplemented("Only ordinary roles and read grants to roles are supported")
}

#[cfg(test)]
mod tests {
    use lance::{NamespaceIdentity, RelationKind};
    use tonic::Code;

    use super::*;

    #[test]
    fn scoped_role_sql_allows_only_ordinary_roles_and_read_grants() {
        assert!(matches!(
            parse("GRANT ROLE Readers TO USER alice").unwrap(),
            Some(WarehouseAccessCommand::RoleMembership { grant: true, role, login })
                if role == "readers" && login == "alice"
        ));
        assert!(matches!(
            parse("REVOKE USAGE ON NAMESPACE inventory FROM ROLE Readers").unwrap(),
            Some(WarehouseAccessCommand::ReadGrant(grant))
                if !grant.grant && grant.privilege == WarehouseReadPrivilege::Usage
        ));
        for sql in [
            "CREATE ROLE public",
            "CREATE ROLE lakehouse_admin",
            "GRANT SELECT ON TABLE inventory.orders TO USER alice",
            "GRANT INSERT ON TABLE inventory.orders TO ROLE readers",
            "ALTER TABLE inventory.orders OWNER TO ROLE readers",
            "CREATE ROLE readers; DROP ROLE existing",
        ] {
            assert!(parse(sql).is_err(), "unexpectedly accepted {sql}");
        }
        assert!(parse("INSERT INTO inventory.orders VALUES (1)")
            .unwrap()
            .is_none());
    }

    #[test]
    fn scoped_read_grant_requires_verified_owner_and_ancestor_usage() {
        let actor = Uuid::new_v4();
        let ancestor = NamespaceIdentity::new(NamespaceOwner::User(Uuid::new_v4()));
        let role = Uuid::new_v4();
        let table = NamespaceIdentity::new(NamespaceOwner::Role(role));
        let context = WarehouseAccessContext::new(
            "warehouse-a".into(),
            actor,
            Arc::new(CatalogOwnership {
                namespaces: [(vec!["inventory".into()], Some(ancestor))].into(),
                relations: [(
                    vec!["inventory".into(), "orders".into()],
                    (RelationKind::Table, Some(table)),
                )]
                .into(),
            }),
        );
        let Some(WarehouseAccessCommand::ReadGrant(grant)) =
            parse("GRANT SELECT ON TABLE inventory.orders TO ROLE readers").unwrap()
        else {
            panic!("expected native read grant");
        };
        let with_usage = || ScopedReadAccess::new(actor).with_usage(ancestor.id);
        for access in [
            ScopedReadAccess::new(actor).with_role(role),
            with_usage().with_select(table.id),
            ScopedReadAccess::new(Uuid::new_v4())
                .with_usage(ancestor.id)
                .with_role(role),
        ] {
            assert_eq!(
                context
                    .authorize_read_grant(&grant, &access)
                    .unwrap_err()
                    .code(),
                Code::PermissionDenied
            );
        }
        assert_eq!(
            context
                .authorize_read_grant(&grant, &with_usage().with_role(role))
                .unwrap(),
            table.id
        );
        assert_eq!(
            context.require_unowned_role(role).unwrap_err().code(),
            Code::FailedPrecondition
        );
        assert!(context.require_unowned_role(Uuid::new_v4()).is_ok());
    }
}
