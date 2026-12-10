//! Optional native SQL authorization commands for a host-owned warehouse registry.
use std::sync::Arc;

use lance::{CatalogOwnership, NamespaceOwner, RelationKind};
use tonic::Status;
use uuid::Uuid;

use super::{Access, Change, Grantee, Privilege, Resource, RoleChange, ScopedReadAccess};

/// Persist native role changes and scoped grants for one authenticated warehouse.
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

    /// Persist a single native table's INSERT grant for an ordinary role.
    /// Call `authorize_insert_grant` with the actor's current access before
    /// persisting the returned resource ID in the bound warehouse's registry.
    async fn apply_insert_grant(
        &self,
        _context: WarehouseAccessContext,
        _grant: WarehouseInsertGrant,
    ) -> Result<(), Status> {
        Err(Status::unimplemented(
            "Warehouse INSERT grants are not enabled",
        ))
    }

    /// Persist a single native table's DELETE grant for an ordinary role.
    /// Call `authorize_delete_grant` with the actor's current access before
    /// persisting the returned resource ID in the bound warehouse's registry.
    async fn apply_delete_grant(
        &self,
        _context: WarehouseAccessContext,
        _grant: WarehouseDeleteGrant,
    ) -> Result<(), Status> {
        Err(Status::unimplemented(
            "Warehouse DELETE grants are not enabled",
        ))
    }

    /// Persist a bucket/prefix read grant. Require current admission and a
    /// dedicated host-authorized grant administrator in the same transaction.
    /// This does not configure a bucket or modify object-store policy.
    async fn apply_storage_read_grant(
        &self,
        _context: WarehouseAccessContext,
        _grant: crate::StorageReadGrant,
    ) -> Result<(), Status> {
        Err(Status::unimplemented("Storage read grants are not enabled"))
    }
}

/// The immutable session binding and ownership snapshot of a warehouse update.
pub struct WarehouseAccessContext {
    warehouse_id: Arc<str>,
    principal_id: Uuid,
    owner_subject: Uuid,
    admission_revision: Option<Uuid>,
    policy: Access,
}

impl WarehouseAccessContext {
    pub(crate) fn new(
        warehouse_id: Arc<str>,
        access: &ScopedReadAccess,
        ownership: Arc<CatalogOwnership>,
    ) -> Self {
        Self {
            warehouse_id,
            principal_id: access.principal.id,
            owner_subject: access.principal.ownership_subject,
            admission_revision: access.admission_revision,
            policy: Access::for_snapshot(ownership),
        }
    }

    pub fn warehouse_id(&self) -> &str {
        &self.warehouse_id
    }

    pub fn principal_id(&self) -> Uuid {
        self.principal_id
    }

    /// Require the exact admission that submitted this change. Call within the registry
    /// transaction for role membership/administration as well as resource grant changes.
    pub fn require_current_admission(&self, current: &ScopedReadAccess) -> Result<(), Status> {
        if self.principal_id != current.principal.id
            || self.owner_subject != current.principal.ownership_subject
            || self.admission_revision != current.admission_revision
        {
            return Err(Status::permission_denied("Warehouse admission changed"));
        }
        Ok(())
    }

    /// Resolve a grant to a native resource ID. Only an owner with USAGE on the
    /// resource's ancestors can grant or revoke its privileges. Supply the
    /// current actor's access from the same transaction as the grant change.
    pub fn authorize_read_grant(
        &self,
        grant: &WarehouseReadGrant,
        current: &ScopedReadAccess,
    ) -> Result<Uuid, Status> {
        self.authorize_grant(&grant.path, grant.resource, current)
    }

    /// Bind INSERT grant/revoke to an owned native table's UUID. Ancestor
    /// USAGE is required; holding INSERT or managing roles is not ownership.
    /// Supply the actor's current access from the grant change transaction.
    pub fn authorize_insert_grant(
        &self,
        grant: &WarehouseInsertGrant,
        current: &ScopedReadAccess,
    ) -> Result<Uuid, Status> {
        self.authorize_grant(
            &grant.path,
            Resource::Relation(RelationKind::Table),
            current,
        )
    }

    /// Bind DELETE grant/revoke to an owned native table's UUID. Ancestor
    /// USAGE is required; holding DELETE or managing roles is not ownership.
    /// Supply the actor's current access from the grant change transaction.
    pub fn authorize_delete_grant(
        &self,
        grant: &WarehouseDeleteGrant,
        current: &ScopedReadAccess,
    ) -> Result<Uuid, Status> {
        self.authorize_grant(
            &grant.path,
            Resource::Relation(RelationKind::Table),
            current,
        )
    }

    fn authorize_grant(
        &self,
        path: &[String],
        resource: Resource,
        current: &ScopedReadAccess,
    ) -> Result<Uuid, Status> {
        self.require_current_admission(current)?;
        Ok(self.policy.owner(&current.principal, path, resource)?.id)
    }

    /// Fail if dropping or delegating this role would affect native ownership.
    /// Do not reveal protected paths to a role manager without data access.
    pub fn require_unowned_role(&self, role_id: Uuid) -> Result<(), Status> {
        self.policy
            .reject_owning(NamespaceOwner::Role(role_id))
            .map_err(|_| Status::failed_precondition("Role owns a warehouse resource"))
    }
}

/// Ordinary roles and read grants, separate from the opt-in write grant hooks.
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

/// A grant or revoke of INSERT on one native table to or from an ordinary role.
pub struct WarehouseInsertGrant {
    pub grant: bool,
    pub role: String,
    path: Vec<String>,
}

/// A grant or revoke of DELETE on one native table to or from an ordinary role.
pub struct WarehouseDeleteGrant {
    pub grant: bool,
    pub role: String,
    path: Vec<String>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct WarehouseGrantOptions {
    pub(crate) insert: bool,
    pub(crate) delete: bool,
}

pub(crate) enum WarehouseAccessUpdate {
    RoleOrRead(WarehouseAccessCommand),
    InsertGrant(WarehouseInsertGrant),
    DeleteGrant(WarehouseDeleteGrant),
    StorageReadGrant(crate::StorageReadGrant),
}

pub(crate) fn parse(
    sql: &str,
    grants: WarehouseGrantOptions,
) -> Result<Option<WarehouseAccessUpdate>, Status> {
    let Some(command) = super::parse(sql)? else {
        return Ok(None);
    };
    if sql.len() > 4096 {
        return Err(Status::invalid_argument(
            "Warehouse access statement is too large",
        ));
    }
    use WarehouseAccessCommand as Command;
    let read_or_role = match command {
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
                [Privilege::Insert] if grants.insert => {
                    return Ok(Some(WarehouseAccessUpdate::InsertGrant(
                        WarehouseInsertGrant { grant, role, path },
                    )));
                }
                [Privilege::Delete] if grants.delete => {
                    return Ok(Some(WarehouseAccessUpdate::DeleteGrant(
                        WarehouseDeleteGrant { grant, role, path },
                    )));
                }
                _ => return Err(unsupported(grants)),
            };
            Command::ReadGrant(WarehouseReadGrant {
                grant,
                role,
                privilege,
                resource,
                path,
            })
        }
        _ => return Err(unsupported(grants)),
    };
    Ok(Some(WarehouseAccessUpdate::RoleOrRead(read_or_role)))
}

fn unsupported(grants: WarehouseGrantOptions) -> Status {
    let message = match (grants.insert, grants.delete) {
        (true, true) => {
            "Only ordinary roles and USAGE, SELECT, INSERT, or DELETE grants to roles are supported"
        }
        (true, false) => {
            "Only ordinary roles and USAGE, SELECT, or INSERT grants to roles are supported"
        }
        (false, true) => {
            "Only ordinary roles and USAGE, SELECT, or DELETE grants to roles are supported"
        }
        (false, false) => "Only ordinary roles and read grants to roles are supported",
    };
    Status::unimplemented(message)
}

#[cfg(test)]
mod tests {
    use lance::{NamespaceIdentity, RelationKind};
    use tonic::Code;

    use super::*;

    const READ_ONLY: WarehouseGrantOptions = WarehouseGrantOptions {
        insert: false,
        delete: false,
    };
    const INSERT_ONLY: WarehouseGrantOptions = WarehouseGrantOptions {
        insert: true,
        ..READ_ONLY
    };
    const DELETE_ONLY: WarehouseGrantOptions = WarehouseGrantOptions {
        delete: true,
        ..READ_ONLY
    };

    #[test]
    fn scoped_role_sql_allows_only_ordinary_roles_and_read_grants() {
        assert!(matches!(
            parse("GRANT ROLE Readers TO USER alice", READ_ONLY).unwrap(),
            Some(WarehouseAccessUpdate::RoleOrRead(WarehouseAccessCommand::RoleMembership {
                grant: true, role, login
            }))
                if role == "readers" && login == "alice"
        ));
        assert!(matches!(
            parse("REVOKE USAGE ON NAMESPACE inventory FROM ROLE Readers", READ_ONLY).unwrap(),
            Some(WarehouseAccessUpdate::RoleOrRead(WarehouseAccessCommand::ReadGrant(grant)))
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
            assert!(
                parse(sql, READ_ONLY).is_err(),
                "unexpectedly accepted {sql}"
            );
        }
        assert!(parse("INSERT INTO inventory.orders VALUES (1)", READ_ONLY)
            .unwrap()
            .is_none());
    }

    #[test]
    fn scoped_insert_grant_is_opt_in_and_only_targets_a_table_and_ordinary_role() {
        for (verb, preposition, should_grant) in [("GRANT", "TO", true), ("REVOKE", "FROM", false)]
        {
            let sql = format!("{verb} INSERT ON TABLE inventory.orders {preposition} ROLE Writers");
            assert_eq!(
                parse(&sql, READ_ONLY).err().unwrap().code(),
                Code::Unimplemented
            );
            let Some(WarehouseAccessUpdate::InsertGrant(grant)) = parse(&sql, INSERT_ONLY).unwrap()
            else {
                panic!("expected a typed INSERT grant");
            };
            assert_eq!(grant.grant, should_grant);
            assert_eq!(grant.role, "writers");
            assert_eq!(grant.path, ["inventory", "orders"]);
        }
        for sql in [
            "GRANT INSERT ON TABLE inventory.orders TO USER alice",
            "GRANT INSERT ON TABLE inventory.orders TO ROLE lakehouse_admin",
            "GRANT INSERT ON TABLE inventory.orders TO ROLE public",
            "GRANT INSERT ON VIEW inventory.orders TO ROLE writers",
            "GRANT INSERT ON NAMESPACE inventory TO ROLE writers",
            "GRANT SELECT, INSERT ON TABLE inventory.orders TO ROLE writers",
            "GRANT INSERT ON TABLE inventory.orders TO ROLE writers WITH GRANT OPTION",
            "GRANT INSERT ON TABLE inventory.orders TO ROLE writers; DROP ROLE readers",
            "GRANT DELETE ON TABLE inventory.orders TO ROLE writers",
        ] {
            assert!(
                parse(sql, INSERT_ONLY).is_err(),
                "unexpectedly accepted {sql}"
            );
        }
    }

    #[test]
    fn scoped_delete_grant_requires_its_own_opt_in_and_one_native_table() {
        for (verb, preposition, should_grant) in [("GRANT", "TO", true), ("REVOKE", "FROM", false)]
        {
            let sql = format!("{verb} DELETE ON TABLE inventory.orders {preposition} ROLE Writers");
            for disabled in [READ_ONLY, INSERT_ONLY] {
                assert_eq!(
                    parse(&sql, disabled).err().unwrap().code(),
                    Code::Unimplemented
                );
            }
            let Some(WarehouseAccessUpdate::DeleteGrant(grant)) = parse(&sql, DELETE_ONLY).unwrap()
            else {
                panic!("expected a typed DELETE grant");
            };
            assert_eq!(grant.grant, should_grant);
            assert_eq!(grant.role, "writers");
            assert_eq!(grant.path, ["inventory", "orders"]);
        }
        for sql in [
            "GRANT DELETE ON TABLE inventory.orders TO USER alice",
            "GRANT DELETE ON TABLE inventory.orders TO ROLE lakehouse_admin",
            "GRANT DELETE ON TABLE inventory.orders TO ROLE public",
            "GRANT DELETE ON VIEW inventory.orders TO ROLE writers",
            "GRANT DELETE ON NAMESPACE inventory TO ROLE writers",
            "GRANT SELECT, DELETE ON TABLE inventory.orders TO ROLE writers",
            "GRANT DELETE ON TABLE inventory.orders TO ROLE writers WITH GRANT OPTION",
            "GRANT DELETE ON TABLE inventory.orders TO ROLE writers; DROP ROLE readers",
            "GRANT INSERT ON TABLE inventory.orders TO ROLE writers",
        ] {
            assert!(
                parse(sql, DELETE_ONLY).is_err(),
                "unexpectedly accepted {sql}"
            );
        }
    }

    #[test]
    fn scoped_read_grant_requires_verified_owner_and_ancestor_usage() {
        let actor = Uuid::new_v4();
        let ancestor = NamespaceIdentity::new(NamespaceOwner::User(Uuid::new_v4()));
        let role = Uuid::new_v4();
        let table = NamespaceIdentity::new(NamespaceOwner::Role(role));
        let context = WarehouseAccessContext::new(
            "warehouse-a".into(),
            &ScopedReadAccess::new(actor),
            Arc::new(CatalogOwnership {
                namespaces: [(vec!["inventory".into()], Some(ancestor))].into(),
                relations: [(
                    vec!["inventory".into(), "orders".into()],
                    (RelationKind::Table, Some(table)),
                )]
                .into(),
            }),
        );
        let Some(WarehouseAccessUpdate::RoleOrRead(WarehouseAccessCommand::ReadGrant(grant))) =
            parse(
                "GRANT SELECT ON TABLE inventory.orders TO ROLE readers",
                READ_ONLY,
            )
            .unwrap()
        else {
            panic!("expected native read grant");
        };
        let with_usage = || ScopedReadAccess::new(actor).with_usage(ancestor.id);
        for access in [
            ScopedReadAccess::new(actor).with_role(role),
            with_usage().with_select(table.id),
            with_usage()
                .with_role(role)
                .with_ownership_subject(Uuid::new_v4()),
            with_usage()
                .with_role(role)
                .with_admission_revision(Uuid::new_v4()),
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

        let Some(WarehouseAccessUpdate::InsertGrant(insert)) = parse(
            "GRANT INSERT ON TABLE inventory.orders TO ROLE writers",
            INSERT_ONLY,
        )
        .unwrap() else {
            panic!("expected native INSERT grant");
        };
        for access in [
            ScopedReadAccess::new(actor).with_role(role),
            with_usage().with_insert(table.id),
            ScopedReadAccess::new(Uuid::new_v4())
                .with_usage(ancestor.id)
                .with_role(role),
        ] {
            assert_eq!(
                context
                    .authorize_insert_grant(&insert, &access)
                    .unwrap_err()
                    .code(),
                Code::PermissionDenied
            );
        }
        assert_eq!(
            context
                .authorize_insert_grant(&insert, &with_usage().with_role(role))
                .unwrap(),
            table.id
        );

        let Some(WarehouseAccessUpdate::DeleteGrant(delete)) = parse(
            "REVOKE DELETE ON TABLE inventory.orders FROM ROLE writers",
            DELETE_ONLY,
        )
        .unwrap() else {
            panic!("expected native DELETE grant");
        };
        for access in [
            ScopedReadAccess::new(actor).with_role(role),
            with_usage().with_delete(table.id),
            ScopedReadAccess::new(Uuid::new_v4())
                .with_usage(ancestor.id)
                .with_role(role),
        ] {
            assert_eq!(
                context
                    .authorize_delete_grant(&delete, &access)
                    .unwrap_err()
                    .code(),
                Code::PermissionDenied
            );
        }
        assert_eq!(
            context
                .authorize_delete_grant(&delete, &with_usage().with_role(role))
                .unwrap(),
            table.id
        );
    }
}
