//! Namespace authorization policy for the managed-auth preview.
mod command;
pub(crate) mod inventory;
mod policy;
mod read_policy;
pub(crate) mod storage;
mod store;
pub(crate) mod warehouse_sql;

pub(crate) use command::{
    owner_statement, parse, Change, Grantee, Privilege, Resource, RoleChange,
};
pub(crate) use policy::{drop_user, role_change, Access};
mod scoped;
pub use read_policy::{WarehouseReadPolicy, WarehouseReadRelation, WarehouseRelationKind};
pub use scoped::ScopedReadAccess;
pub(crate) use store::Principal;

pub(crate) const ADMIN: &str = "lakehouse_admin";

pub(crate) fn unavailable() -> tonic::Status {
    tonic::Status::failed_precondition(
        "This operation is not supported in the authorization preview",
    )
}
