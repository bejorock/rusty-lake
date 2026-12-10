use query_runtime::StoragePrefix;
use uuid::Uuid;

use super::{Principal, Privilege};

/// Current effective grants for one verified principal in one warehouse.
/// Resource IDs are native catalog identities, not SQL names. Direct and role
/// grants use the same methods; the host resolves role membership and grants.
pub struct ScopedReadAccess {
    pub(crate) principal: Principal,
    pub(crate) admission_revision: Option<Uuid>,
    pub(super) create_root_namespace: bool,
    pub(crate) inspect_write_operations: bool,
    pub(crate) recover_write_operations: bool,
    pub(crate) file_scope: Option<Uuid>,
    pub(crate) storage_reads: Vec<StoragePrefix>,
}

impl ScopedReadAccess {
    /// Start with ownership only, without any grants or role memberships.
    pub fn new(principal_id: Uuid) -> Self {
        Self {
            principal: Principal {
                id: principal_id,
                ownership_subject: principal_id,
                admin: false,
                roles: Default::default(),
                grants: Default::default(),
            },
            admission_revision: None,
            create_root_namespace: false,
            inspect_write_operations: false,
            recover_write_operations: false,
            file_scope: None,
            storage_reads: Vec::new(),
        }
    }

    /// Bind admitted file scans to an opaque, non-nil storage scope supplied
    /// by the host (not by SQL). Include the same scope on each live recheck.
    pub fn with_file_scope(mut self, scope: Uuid) -> Self {
        self.file_scope = Some(scope);
        self
    }

    /// Include a current read grant derived from this caller's warehouse roles.
    /// Without an explicit grant, even a warehouse administrator cannot read files.
    pub fn with_storage_read(mut self, prefix: StoragePrefix) -> Self {
        self.storage_reads.push(prefix);
        self
    }

    /// Set a distinct, non-recycled native user identity for this warehouse admission.
    /// This must be used with admission revisions. It controls ownership and write receipts,
    /// not authentication, role assignments, policy callbacks, or the caller's verified UUID.
    /// Return the same subject from the host's owner-recipient resolver and live grant checks.
    pub fn with_ownership_subject(mut self, subject: Uuid) -> Self {
        self.principal.ownership_subject = subject;
        self
    }

    /// Non-secret revision for this principal's admission to this warehouse. When revision
    /// checks are enabled, return a fresh value whenever admission is withdrawn and restored.
    pub fn with_admission_revision(mut self, revision: Uuid) -> Self {
        self.admission_revision = Some(revision);
        self
    }

    /// Allow inspection of unresolved write operations in this warehouse, if
    /// enabled. This grants neither table access nor write or recovery rights.
    pub fn with_inspect_write_operations(mut self) -> Self {
        self.inspect_write_operations = true;
        self
    }

    /// Allow checking and recording an exact write commit in this warehouse,
    /// if enabled. This does not grant inspection, data access, or SQL writes.
    pub fn with_recover_write_operations(mut self) -> Self {
        self.recover_write_operations = true;
        self
    }

    /// Allow CREATE NAMESPACE directly under the warehouse root, if enabled.
    /// This neither grants access to existing namespaces nor allows creating
    /// tables at the root. For nested namespaces, native ownership/CREATE applies.
    pub fn with_create_root_namespace(mut self) -> Self {
        self.create_root_namespace = true;
        self
    }

    /// Include ownership held by the given role.
    pub fn with_role(mut self, role_id: Uuid) -> Self {
        self.principal.roles.insert(role_id);
        self
    }

    /// Grant USAGE on the given namespace; parents need their own USAGE or owner.
    pub fn with_usage(mut self, namespace_id: Uuid) -> Self {
        self.principal
            .grants
            .insert((namespace_id, Privilege::Usage));
        self
    }

    /// Grant CREATE in the given namespace. USAGE still applies to it and its parents.
    pub fn with_create(mut self, namespace_id: Uuid) -> Self {
        self.principal
            .grants
            .insert((namespace_id, Privilege::Create));
        self
    }

    /// Grant SELECT on the given native table. Ancestor USAGE still applies.
    pub fn with_select(mut self, table_id: Uuid) -> Self {
        self.principal.grants.insert((table_id, Privilege::Select));
        self
    }

    /// Grant INSERT on the given native table when literal inserts are enabled.
    /// Ancestor USAGE still applies. This does not grant SELECT.
    pub fn with_insert(mut self, table_id: Uuid) -> Self {
        self.principal.grants.insert((table_id, Privilege::Insert));
        self
    }

    /// Grant filtered DELETE on the given native table when enabled. Ancestor
    /// USAGE still applies. This does not grant SELECT or INSERT.
    pub fn with_delete(mut self, table_id: Uuid) -> Self {
        self.principal.grants.insert((table_id, Privilege::Delete));
        self
    }
}
