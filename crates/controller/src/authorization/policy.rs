//! Evaluate namespace access against a pinned catalog and a current account
//! revision. Role membership grants only the powers stored for each resource.
use std::sync::Arc;

use lance::{
    CatalogChange, CatalogOwnership, NamespaceIdentity, NamespaceOwner, RelationKind, WriteIntent,
};
use tonic::Status;

use super::{store, Grantee, Privilege, Resource, RoleChange, ScopedReadAccess};
use crate::{auth::AccountStamp, control::Postgres, WarehouseReadRelation};

pub(crate) struct Access {
    ownership: Arc<CatalogOwnership>,
}

fn denied() -> Status {
    Status::permission_denied("Insufficient warehouse privileges")
}

impl Access {
    pub(crate) async fn read(intent: &WriteIntent) -> Result<Self, Status> {
        let ownership = lance::catalog_ownership(intent)
            .await
            .map_err(|_| Status::failed_precondition("Cannot read catalog ownership"))?;
        Ok(Self::for_snapshot(Arc::new(ownership)))
    }

    pub(crate) fn for_snapshot(ownership: Arc<CatalogOwnership>) -> Self {
        Self { ownership }
    }

    pub(crate) async fn principal(
        pg: &Postgres,
        stamp: AccountStamp,
    ) -> Result<store::Principal, Status> {
        let mut client = pg.client.lock().await;
        let tx = client.transaction().await.map_err(store::unavailable)?;
        pg.check(&tx).await?;
        let principal = store::principal(&tx, stamp).await?;
        tx.commit().await.map_err(store::unavailable)?;
        Ok(principal)
    }

    fn identity(
        &self,
        path: &[String],
        resource: Resource,
    ) -> Result<Option<NamespaceIdentity>, Status> {
        match resource {
            Resource::Namespace => self.ownership.namespaces.get(path).copied(),
            Resource::Relation(kind) => self
                .ownership
                .relations
                .get(path)
                .filter(|(actual, _)| *actual == kind)
                .map(|(_, identity)| *identity),
        }
        .ok_or_else(denied)
    }

    pub(crate) fn allows_relation(
        &self,
        principal: &store::Principal,
        path: &[String],
        kind: RelationKind,
        privilege: Privilege,
    ) -> bool {
        path.split_last()
            .is_some_and(|(_, parent)| self.reachable(principal, parent))
            && self
                .identity(path, Resource::Relation(kind))
                .ok()
                .flatten()
                .is_some_and(|entry| {
                    principal.owns(entry.owner) || principal.has(entry.id, privilege)
                })
    }

    pub(crate) fn visible_namespaces(
        &self,
        principal: &store::Principal,
    ) -> std::collections::BTreeSet<Vec<String>> {
        self.ownership
            .namespaces
            .keys()
            .filter(|path| self.reachable(principal, path))
            .cloned()
            .chain(std::iter::once(vec![]))
            .collect()
    }

    pub(crate) fn readable_relations(
        &self,
        principal: &store::Principal,
    ) -> std::collections::BTreeSet<Vec<String>> {
        self.ownership
            .relations
            .iter()
            .filter(|(path, (kind, _))| {
                self.allows_relation(principal, path, *kind, Privilege::Select)
            })
            .map(|(path, _)| path.clone())
            .collect()
    }

    pub(crate) fn readable_relation_identities(
        &self,
        readable: &std::collections::BTreeSet<Vec<String>>,
    ) -> Vec<WarehouseReadRelation> {
        readable
            .iter()
            .filter_map(|path| match self.ownership.relations.get(path) {
                Some((kind, Some(identity))) => Some(WarehouseReadRelation {
                    path: path.clone(),
                    id: identity.id,
                    kind: *kind,
                }),
                _ => None,
            })
            .collect()
    }

    pub(crate) fn table_paths(
        &self,
        principal: &store::Principal,
        privilege: Privilege,
    ) -> std::collections::BTreeSet<Vec<String>> {
        self.ownership
            .relations
            .keys()
            .filter(|path| self.allows_relation(principal, path, RelationKind::Table, privilege))
            .cloned()
            .collect()
    }

    fn allows(&self, principal: &store::Principal, path: &[String], privilege: Privilege) -> bool {
        self.ownership
            .namespaces
            .get(path)
            .and_then(|entry| *entry)
            .is_some_and(|entry| principal.owns(entry.owner) || principal.has(entry.id, privilege))
    }

    fn reachable(&self, principal: &store::Principal, path: &[String]) -> bool {
        (1..=path.len()).all(|depth| self.allows(principal, &path[..depth], Privilege::Usage))
    }

    pub(crate) fn owner(
        &self,
        principal: &store::Principal,
        path: &[String],
        resource: Resource,
    ) -> Result<NamespaceIdentity, Status> {
        let (_, parent) = path.split_last().ok_or_else(denied)?;
        if !self.reachable(principal, parent) {
            return Err(denied());
        }
        self.identity(path, resource)?
            .filter(|entry| principal.owns(entry.owner))
            .ok_or_else(denied)
    }

    /// A missing-name receipt must not turn IF EXISTS into a probe for hidden siblings.
    /// Only a parent owner (or explicit root namespace creator) may record absence, and only
    /// when all immediate children are owned. Replay checks the original parent, not the name.
    pub(crate) fn missing_drop_parent(
        &self,
        access: &ScopedReadAccess,
        path: &[String],
        check_children: bool,
    ) -> Result<Option<uuid::Uuid>, Status> {
        let (_, parent) = path.split_last().ok_or_else(denied)?;
        let principal = &access.principal;
        let id = if parent.is_empty() {
            if !access.create_root_namespace {
                return Err(denied());
            }
            None
        } else {
            Some(self.owner(principal, parent, Resource::Namespace)?.id)
        };
        if check_children {
            let valid = |p: &Vec<String>, i: Option<NamespaceIdentity>| {
                p.split_last().is_none_or(|(_, prefix)| prefix != parent)
                    || i.is_some_and(|i| principal.owns(i.owner))
            };
            if !self.ownership.namespaces.iter().all(|(p, i)| valid(p, *i))
                || !self
                    .ownership
                    .relations
                    .iter()
                    .all(|(p, (_, i))| valid(p, *i))
            {
                return Err(denied());
            }
        }
        Ok(id)
    }

    pub(crate) fn require_table_owner(
        &self,
        principal: &store::Principal,
        path: &[String],
    ) -> Result<(), Status> {
        self.owner(principal, path, Resource::Relation(RelationKind::Table))?;
        Ok(())
    }

    /// A receipt is about the original object, not whatever now has its name.
    /// The original owning role (if any) and all ancestor rights must still hold.
    pub(crate) fn authorize_owned_replay(
        &self,
        principal: &store::Principal,
        path: &[String],
        original: NamespaceIdentity,
    ) -> Result<(), Status> {
        let (_, parent) = path.split_last().ok_or_else(denied)?;
        if !principal.owns(original.owner) || !self.reachable(principal, parent) {
            return Err(denied());
        }
        Ok(())
    }

    pub(crate) fn reject_owning(&self, owner: NamespaceOwner) -> Result<(), Status> {
        let mut paths = self
            .ownership
            .namespaces
            .iter()
            .chain(
                self.ownership
                    .relations
                    .iter()
                    .map(|(path, (_, entry))| (path, entry)),
            )
            .filter_map(|(path, entry)| {
                entry
                    .filter(|entry| entry.owner == owner)
                    .map(|_| lance::quoted_path(path))
            });
        let first: Vec<_> = paths.by_ref().take(10).collect();
        let extra = paths.count();
        if first.is_empty() {
            return Ok(());
        }
        let suffix = if extra == 0 {
            String::new()
        } else {
            format!(" and {extra} more")
        };
        Err(Status::failed_precondition(format!(
            "Transfer resource ownership first: {}{suffix}",
            first.join(", ")
        )))
    }

    pub(crate) fn bind_catalog(
        &self,
        principal: &store::Principal,
        change: CatalogChange,
    ) -> Result<CatalogChange, Status> {
        let owner = NamespaceOwner::User(principal.ownership_subject);
        let change = match change {
            CatalogChange::CreateNamespace {
                path,
                if_not_exists,
                database: false,
            } => self.namespace_creation(principal, path, if_not_exists, false)?,
            CatalogChange::CreateTable {
                path,
                if_not_exists,
            } => {
                self.may_create(principal, &path)?;
                if if_not_exists
                    && (self.ownership.relations.contains_key(&path)
                        || self.ownership.namespaces.contains_key(&path))
                {
                    self.owner(principal, &path, Resource::Relation(RelationKind::Table))?;
                }
                CatalogChange::CreateOwnedTable {
                    path,
                    if_not_exists,
                    identity: NamespaceIdentity::new(owner),
                }
            }
            CatalogChange::CreateView {
                path,
                mut definition,
            } => {
                self.may_create_view(principal, &path, &definition)?;
                definition.identity = Some(NamespaceIdentity::new(owner));
                CatalogChange::CreateView { path, definition }
            }
            CatalogChange::DropTable { ref path, .. }
            | CatalogChange::DropView { ref path, .. } => {
                let kind = if matches!(change, CatalogChange::DropTable { .. }) {
                    RelationKind::Table
                } else {
                    RelationKind::View
                };
                self.owner(principal, path, Resource::Relation(kind))?;
                change
            }
            CatalogChange::DropNamespace {
                ref path,
                if_exists,
                database: false,
            } => {
                let (_, parent) = path.split_last().ok_or_else(denied)?;
                if !self.reachable(principal, parent) {
                    return Err(denied());
                }
                // A conditional drop is not a way to discover a namespace
                // the caller cannot reach. Only admins may no-op at an absent path.
                if !if_exists || !principal.admin || self.ownership.namespaces.contains_key(path) {
                    self.owner(principal, path, Resource::Namespace)?;
                }
                change
            }
            _ => return Err(super::unavailable()),
        };
        Ok(change)
    }

    pub(crate) fn may_create_view(
        &self,
        principal: &store::Principal,
        path: &[String],
        definition: &lance::ViewDefinition,
    ) -> Result<(), Status> {
        self.may_create(principal, path)?;
        if !definition
            .dependencies
            .iter()
            .all(|dep| self.allows_relation(principal, dep, RelationKind::Table, Privilege::Select))
        {
            return Err(denied());
        }
        Ok(())
    }

    pub(crate) fn bind_scoped_namespace_creation(
        &self,
        access: &ScopedReadAccess,
        path: Vec<String>,
        if_not_exists: bool,
    ) -> Result<CatalogChange, Status> {
        self.namespace_creation(
            &access.principal,
            path,
            if_not_exists,
            access.create_root_namespace,
        )
    }

    fn namespace_creation(
        &self,
        principal: &store::Principal,
        path: Vec<String>,
        if_not_exists: bool,
        allow_root: bool,
    ) -> Result<CatalogChange, Status> {
        if !(path.len() == 1 && allow_root) {
            self.may_create(principal, &path)?;
        }
        if if_not_exists && self.ownership.namespaces.contains_key(&path) {
            self.owner(principal, &path, Resource::Namespace)?;
        }
        Ok(CatalogChange::CreateOwnedNamespace {
            path,
            if_not_exists,
            identity: NamespaceIdentity::new(NamespaceOwner::User(principal.ownership_subject)),
        })
    }

    pub(crate) fn may_create(
        &self,
        principal: &store::Principal,
        path: &[String],
    ) -> Result<(), Status> {
        let (_, parent) = path.split_last().ok_or_else(denied)?;
        if (parent.is_empty() && principal.admin)
            || (!parent.is_empty()
                && self.reachable(principal, parent)
                && self.allows(principal, parent, Privilege::Create))
        {
            Ok(())
        } else {
            Err(denied())
        }
    }

    pub(crate) async fn transfer(
        &self,
        pg: &Postgres,
        stamp: AccountStamp,
        resource: Resource,
        path: Vec<String>,
        target: Grantee,
    ) -> Result<CatalogChange, Status> {
        let mut client = pg.client.lock().await;
        let tx = client.transaction().await.map_err(store::unavailable)?;
        pg.check(&tx).await?;
        let principal = store::principal(&tx, stamp).await?;
        let current = if principal.admin {
            self.identity(&path, resource)?
        } else {
            Some(self.owner(&principal, &path, resource)?)
        };
        let owner = store::target(&tx, &target).await?;
        if !principal.admin
            && !matches!(owner, NamespaceOwner::Role(id) if principal.roles.contains(&id))
        {
            return Err(Status::permission_denied(
                "Owners may transfer only to a role they belong to",
            ));
        }
        let identity = current.map_or_else(
            || NamespaceIdentity::new(owner),
            |old| NamespaceIdentity { owner, ..old },
        );
        tx.commit().await.map_err(store::unavailable)?;
        Ok(match resource {
            Resource::Namespace => CatalogChange::SetNamespaceOwner {
                path,
                expected: current,
                identity,
            },
            Resource::Relation(kind) => CatalogChange::SetRelationOwner {
                path,
                kind,
                expected: current,
                identity,
            },
        })
    }

    pub(crate) async fn change_grants(
        &self,
        pg: &Postgres,
        stamp: AccountStamp,
        grant: bool,
        (resource, path): (Resource, &[String]),
        grantee: &Grantee,
        privileges: &[Privilege],
    ) -> Result<i64, Status> {
        let mut client = pg.client.lock().await;
        let tx = client.transaction().await.map_err(store::unavailable)?;
        pg.check(&tx).await?;
        let principal = store::principal(&tx, stamp).await?;
        let scope = self.owner(&principal, path, resource)?.id;
        let grantee = store::target(&tx, grantee).await?;
        let changed = store::grants(&tx, grant, resource, scope, grantee, privileges).await?;
        tx.commit().await.map_err(store::unavailable)?;
        Ok(changed)
    }
}

pub(crate) async fn role_change(
    pg: &Postgres,
    stamp: AccountStamp,
    change: &RoleChange,
    access: Option<&Access>,
) -> Result<i64, Status> {
    let mut client = pg.client.lock().await;
    let tx = client.transaction().await.map_err(store::unavailable)?;
    pg.check(&tx).await?;
    if !store::principal(&tx, stamp).await?.admin {
        return Err(denied());
    }
    let changed = store::roles(&tx, change, |owner| {
        access
            .ok_or_else(|| Status::internal("Missing ownership snapshot"))?
            .reject_owning(owner)
    })
    .await?;
    tx.commit().await.map_err(store::unavailable)?;
    Ok(changed)
}

pub(crate) async fn drop_user(
    access: &Access,
    pg: &Postgres,
    stamp: AccountStamp,
    name: &str,
    if_exists: bool,
) -> Result<i64, Status> {
    let mut client = pg.client.lock().await;
    let tx = client.transaction().await.map_err(store::unavailable)?;
    pg.check(&tx).await?;
    if !store::principal(&tx, stamp).await?.admin {
        return Err(denied());
    }
    let changed = match store::target(&tx, &Grantee::User(name.into())).await {
        Ok(owner) => {
            access.reject_owning(owner)?;
            crate::auth::accounts::drop_member(&tx, name, if_exists).await?
        }
        Err(error) if if_exists && error.code() == tonic::Code::NotFound => 0,
        Err(error) => return Err(error),
    };
    tx.commit().await.map_err(store::unavailable)?;
    Ok(changed)
}
