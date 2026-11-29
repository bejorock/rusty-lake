//! Optional restrictions on the built-in warehouse's Flight SQL read scope.
use std::collections::BTreeSet;

use uuid::Uuid;

pub use lance::RelationKind as WarehouseRelationKind;

/// A warehouse table or view already readable under rusty-lake grants.
/// Paths are canonical, unquoted components; the ID changes on replacement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WarehouseReadRelation {
    pub id: Uuid,
    pub path: Vec<String>,
    pub kind: WarehouseRelationKind,
}

/// Further restrict a managed account's built-in warehouse reads. Return only
/// IDs to deny. IDs outside `readable` cannot change access, and returning an
/// error denies admission. Called again when using prepared queries and issued
/// tickets, and at execution of an INSERT with a query source. Implement a
/// current, consistent decision for each whole batch.
///
/// The policy does not authorize write destinations, other write operations,
/// or external extension sources. It does not cancel already admitted work.
/// Implementations are trusted frontend code and must not call back into the
/// server to make a decision.
#[tonic::async_trait]
pub trait WarehouseReadPolicy: Send + Sync + 'static {
    async fn denied_relations(
        &self,
        account_id: Uuid,
        readable: &[WarehouseReadRelation],
    ) -> anyhow::Result<BTreeSet<Uuid>>;
}
