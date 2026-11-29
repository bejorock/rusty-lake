//! A policy cannot be installed on a server that would bypass it.
use std::collections::BTreeSet;

use controller::{
    FrontendConfig, FrontendServer, QueryExtensions, WarehouseReadPolicy, WarehouseReadRelation,
};
use uuid::Uuid;

struct DenyAll;

#[tonic::async_trait]
impl WarehouseReadPolicy for DenyAll {
    async fn denied_relations(
        &self,
        _: Uuid,
        readable: &[WarehouseReadRelation],
    ) -> anyhow::Result<BTreeSet<Uuid>> {
        Ok(readable.iter().map(|relation| relation.id).collect())
    }
}

#[tokio::test]
async fn warehouse_read_policy_requires_protected_authorization() {
    let config = FrontendConfig::new("unsupported://must-not-open");
    let extensions = QueryExtensions::new().with_warehouse_read_policy(DenyAll);
    let error = FrontendServer::start_with_extensions(config, extensions)
        .await
        .err()
        .expect("policy without authorization must fail before startup");
    assert_eq!(
        error.to_string(),
        "Warehouse read policies require protected warehouse authorization"
    );
}
