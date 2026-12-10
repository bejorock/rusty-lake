use std::sync::Arc;

use tonic::Status;

use super::SqlService;
use crate::{
    auth::Caller, authorization::warehouse_sql::WarehouseAccessUpdate, WarehouseAccessContext,
};

impl SqlService {
    pub(super) async fn update_warehouse_access(
        &self,
        caller: Caller,
        command: WarehouseAccessUpdate,
        request_id: Option<&str>,
    ) -> Result<i64, Status> {
        if request_id.is_some() {
            return Err(Status::invalid_argument(
                "Warehouse role and grant commands do not accept data write request IDs",
            ));
        }
        let unavailable = || Status::unavailable("Warehouse access administration unavailable");
        let handler = self
            .warehouse_access_admin
            .as_ref()
            .ok_or_else(unavailable)?;
        let initial = Self::warehouse_reader(&caller)?;
        let auth = self.auth.as_ref().ok_or_else(unavailable)?;
        let session = caller.session.ok_or_else(unavailable)?;
        tokio::time::timeout(self.app.execution_timeout, async {
            // Prevent native catalog mutations while binding grants to ownership.
            // Without a journal this frontend cannot mutate the warehouse catalog.
            let _gate = if let Some(write) = &initial.write_state {
                Some(write.namespace_gate.read().await)
            } else {
                None
            };
            let current = auth.recheck_session(session).await?;
            let reader = Self::warehouse_reader(&current)?;
            if !Arc::ptr_eq(&reader.catalog, &initial.catalog) || reader.id != initial.id {
                return Err(Status::permission_denied("Warehouse binding changed"));
            }
            let snapshot = reader.catalog.scoped_snapshot().await.map_err(|_| {
                Status::unavailable("Cannot verify warehouse ownership for access administration")
            })?;
            let context = WarehouseAccessContext::new(
                reader.id.clone(),
                &reader.access,
                snapshot.ownership(),
            );
            match command {
                WarehouseAccessUpdate::RoleOrRead(command) => {
                    handler.apply(context, command).await?
                }
                WarehouseAccessUpdate::InsertGrant(grant) => {
                    handler.apply_insert_grant(context, grant).await?
                }
                WarehouseAccessUpdate::DeleteGrant(grant) => {
                    handler.apply_delete_grant(context, grant).await?
                }
                WarehouseAccessUpdate::StorageReadGrant(grant) => {
                    handler.apply_storage_read_grant(context, grant).await?
                }
            }
            Ok(0) // Registry administration does not return a data row count.
        })
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse access administration timed out"))?
    }
}
