use std::sync::Arc;

use crate::{invalid, storage_options};
use datafusion::common::Result;
use lance_sdk::{
    dataset::WriteParams,
    io::{ObjectStoreParams, StorageOptionsAccessor},
};

/// Writer limits are independent of query execution partition counts.
#[derive(Clone, Copy, Debug, Default, serde::Deserialize)]
pub struct WriteOptions {
    pub max_rows_per_file: Option<usize>,
    pub max_bytes_per_file: Option<usize>,
}
impl WriteOptions {
    pub(crate) fn params(self) -> Result<WriteParams> {
        let mut params = WriteParams::default();
        if let Some(rows) = self.max_rows_per_file {
            if rows == 0 {
                return Err(invalid("max_rows_per_file must be positive"));
            }
            params.max_rows_per_file = rows;
            params.max_rows_per_group = params.max_rows_per_group.min(rows);
        }
        if let Some(bytes) = self.max_bytes_per_file {
            if bytes == 0 {
                return Err(invalid("max_bytes_per_file must be positive"));
            }
            params.max_bytes_per_file = bytes;
        }
        params.store_params = Some(ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                storage_options(),
            ))),
            ..Default::default()
        });
        Ok(params)
    }
}
