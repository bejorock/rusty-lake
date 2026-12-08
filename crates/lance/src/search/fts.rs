//! Table-wide native Lance search and index operations. One Ballista partition
//! deliberately leaves corpus statistics and ranking to Lance itself.
#[cfg(test)]
#[path = "index_recovery_tests.rs"]
mod index_recovery_tests;

mod compaction;
mod descriptor;
mod execution;
mod functions;
mod index;
pub(crate) mod scoped_drop;
mod scoped_index;
pub(crate) mod scoped_maintenance;
pub(crate) mod scoped_optimize;
mod scoped_vector_admin;
mod scoped_vector_indexes;
pub use scoped_maintenance::{MaintenanceKind, TableMaintenance};
mod sorted;

use crate::{external, invalid, storage_options, LanceTable, Snapshot};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::arrow::{
    array::{StringArray, UInt64Array},
    record_batch::RecordBatch,
};
use datafusion::{
    catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider},
    common::{Result, ScalarValue},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, TableType},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    },
    prelude::SessionContext,
};
pub use descriptor::FtsTable;
pub(crate) use descriptor::Operation;
pub(crate) use execution::FtsExec;
pub use functions::{register_fts, register_fts_search, register_scoped_fts_indexes};
use lance_index::{
    optimize::OptimizeOptions,
    scalar::{inverted::query::MatchQuery, FullTextSearchQuery, InvertedIndexParams},
    IndexType,
};
use lance_sdk::{dataset::builder::DatasetBuilder, index::DatasetIndexExt};
pub(crate) use scoped_index::require_new_index;
pub use scoped_vector_indexes::register_scoped_vector_indexes;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
    sync::Arc,
};
