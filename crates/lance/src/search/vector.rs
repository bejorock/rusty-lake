//! Native vector relations and legacy exact/IVF top-k sources over pinned snapshots.
//! New exact relations stream all scored vectors; SQL owns filtering and limits.
//! Legacy sources retain their explicit internal top-k boundary.
#[cfg(test)]
#[path = "vector_inline_tests.rs"]
mod inline_tests;

mod arguments;
mod descriptor;
mod execution;
mod function;

use crate::{external, invalid, storage_options, LanceTable, Snapshot};
use arguments::parse_filter;
pub(crate) use arguments::{query_vector, text, validate_filter};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::{Array, Float32Array},
        record_batch::RecordBatch,
    },
    catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider},
    common::{
        tree_node::{TreeNode, TreeNodeRecursion},
        DFSchema, ExprSchema, Result, ScalarValue, TableReference,
    },
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, ExprSchemable, TableType},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    },
    prelude::SessionContext,
};
use descriptor::QueryEmbedding;
pub use descriptor::VectorTable;
pub(crate) use execution::VectorExec;
pub use function::register_vector;
use lance_sdk::dataset::builder::DatasetBuilder;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, fmt, sync::Arc};
