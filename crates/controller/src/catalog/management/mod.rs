//! Standard Flight SQL update/ingest semantics, backed by the Lance namespace.
//!
//! `ddl` validates schema-only statements and maps them to manifest
//! transactions, `ingest` spools Flight uploads, and `mutation` only plans DML.
mod ddl;
mod ingest;
mod mutation;
mod namespace;

#[cfg(test)]
pub(crate) use ddl::update;
pub(crate) use ddl::{
    catalog_change, catalog_change_in, create_view_statement, ddl_plan, drop_relation_statement,
    is_catalog_ddl, is_create_table, scoped_create_table, target, write_options,
};
pub(crate) use ingest::decode_ingest;
#[cfg(test)]
pub(crate) use ingest::ingest;
pub(crate) use mutation::{
    has_insert_query_source, insert_target, mutation_plan, mutation_statement,
    plan_insert_with_hidden_target, plan_mutation, scoped_delete_statement,
    scoped_insert_statement, ScopedDelete, ScopedInsertSource,
};
pub(crate) use namespace::{
    is_namespace_ddl, parse as namespace_change, plain_drop_path as drop_namespace_path,
};

use tonic::Status;

pub(super) fn invalid(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(e.to_string())
}
pub(super) fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}
fn unsupported() -> Status {
    Status::unimplemented("Only schema-only CREATE TABLE, single-table DROP TABLE, CREATE SCHEMA and restrictive DROP SCHEMA are supported; no defaults, constraints, CTAS, replacement or temporary tables")
}
