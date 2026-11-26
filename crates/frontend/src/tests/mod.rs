//! Frontend test suites; each file owns one subsystem's invariants.
mod cleanup_tests;
mod database_tests;
pub(crate) mod flight_tests;
mod fts_tests;
mod journal_tests;
mod management_tests;
mod namespace_tests;
mod postgres_extra_tests;
mod postgres_tests;
mod root_namespace_tests;
mod views_tests;
