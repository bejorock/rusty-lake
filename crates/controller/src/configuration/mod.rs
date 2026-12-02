//! Frontend configuration: environment and runtime state shared by requests.
pub(crate) mod app;
pub(crate) mod environment;
pub(crate) mod postgres;

pub(crate) use app::{read_query, read_statement, App, FixedWarehouse};
