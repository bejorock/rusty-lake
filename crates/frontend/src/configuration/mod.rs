//! Frontend configuration: process environment, CLI arguments and the runtime
//! state shared by every served request.
pub(crate) mod app;
pub(crate) mod environment;

pub(crate) use app::{read_query, App, Args};
