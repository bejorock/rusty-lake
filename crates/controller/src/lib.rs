//! Reusable rusty-lake Flight SQL frontend over Ballista and a Lance catalog.
//!
//! Embed [`FrontendServer`] to serve one fixed warehouse without using the OSS
//! command-line entry point. Tenant routing and per-job storage credentials are
//! not part of this API.

mod auth;
mod authorization;
mod catalog;
mod cleanup;
mod configuration;
mod control;
mod extensions;
mod flight;
pub mod maintenance;
mod server;
#[cfg(test)]
mod tests;
pub mod users;

pub use auth::IdentityProvider;
pub use authorization::{WarehouseReadPolicy, WarehouseReadRelation, WarehouseRelationKind};
pub use configuration::environment::load as load_environment;
pub use extensions::{
    CatalogSnapshot, ExtensionCaller, QueryExtensions, SourceSnapshot, TableFunctionSnapshot,
};
pub use server::{FrontendAuth, FrontendConfig, FrontendServer, FrontendTls};
