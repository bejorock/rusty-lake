//! Downstream authentication is a login-time decision, not a warehouse grant.
use uuid::Uuid;

/// Verify credentials from a standard Flight Basic handshake and return the
/// UUID of an explicitly linked rusty-lake managed account. `None` means that
/// the credentials or link were rejected; errors mean the provider is unavailable.
///
/// Implementations are trusted server code. Bind an upstream identity to a
/// stable, pre-provisioned account, not to a caller-supplied name or an unverified
/// email claim. Never log or retain the supplied credential. This hook does not
/// provision accounts, assign roles, or expose an upstream token to the client.
#[tonic::async_trait]
pub trait IdentityProvider: Send + Sync + 'static {
    async fn authenticate(&self, login: &str, credential: &str) -> anyhow::Result<Option<Uuid>>;
}
