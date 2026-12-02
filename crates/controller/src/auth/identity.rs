//! Downstream authentication is a login-time decision, not a warehouse grant.
use uuid::Uuid;

/// Verify credentials from a standard Flight Basic handshake and return a
/// stable, verified account UUID. `None` rejects login; errors mean the provider
/// is unavailable. Fixed-warehouse startup also requires a linked, enabled local
/// managed account. Scoped startup uses the returned UUID directly and checks
/// warehouse access separately.
///
/// Implementations are trusted server code. Bind an upstream identity to a
/// stable, pre-provisioned account, not to a caller-supplied name or an unverified
/// email claim. Never log or retain the supplied credential. This hook does not
/// provision accounts, assign roles, or expose an upstream token to the client.
#[tonic::async_trait]
pub trait IdentityProvider: Send + Sync + 'static {
    async fn authenticate(&self, login: &str, credential: &str) -> anyhow::Result<Option<Uuid>>;
}
