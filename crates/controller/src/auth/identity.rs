//! Downstream credential verification is separate from warehouse authorization.
use std::num::NonZeroU64;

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

/// The exact credential revision that authenticated a stable principal.
/// A scoped frontend keeps this non-secret stamp in its server-side session.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct VerifiedIdentity {
    pub principal_id: Uuid,
    pub credential_revision: NonZeroU64,
}

/// Optional delegated identity for scoped sessions that must stop working when
/// an upstream credential changes. Neither method grants warehouse or
/// catalog-free access. As with [`IdentityProvider`], the host is trusted and
/// must not log or retain the supplied credential.
#[tonic::async_trait]
pub trait VersionedIdentityProvider: Send + Sync + 'static {
    /// Return the revision from the same credential record that was verified,
    /// not one fetched after verifying it. Keep the UUID stable and increase
    /// the revision on credential changes; never reuse or roll back revisions
    /// for a principal. `None` rejects login.
    async fn authenticate(
        &self,
        login: &str,
        credential: &str,
    ) -> anyhow::Result<Option<VerifiedIdentity>>;

    /// Check this exact stamp against current, authoritative state before token
    /// issuance and admission to each authenticated RPC. Return `false` if it
    /// has been superseded or revoked, not a replacement stamp. Either hook's
    /// error or timeout is an outage; the frontend does not fall back.
    async fn is_current(&self, identity: VerifiedIdentity) -> anyhow::Result<bool>;
}
