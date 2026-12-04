use super::*;

#[tokio::test]
async fn expired_sessions_do_not_authenticate() {
    let token = "x".repeat(43);
    let key = Sha256::digest(token.as_bytes()).into();
    let auth = Auth::new(
        Users::File(HashMap::new()),
        SessionLimits {
            ttl: Duration::from_secs(900),
            max_sessions: 2,
            max_password_checks: 2,
        },
    )
    .unwrap();
    auth.sessions.lock().unwrap().insert(
        key,
        Session {
            principal: "alice".into(),
            credential: SessionCredential::Unversioned,
            scope: SessionScope::Fixed,
            expires: Instant::now(),
        },
    );
    assert_eq!(
        auth.authenticate(&token).await.err().unwrap().code(),
        tonic::Code::Unauthenticated
    );
    auth.sessions.lock().unwrap().get_mut(&key).unwrap().expires = Instant::now() + auth.limits.ttl;
    assert_eq!(
        auth.authenticate(&token)
            .await
            .unwrap()
            .principal
            .as_deref(),
        Some("alice")
    );
    auth.close(&key).unwrap();
    assert_eq!(
        auth.authenticate(&token).await.err().unwrap().code(),
        tonic::Code::Unauthenticated
    );
}

struct CurrentIdentity(VerifiedIdentity);

#[tonic::async_trait]
impl VersionedIdentityProvider for CurrentIdentity {
    async fn authenticate(&self, _: &str, _: &str) -> anyhow::Result<Option<VerifiedIdentity>> {
        Ok(Some(self.0))
    }

    async fn is_current(&self, stamp: VerifiedIdentity) -> anyhow::Result<bool> {
        Ok(stamp == self.0)
    }
}

#[tokio::test]
async fn versioned_login_at_capacity_reclaims_only_older_sessions_for_that_principal() {
    fn identity(principal: u128, revision: u64) -> VerifiedIdentity {
        VerifiedIdentity {
            principal_id: uuid::Uuid::from_u128(principal),
            credential_revision: std::num::NonZeroU64::new(revision).unwrap(),
        }
    }
    let current = identity(1, 2);
    let auth = Auth::new(
        Users::ScopedIdentity {
            provider: ScopedIdentityProvider::Versioned(Arc::new(CurrentIdentity(current))),
            catalog_free: None,
        },
        SessionLimits {
            ttl: Duration::from_secs(900),
            max_sessions: 4,
            max_password_checks: 2,
        },
    )
    .unwrap();
    for (key, stamp) in [
        ([1; 32], identity(1, 1)),
        ([2; 32], current),
        ([3; 32], identity(1, 3)),
        ([4; 32], identity(2, 1)),
    ] {
        auth.sessions.lock().unwrap().insert(
            key,
            Session {
                principal: identity_principal(stamp.principal_id),
                credential: SessionCredential::Versioned(stamp),
                scope: SessionScope::CatalogFree(stamp.principal_id),
                expires: Instant::now() + auth.limits.ttl,
            },
        );
    }
    let login = |stamp: VerifiedIdentity| {
        auth.finish_login(
            identity_principal(stamp.principal_id),
            SessionCredential::Versioned(stamp),
            SessionScope::CatalogFree(stamp.principal_id),
        )
    };
    assert_eq!(
        login(identity(1, 4)).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(auth.sessions.lock().unwrap().len(), 4);
    assert!(auth.live_session(&[1; 32]).is_ok());

    login(current).await.unwrap();
    assert_eq!(auth.sessions.lock().unwrap().len(), 4);
    assert!(auth.live_session(&[1; 32]).is_err());
    for key in [2, 3, 4] {
        assert!(auth.live_session(&[key; 32]).is_ok());
    }
    assert_eq!(
        login(current).await.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
}
