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
            account: None,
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
