//! Trusted operator actions. A Flight login does not grant access to this API.
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::auth::{accounts::Accounts, password};

pub use crate::auth::{accounts::AccountSummary, MAX_PASSWORD};

/// An account-management action performed with PostgreSQL operator access.
pub enum UserAction<'a> {
    Create {
        username: &'a str,
        password: &'a [u8],
        bootstrap: bool,
    },
    List,
    GrantAdmin {
        username: &'a str,
    },
    SetEnabled {
        username: &'a str,
        enabled: bool,
    },
    ResetPassword {
        username: &'a str,
        password: &'a [u8],
    },
}

/// Result of an operator action, without any password or verifier material.
pub enum UserResult {
    Created(Uuid),
    Listed(Vec<AccountSummary>),
    Changed,
}

/// Encode an operator-supplied password for the private verifier file.
pub fn password_verifier(password_bytes: &[u8]) -> anyhow::Result<String> {
    password::validate_operator_password(password_bytes)?;
    Ok(password::Verifier::derive(password_bytes)?.encode())
}

/// Use the configured PostgreSQL operator credentials to manage accounts.
/// This does not start a Flight listener or acquire a warehouse owner lock.
pub async fn manage_users(database: &str, action: UserAction<'_>) -> anyhow::Result<UserResult> {
    let (username, secret) = match &action {
        UserAction::Create {
            username, password, ..
        }
        | UserAction::ResetPassword { username, password } => (Some(*username), Some(*password)),
        UserAction::GrantAdmin { username } | UserAction::SetEnabled { username, .. } => {
            (Some(*username), None)
        }
        UserAction::List => (None, None),
    };
    if let Some(username) = username {
        anyhow::ensure!(
            password::valid_username(username),
            "Username must be 1–64 ASCII letters, digits, underscores, dots, or hyphens"
        );
    }
    let verifier = if let Some(secret) = secret {
        password::validate_operator_password(secret)?;
        let secret = Zeroizing::new(secret.to_vec());
        Some(tokio::task::spawn_blocking(move || password::Verifier::derive(&secret)).await??)
    } else {
        None
    };
    let mut accounts = Accounts::open(database).await?;
    Ok(match action {
        UserAction::Create {
            username,
            bootstrap,
            ..
        } => UserResult::Created(
            accounts
                .create(username, &verifier.expect("password action"), bootstrap)
                .await?,
        ),
        UserAction::List => UserResult::Listed(accounts.list().await?),
        UserAction::GrantAdmin { username } => {
            accounts.grant_admin(username).await?;
            UserResult::Changed
        }
        UserAction::SetEnabled { username, enabled } => {
            accounts.set_enabled(username, enabled).await?;
            UserResult::Changed
        }
        UserAction::ResetPassword { username, .. } => {
            accounts
                .reset(username, &verifier.expect("password action"))
                .await?;
            UserResult::Changed
        }
    })
}
