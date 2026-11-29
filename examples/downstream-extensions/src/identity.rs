//! Fixture only: do not use these fixed synthetic credentials in production.
use controller::IdentityProvider;
use std::path::Path;
use uuid::Uuid;

pub struct FixtureIdentity {
    admin: Uuid,
    reader: Uuid,
}

impl FixtureIdentity {
    pub fn load(root: &Path) -> anyhow::Result<Self> {
        Ok(Self {
            admin: std::fs::read_to_string(root.join("identity-admin"))?
                .trim()
                .parse()?,
            reader: std::fs::read_to_string(root.join("identity-reader"))?
                .trim()
                .parse()?,
        })
    }
}

#[async_trait::async_trait]
impl IdentityProvider for FixtureIdentity {
    async fn authenticate(&self, login: &str, credential: &str) -> anyhow::Result<Option<Uuid>> {
        Ok(match (login, credential) {
            ("directory-admin", "fixture-directory-admin") => Some(self.admin),
            ("directory-reader", "fixture-directory-reader") => Some(self.reader),
            ("unlinked", "fixture-unlinked") => Some(Uuid::nil()),
            ("unavailable", "fixture-unavailable") => anyhow::bail!("fixture internal diagnostic"),
            ("timeout", "fixture-timeout") => std::future::pending().await,
            _ => None,
        })
    }
}
