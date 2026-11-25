use crate::provider::EmbeddingProfile;
use std::sync::OnceLock;
fn load() -> anyhow::Result<()> {
    static LOADED: OnceLock<bool> = OnceLock::new();
    anyhow::ensure!(
        *LOADED.get_or_init(|| match dotenvy::dotenv() {
            Ok(_) => true,
            Err(e) => e.not_found(),
        }),
        "could not load embedding .env"
    );
    Ok(())
}
fn setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}
pub fn configured_profile() -> anyhow::Result<EmbeddingProfile> {
    load()?;
    let profile = EmbeddingProfile {
        provider: setting("EMBEDDING_PROVIDER", "openai"),
        model: setting("EMBEDDING_MODEL", "text-embedding-3-small"),
        dimensions: setting("EMBEDDING_DIMENSIONS", "1536").parse()?,
        version: setting("EMBEDDING_PROFILE_VERSION", "1"),
        mode: setting("EMBEDDING_MODE", "document"),
        scope: setting("EMBEDDING_CACHE_SCOPE", "development"),
    };
    profile.validate()?;
    Ok(profile)
}
