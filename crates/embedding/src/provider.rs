//! Provider-neutral contract. Adapters never receive cache credentials or SQL.
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmbeddingProfile {
    pub provider: String,
    pub model: String,
    pub dimensions: usize,
    pub version: String,
    pub mode: String,
    pub scope: String,
}

impl EmbeddingProfile {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=4096).contains(&self.dimensions),
            "embedding dimensions must be 1..4096"
        );
        for value in [
            &self.provider,
            &self.model,
            &self.version,
            &self.mode,
            &self.scope,
        ] {
            anyhow::ensure!(
                !value.is_empty()
                    && value.len() <= 128
                    && value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_./:".contains(&b)),
                "invalid embedding profile component"
            );
        }
        Ok(())
    }
}

#[async_trait]
pub trait EmbeddingProvider: Send + Sync {
    /// Exactly one finite Float32 vector per input, preserving order.
    async fn embed_batch(
        &self,
        profile: &EmbeddingProfile,
        inputs: &[String],
    ) -> anyhow::Result<Vec<Vec<f32>>>;
}

pub fn validate_vectors(
    profile: &EmbeddingProfile,
    count: usize,
    vectors: &[Vec<f32>],
) -> anyhow::Result<()> {
    anyhow::ensure!(vectors.len() == count, "embedding response count mismatch");
    anyhow::ensure!(
        vectors
            .iter()
            .all(|v| v.len() == profile.dimensions && v.iter().all(|x| x.is_finite())),
        "invalid embedding vector dimensions or non-finite value"
    );
    Ok(())
}
