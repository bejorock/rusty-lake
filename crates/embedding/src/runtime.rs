use crate::{
    cache, configured_profile, error, openai,
    provider::{EmbeddingProfile, EmbeddingProvider},
};
use async_trait::async_trait;
use datafusion::common::Result;
use std::{fmt, sync::Arc, time::Duration};
use tokio::sync::Semaphore;

/// Worker-local binding for one explicitly configured downstream profile.
/// Nothing in this binding is serialized into a query plan.
#[derive(Clone)]
pub struct EmbeddingRuntime {
    profile: EmbeddingProfile,
    provider: Arc<LimitedProvider>,
}

struct LimitedProvider {
    provider: Box<dyn EmbeddingProvider>,
    requests: Semaphore,
}

impl fmt::Debug for EmbeddingRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EmbeddingRuntime").finish_non_exhaustive()
    }
}

impl EmbeddingRuntime {
    pub fn new(
        profile: EmbeddingProfile,
        provider: impl EmbeddingProvider + 'static,
    ) -> anyhow::Result<Self> {
        profile.validate()?;
        anyhow::ensure!(
            profile.provider != "openai",
            "Downstream embedding profiles must use a distinct provider ID"
        );
        Ok(Self {
            profile,
            provider: Arc::new(LimitedProvider {
                provider: Box::new(provider),
                requests: Semaphore::new(2),
            }),
        })
    }

    pub async fn embed(
        &self,
        profile: &EmbeddingProfile,
        inputs: &[String],
    ) -> Result<Vec<Vec<f32>>> {
        if &self.profile != profile {
            return Err(error(
                "executor embedding profile differs from planned profile",
            ));
        }
        cached_embed(profile, inputs, self.provider.as_ref()).await
    }
}

#[async_trait]
impl EmbeddingProvider for LimitedProvider {
    async fn embed_batch(
        &self,
        profile: &EmbeddingProfile,
        inputs: &[String],
    ) -> anyhow::Result<Vec<Vec<f32>>> {
        tokio::time::timeout(Duration::from_secs(30), async {
            let _permit = self.requests.acquire().await?;
            self.provider.embed_batch(profile, inputs).await
        })
        .await
        .map_err(|_| anyhow::anyhow!("embedding provider timed out"))?
    }
}
pub fn validate_text(text: &str) -> Result<()> {
    if text.trim().is_empty() || text.len() > 4096 {
        return Err(error(
            "embed text must be nonempty and at most 4096 UTF8 bytes",
        ));
    }
    Ok(())
}

/// Execution-only entry point shared by batched SQL embedding and inline search.
/// Never call this from planning or codec methods.
pub async fn embed_texts(profile: &EmbeddingProfile, inputs: &[String]) -> Result<Vec<Vec<f32>>> {
    let local = configured_profile().map_err(|_| error("invalid executor embedding profile"))?;
    if &local != profile {
        return Err(error(
            "executor embedding profile differs from planned profile",
        ));
    }
    if profile.provider != "openai" {
        return Err(error(
            "executor has no runtime for the planned embedding provider",
        ));
    }
    for text in inputs {
        validate_text(text)?;
    }
    if inputs.is_empty() {
        return Ok(vec![]);
    }
    let provider = openai::OpenAi::from_env()
        .map_err(|_| error("embedding provider credentials are missing or invalid"))?;
    cache::embed(profile, inputs, &provider)
        .await
        .map_err(|e| error(e.to_string()))
}

async fn cached_embed(
    profile: &EmbeddingProfile,
    inputs: &[String],
    provider: &dyn EmbeddingProvider,
) -> Result<Vec<Vec<f32>>> {
    for text in inputs {
        validate_text(text)?;
    }
    cache::embed(profile, inputs, provider)
        .await
        .map_err(|e| error(e.to_string()))
}
