use crate::{cache, configured_profile, error, openai, provider::EmbeddingProfile};
use datafusion::common::Result;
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
