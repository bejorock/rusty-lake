//! Deterministic fixture, deliberately local and free of network calls.
use query_runtime::{EmbeddingProfile, EmbeddingProvider, EmbeddingRuntime};

pub fn profile() -> EmbeddingProfile {
    EmbeddingProfile {
        provider: "demo_local".into(),
        model: "axis".into(),
        dimensions: 2,
        version: std::env::var("DEMO_EMBEDDING_VERSION").unwrap_or_else(|_| "1".into()),
        mode: "document".into(),
        scope: "downstream-example".into(),
    }
}

pub fn runtime() -> anyhow::Result<EmbeddingRuntime> {
    EmbeddingRuntime::new(profile(), LocalAxes)
}

struct LocalAxes;

#[async_trait::async_trait]
impl EmbeddingProvider for LocalAxes {
    async fn embed_batch(
        &self,
        profile: &EmbeddingProfile,
        inputs: &[String],
    ) -> anyhow::Result<Vec<Vec<f32>>> {
        eprintln!(
            "DEMO_EMBED pid={} version={} inputs={}",
            std::process::id(),
            profile.version,
            inputs.len()
        );
        let scale = profile.version.parse::<f32>()?;
        inputs
            .iter()
            .map(|text| match text.split(':').next().unwrap_or_default() {
                "east" | "near east" => Ok(vec![scale, 0.0]),
                "north" => Ok(vec![0.0, scale]),
                "west" => Ok(vec![-scale, 0.0]),
                _ => anyhow::bail!("Unsupported fixture text"),
            })
            .collect()
    }
}
