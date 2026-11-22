//! Thin application adapter: rusty-bot owns OpenAI HTTP, credentials and wire validation.
use crate::provider::{validate_vectors, EmbeddingProfile, EmbeddingProvider};
use async_trait::async_trait;
use rusty_bot_providers::{
    EmbeddingConfig, EmbeddingProvider as SdkEmbeddingProvider, EmbeddingRequest,
    OpenAIEmbeddingProvider, ProviderCredential,
};
use tokio_util::sync::CancellationToken;

pub struct OpenAi {
    key: String,
}
impl OpenAi {
    pub fn from_env() -> anyhow::Result<Self> {
        let key = std::env::var("OPENAI_API_KEY")
            .map_err(|_| anyhow::anyhow!("OPENAI_API_KEY is required on this executor"))?;
        anyhow::ensure!(!key.trim().is_empty(), "OPENAI_API_KEY is empty");
        Ok(Self { key })
    }
}

fn sdk_config(endpoint: &str, model: &str) -> EmbeddingConfig {
    let mut config = EmbeddingConfig::new(endpoint, model);
    config.timeout = std::time::Duration::from_secs(30);
    // Lost POST replies may have been billed. Do not adopt the SDK's default retries.
    config.retry.retries = 0;
    config
}

async fn embed_with_sdk(
    provider: &dyn SdkEmbeddingProvider,
    profile: &EmbeddingProfile,
    inputs: &[String],
) -> anyhow::Result<Vec<Vec<f32>>> {
    let response = provider
        .embed(
            &EmbeddingRequest {
                input: inputs.to_vec(),
                dimensions: Some(u32::try_from(profile.dimensions)?),
                user: None,
            },
            CancellationToken::new(),
        )
        .await
        // Preserve our boundary: no input text, key, body or remote diagnostics in errors.
        .map_err(|_| {
            anyhow::anyhow!("embedding provider request failed; outcome may be unknown")
        })?;
    // The SDK validates/orders wire indices. Revalidate our application's output contract.
    let vectors: Vec<_> = response.embeddings.into_iter().map(|e| e.vector).collect();
    validate_vectors(profile, inputs.len(), &vectors)?;
    Ok(vectors)
}

#[async_trait]
impl EmbeddingProvider for OpenAi {
    async fn embed_batch(
        &self,
        profile: &EmbeddingProfile,
        inputs: &[String],
    ) -> anyhow::Result<Vec<Vec<f32>>> {
        profile.validate()?;
        anyhow::ensure!(
            profile.provider == "openai",
            "unsupported embedding provider"
        );
        anyhow::ensure!(
            matches!(
                profile.model.as_str(),
                "text-embedding-3-small" | "text-embedding-3-large"
            ),
            "unsupported OpenAI embedding model"
        );
        anyhow::ensure!(
            !inputs.is_empty()
                && inputs.len() <= 64
                && inputs
                    .iter()
                    .all(|s| !s.trim().is_empty() && s.len() <= 4096),
            "embedding input exceeds configured limits"
        );
        let provider = OpenAIEmbeddingProvider::with_api_key(
            sdk_config("https://api.openai.com/v1/embeddings", &profile.model),
            ProviderCredential::new(self.key.clone()),
        )
        .map_err(|_| anyhow::anyhow!("could not initialize embedding provider SDK"))?;
        static CONCURRENCY: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
        let _permit = CONCURRENCY.acquire().await?;
        embed_with_sdk(&provider, profile, inputs).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    fn profile() -> EmbeddingProfile {
        EmbeddingProfile {
            provider: "openai".into(),
            model: "text-embedding-3-small".into(),
            dimensions: 2,
            version: "1".into(),
            mode: "document".into(),
            scope: "test".into(),
        }
    }

    // Real SDK transport against local fixtures only: no real credentials or paid calls.
    async fn fixture(status: u16, body: &str) -> anyhow::Result<Vec<Vec<f32>>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/embeddings", listener.local_addr().unwrap());
        let body = body.to_owned();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut size = 0;
            loop {
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    size = n.trim().parse::<usize>().unwrap();
                }
            }
            let mut bytes = vec![0; size];
            stream.read_exact(&mut bytes).await.unwrap();
            let request: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(request["input"], serde_json::json!(["first", "second"]));
            assert_eq!(request["model"], "text-embedding-3-small");
            assert_eq!(request["dimensions"], 2);
            assert_eq!(request["encoding_format"], "float");
            let reply = format!("HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            stream.write_all(reply.as_bytes()).await.unwrap();
        });
        let config = sdk_config(&url, &profile().model);
        assert_eq!(config.retry.retries, 0);
        assert_eq!(config.timeout, std::time::Duration::from_secs(30));
        let provider =
            OpenAIEmbeddingProvider::with_api_key(config, ProviderCredential::new("fixture-key"))
                .unwrap();
        let result =
            embed_with_sdk(&provider, &profile(), &["first".into(), "second".into()]).await;
        server.await.unwrap();
        result
    }

    #[tokio::test]
    async fn sdk_batch_translation_and_response_order() {
        let result = fixture(200, r#"{"object":"list","model":"text-embedding-3-small","data":[{"object":"embedding","index":1,"embedding":[3,4]},{"object":"embedding","index":0,"embedding":[1,2]}],"usage":{"prompt_tokens":2,"total_tokens":2}}"#).await.unwrap();
        assert_eq!(result, vec![vec![1.0, 2.0], vec![3.0, 4.0]]);
    }

    #[tokio::test]
    async fn sdk_invalid_response_and_remote_errors_are_redacted() {
        for body in [
            r#"{"object":"list","model":"text-embedding-3-small","data":[],"usage":{"prompt_tokens":2,"total_tokens":2}}"#,
            r#"{"object":"list","model":"text-embedding-3-small","data":[{"object":"embedding","index":0,"embedding":[1,2]},{"object":"embedding","index":0,"embedding":[3,4]}],"usage":{"prompt_tokens":2,"total_tokens":2}}"#,
            r#"{"object":"list","model":"text-embedding-3-small","data":[{"object":"embedding","index":0,"embedding":[1]},{"object":"embedding","index":1,"embedding":[2]}],"usage":{"prompt_tokens":2,"total_tokens":2}}"#,
            r#"{"error":{"message":"secret-body fixture-key"}}"#,
        ] {
            let error = fixture(200, body).await.unwrap_err().to_string();
            assert!(!error.contains("secret-body") && !error.contains("fixture-key"));
        }
        let error = fixture(503, r#"{"error":{"message":"secret-body fixture-key"}}"#)
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "embedding provider request failed; outcome may be unknown"
        );
    }
}
