//! Executor-side embedding UDF, transport identity, and cached provider runtime.
mod cache;
mod codec;
mod configuration;
mod openai;
pub mod provider;
mod runtime;
#[cfg(test)]
mod tests;
mod udf;

pub use codec::{bound_profile, decode_udf, decode_udf_with_runtime, encode_udf};
pub use configuration::configured_profile;
use datafusion::common::DataFusionError;
pub use runtime::{embed_texts, validate_text, EmbeddingRuntime};
pub use udf::{register, register_profile};
fn error(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Execution(message.into())
}
