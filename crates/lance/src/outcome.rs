//! Write failures must remain recognizable after Ballista serializes errors.
//! These labels describe one attempt, not permission to resubmit a SQL request.
use datafusion::common::DataFusionError;
use std::{error::Error, fmt};

const CONFLICT: &str = "[ERICA_WRITE_CONFLICT]";
const UNKNOWN: &str = "[ERICA_WRITE_OUTCOME_UNKNOWN]";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteFailure {
    Conflict,
    OutcomeUnknown,
}

impl WriteFailure {
    /// Ballista transports execution errors as text. Missing labels are
    /// deliberately unknown, never evidence that a worker did not commit.
    pub fn from_remote_error(message: &str) -> Self {
        if !message.contains(UNKNOWN) && message.contains(CONFLICT) {
            Self::Conflict
        } else {
            Self::OutcomeUnknown
        }
    }
}

#[derive(Debug)]
struct Failure {
    kind: WriteFailure,
    source: Box<dyn Error + Send + Sync>,
}
impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self.kind {
            WriteFailure::Conflict => CONFLICT,
            WriteFailure::OutcomeUnknown => UNKNOWN,
        };
        write!(f, "{label} {}", self.source)
    }
}
impl Error for Failure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.as_ref())
    }
}

pub(crate) fn write_error(error: lance_sdk::Error) -> DataFusionError {
    let kind = if error.is_commit_status_unknown() {
        WriteFailure::OutcomeUnknown
    } else {
        match error.find_root() {
            lance_sdk::Error::CommitConflict { .. }
            | lance_sdk::Error::RetryableCommitConflict { .. }
            | lance_sdk::Error::IncompatibleTransaction { .. } => WriteFailure::Conflict,
            // A general error is not proof of non-publication; it can occur
            // during post-commit work or come from a custom handler.
            _ => WriteFailure::OutcomeUnknown,
        }
    };
    DataFusionError::External(Box::new(Failure {
        kind,
        source: Box::new(error),
    }))
}

pub(crate) fn conflict(message: &str) -> DataFusionError {
    DataFusionError::External(Box::new(Failure {
        kind: WriteFailure::Conflict,
        source: message.to_owned().into(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_survive_wrapping_and_unknown_takes_precedence() {
        let conflict = conflict("table advanced");
        assert_eq!(
            WriteFailure::from_remote_error(&format!("Ballista: {conflict}")),
            WriteFailure::Conflict
        );
        let error =
            lance_sdk::Error::commit_status_unknown_source(2, "readback unavailable".into());
        let error = write_error(error);
        assert_eq!(
            WriteFailure::from_remote_error(&format!("Remote task: {error}")),
            WriteFailure::OutcomeUnknown
        );
        assert!(error.source().is_some(), "preserve the local error chain");
        assert_eq!(
            WriteFailure::from_remote_error("connection lost"),
            WriteFailure::OutcomeUnknown
        );
        assert_eq!(
            WriteFailure::from_remote_error(&format!("{UNKNOWN} caused by {CONFLICT}")),
            WriteFailure::OutcomeUnknown
        );
    }
}
