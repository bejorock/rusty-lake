//! Transport-neutral status construction. Execution errors cross Ballista as
//! text, so an unrecognized transport/runtime failure never proves that a
//! remote write did not happen.
use datafusion::arrow::record_batch::RecordBatch;
use tonic::Status;

/// Client-supplied idempotency key; must be a UUID when present.
pub(super) fn client_request_id(
    metadata: &tonic::metadata::MetadataMap,
) -> Result<Option<String>, Status> {
    metadata
        .get("erica-request-id")
        .map(|v| {
            let value = v
                .to_str()
                .map_err(|_| Status::invalid_argument("Invalid erica-request-id"))?;
            uuid::Uuid::parse_str(value)
                .map(|id| id.to_string())
                .map_err(|_| Status::invalid_argument("erica-request-id must be a UUID"))
        })
        .transpose()
}

/// A write whose durable outcome cannot be resolved; never safe to resubmit.
pub(super) fn operation_error(id: &str, error: impl std::fmt::Display) -> Status {
    let mut status = Status::unknown(format!(
        "Operation {id} remains unresolved; do not resubmit SQL: {error}"
    ));
    status.metadata_mut().insert(
        "erica-write-outcome",
        "unknown".parse().expect("static metadata"),
    );
    status
        .metadata_mut()
        .insert("erica-operation-id", id.parse().expect("UUID metadata"));
    status
}

pub(super) fn mutation_rows(batches: Vec<RecordBatch>) -> Result<i64, Status> {
    let mut rows = 0u64;
    for batch in batches {
        let counts = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            .ok_or_else(|| write_status("Unexpected mutation result after execution"))?;
        for count in counts.values() {
            rows = rows
                .checked_add(*count)
                .ok_or_else(|| write_status("Mutation count overflow after execution"))?;
        }
    }
    i64::try_from(rows).map_err(|_| write_status("Mutation count overflow after execution"))
}

pub(super) fn internal(error: impl std::fmt::Display) -> Status {
    Status::internal(error.to_string())
}

// Execution errors cross Ballista as text. Never interpret an unrecognized
// transport/runtime failure as proof that a remote write did not happen.
pub(super) fn write_status(error: impl std::fmt::Display) -> Status {
    let message = error.to_string();
    let (mut status, outcome) = match lance::WriteFailure::from_remote_error(&message) {
        lance::WriteFailure::Conflict => (
            Status::aborted(format!("Write conflict; replan required: {message}")),
            "conflict",
        ),
        lance::WriteFailure::OutcomeUnknown => (
            Status::unknown(format!(
                "Write outcome unknown; do not blindly resubmit the SQL statement: {message}"
            )),
            "unknown",
        ),
    };
    status.metadata_mut().insert(
        "erica-write-outcome",
        outcome.parse().expect("static metadata value"),
    );
    status
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_errors_do_not_claim_transport_failure_means_no_commit() {
        let id = uuid::Uuid::new_v4().to_string();
        let unresolved = operation_error(&id, "Remote: [ERICA_WRITE_CONFLICT] version advanced");
        assert_eq!(unresolved.code(), tonic::Code::Unknown);
        assert_eq!(
            unresolved.metadata().get("erica-operation-id").unwrap(),
            id.as_str()
        );
        assert_eq!(
            unresolved.metadata().get("erica-write-outcome").unwrap(),
            "unknown"
        );
        let conflict = write_status("Remote: [ERICA_WRITE_CONFLICT] version advanced");
        assert_eq!(conflict.code(), tonic::Code::Aborted);
        assert_eq!(
            conflict.metadata().get("erica-write-outcome").unwrap(),
            "conflict"
        );
        for message in [
            "connection reset",
            "Remote: [ERICA_WRITE_OUTCOME_UNKNOWN] readback failed",
        ] {
            let unknown = write_status(message);
            assert_eq!(unknown.code(), tonic::Code::Unknown);
            assert_eq!(
                unknown.metadata().get("erica-write-outcome").unwrap(),
                "unknown"
            );
            assert!(unknown.message().contains("do not blindly resubmit"));
        }
    }
}
