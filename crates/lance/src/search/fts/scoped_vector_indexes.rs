//! Scoped vector-index inspection uses the same pinned coverage execution as FTS,
//! but has a distinct operation so unscoped registrations cannot acquire a scope.
use super::*;

/// Register vector index inspection over already admitted scoped table snapshots.
/// Execution requires a worker read resolver for the bound storage scope.
pub fn register_scoped_vector_indexes(
    ctx: &SessionContext,
    tables: Vec<(String, Arc<LanceTable>)>,
) {
    ctx.register_udtf(
        "vector_indexes",
        Arc::new(super::functions::function(
            ctx,
            tables,
            super::functions::QueryMode::ListScopedVector,
        )),
    );
}
