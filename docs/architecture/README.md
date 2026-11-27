# Architecture — pinned lakehouse baseline

Start with [PINNED_BASELINE.md](PINNED_BASELINE.md), then open
[lakehouse-baseline.drawio](lakehouse-baseline.drawio) in diagrams.net / Draw.io.
This is **baseline v1**, the architecture reference for future work, with five
editable pages:

1. **Lakehouse overview** — processes, data/control storage and execution paths.
2. **One coordinated query pipeline** — SQL through shared planning to native execution.
3. **Mixed tables** — bounded ANN + FTS + normal-table joins and preserved scores.
4. **Writes, ownership and recovery** — durable intent, publication, proof/fencing and barriers.
5. **Embeddings and extension boundaries** — execution-only inference, cache and design rules.

Blue is DataFusion, purple is Ballista, green is our integration and gray is
native/external ownership. The older `current-architecture.drawio` remains a
historical three-page design artifact, not the pinned entry point. A dedicated
logical search node / `ExtensionPlanner` is not required or currently implemented.

The source implementation has passed local and isolated **MinIO + PostgreSQL**
live verification. The main cluster is now running the same verified binaries;
ordinary join live tests passed. See [CODE_MAP.md](CODE_MAP.md) for the current
folder layout, [COORDINATED_LIVE_VERIFICATION.md](COORDINATED_LIVE_VERIFICATION.md)
for isolated query/write/restart evidence, and
[MAIN_JOIN_VERIFICATION.md](MAIN_JOIN_VERIFICATION.md) for the main rollout,
join cases and current service endpoints.


## Trace into the code

All paths below are relative to the repository root.

| Responsibility | Current source |
|---|---|
| SQL client | `crates/client-cli/src/main.rs` |
| Frontend startup, catalog and function registration | `crates/controller/src/configuration/app.rs` |
| Flight SQL protocol and read/write orchestration | `crates/controller/src/flight/` |
| DDL / ingestion preparation | `crates/controller/src/catalog/management/` |
| FTS and vector index-command planning | `crates/controller/src/catalog/indexes.rs` |
| Write admission, persistent state and recovery coordination | `crates/controller/src/control/ledger.rs`, `crates/controller/src/control/postgres.rs`, `crates/controller/src/control/journal.rs`, `crates/controller/src/control/writes.rs` |
| Catalog / namespace lookup | `crates/lance/src/catalog/` |
| SQL-facing read-provider wrapper | `crates/lance/src/table/unified_provider.rs` |
| Ordinary table delegate / fragment execution | `crates/lance/src/table/provider.rs`, `crates/lance/src/table/scan.rs` |
| FTS source, native execution, metadata **and both kinds of index operations** | `crates/lance/src/search/fts/` |
| Exact / ANN vector sources and execution | `crates/lance/src/search/vector/` |
| ANN logical validation / binding | `crates/lance/src/planning/ann_planner.rs` |
| Optional exact native top-k optimization | `crates/lance/src/planning/vector_optimizer.rs` |
| Wire encoding / decoding | `crates/lance/src/codec/` |
| Scheduler session rules / compatibility | `crates/lance/src/planning/compat.rs` |
| DML, catalog commits, outcomes and fixed-slot recovery | `crates/lance/src/write/mutation.rs`, `crates/lance/src/catalog/write.rs`, `crates/lance/src/write/outcome.rs`, `crates/lance/src/write/recovery.rs` |
| Scheduler / executor entry points | `crates/scheduler/src/main.rs`, `crates/executor/src/main.rs` |
| Embedding UDF, provider SDK adapter and shared cache | `crates/embedding/src/lib.rs`, `crates/embedding/src/provider.rs`, `crates/embedding/src/openai.rs`, `crates/embedding/src/cache.rs` |

## Important distinctions

- `LanceProvider` is currently **one exposed read boundary wrapping three delegate types that themselves implement `TableProvider`**. It is not a consolidated implementation. Index commands and metadata retain separate provider paths.
- DataFusion builds ordinary SQL logical trees; our analyzer/optimizer rules adapt search-specific semantics. A provider returns an execution plan, not result rows.
- Ordinary reads distribute fragments; current FTS/vector search uses one whole-table search partition. That does not imply exactly-once execution or no internal Lance parallelism.
- DML/index execution runs through Ballista workers. Catalog DDL/create-ingestion and recovery also use the native Lance SDK directly from the frontend; not every write goes through an executor.
- The scheduler owns task coordination, not durable table truth. Lance manifests/transactions are publication evidence; PostgreSQL stores control intent/outcomes and exclusive frontend ownership. Embedding cache is a separate PostgreSQL role/schema.
- FTS has no dedicated logical rewrite rule today. Its outer SQL filters/order/limit remain above the native scored source to preserve scores.

## Planning responsibility map (baseline page 2)

| Stage | Responsible type / function | Status and intended boundary |
|---|---|---|
| Entry and registration | `App::session`, `read_query` | Existing frontend entry; configure one shared DataFusion query pipeline. |
| SQL → whole logical tree | DataFusion `SessionState::create_logical_plan`, `statement_to_plan`, `SqlToRel` | Existing engine responsibility; build joins and all source references in the same tree. |
| Source binding | `CatalogSchema::table`, `FtsFunction::call_with_args`, `VectorFunction::call_with_args`, `LanceProvider` | Existing source-level responsibilities; provide schemas and pinned descriptors, not three whole-query planners. |
| Search analysis | `SearchBoundaryAnalyzer::analyze` (`AnalyzerRule`) | Implemented: validate each explicit ANN boundary independently, permitting surrounding mixed-source plans. Unsupported operations *inside* a search boundary still require rejection or defined semantics. |
| Logical optimization | DataFusion optimizer pipeline, `ExactVectorTopK::rewrite` | Retain optional safe subtree fusion and exact baseline; never move truncation across a join without proof. Preserve FTS scores. |
| Physical planning | DataFusion `DefaultPhysicalPlanner::create_physical_plan`, `LanceProvider::scan` | Compose standard operators and specialized source subplans. If a dedicated logical search node is chosen, add an `ExtensionPlanner::plan_extension` implementation; it is not currently present. |
| Distribution and wire contracts | Ballista scheduler, `scheduler_session_state`, `LogicalCodec`, `PhysicalCodec` | Preserve boundaries and properties during serialization, scheduler reanalysis and task planning. |
| Execution | DataFusion `ExecutionPlan::execute`; `LanceScan`, `FtsExec`, `VectorExec`; native Lance SDK | Run assigned operator trees, stream Arrow batches; do not interpret providers as independent query engines. |

The coordinated boundary is now covered by local mixed-source tests, including
ANN + FTS + ordinary joins and two independently bounded ANN inputs. Joining
bounded search results is not equivalent to searching arbitrary joined input.
Wire formats and public APIs are preserved. The matching verified binaries are
now deployed; future protocol/planning changes should roll out all affected
runtime components together.
