# Pinned lakehouse architecture — baseline v1

**Date:** 25 November 2026

**Status:** Implemented baseline for future design reviews; not a production-certification claim.

**Editable diagram:** [lakehouse-baseline.drawio](lakehouse-baseline.drawio)

This is the architecture reference to use going forward. It supersedes
`current-architecture.drawio` as the main overview; that older three-page file
remains a historical design artifact. The pinned baseline describes verified
behavior, not a promise that every possible SQL shape is supported.

## Read the five pages

| Page | Question answered |
|---|---|
| **1 · Lakehouse overview** | Which process owns SQL, scheduling, execution, storage and control state? |
| **2 · One coordinated query pipeline** | How does one SQL tree become source plans, distributed tasks and Arrow results? |
| **3 · Mixed tables: what a join means** | How do independently bounded vector results, scored FTS results and ordinary rows join? |
| **4 · Writes, ownership and recovery** | When is an operation acknowledged, and what happens after a lost response or restart? |
| **5 · Embeddings and extension boundaries** | Where do model calls and caching happen, and what must future extensions preserve? |

**Color legend:** blue = DataFusion; purple = Ballista; green = our integration;
gray = clients, native Lance SDK or external storage; yellow = contracts and
limitations; red = ambiguous/fail-closed outcomes. Colors indicate ownership,
not five independent engines. Each page is editable in diagrams.net / Draw.io.

## Architectural decisions to preserve

1. **One coordinated query pipeline.** DataFusion builds the complete logical
   query tree. Our rules validate local search boundaries and optionally fuse
   safe source operations. Ballista schedules physical task trees; executors run
   both ordinary DataFusion operators and our source nodes.
2. **A shared source boundary, reusable specialized algorithms.** `LanceProvider`
   exposes normal, FTS and vector reads to SQL. It currently delegates to three
   source-specific types that also implement `TableProvider`; this is not yet a
   single consolidated provider implementation. Metadata/index commands have
   separate paths. A provider plans its source; it does not independently plan
   the whole query or return result rows from `scan()`.
3. **Native Lance is the storage and search engine.** Dataset versions,
   fragments, indexes, BM25 and nearest-neighbor algorithms remain native Lance
   responsibilities. Our adapters handle SQL semantics, distribution, wire
   contracts and safe write orchestration. Arrow carries typed data; Flight SQL
   is the client protocol, not a query optimizer.
4. **Search semantics are explicit.** The new exact scored relation has a
   correct full-relation fallback with optional native exact top-k fusion. The
   SQL-bounded ANN relation needs its own supported `ORDER BY _distance` and
   literal `LIMIT`; local filters define eligibility before search. Legacy
   fixed-k table-function forms retain their original contract. Creating an
   index must not silently turn exact search into approximate search.
5. **Composition does not erase search boundaries.** Independently bounded ANN
   results can join FTS, normal tables and other bounded results. A limit above
   a join cannot supply an input's missing ANN bound. Searching a joined
   eligibility set is a different feature, not implied by joining search results.
   FTS outer operations preserve its original BM25 scores.
6. **Separate durable data truth from control state.** MinIO holds Lance data,
   index files, catalogs and transaction/manifests. PostgreSQL holds intents,
   outcomes and exclusive frontend ownership for the configured root. These
   systems do not form one atomic cross-system transaction. The embedding cache
   is a distinct purpose/schema even when hosted in the same PostgreSQL database.
7. **Prove or fence uncertain writes; never blindly repeat them.** Persist intent
   before effects and terminal outcome before acknowledging success. Reconcile
   supported operations from positive Lance evidence. Fixed-slot fencing can
   block stale publication; unresolved operations retain barriers. An ownership
   lock ending does not itself stop old workers. Matching stable request IDs
   support replay of recorded outcomes; absent IDs do not provide deduplication.
8. **Inference happens at execution, not planning.** Document embeddings are
   batched; a query embedding is computed once per search-source execution and
   reused by that search. Cache hits are reused regardless of age. Credentials
   stay out of SQL plans and stored profiles. Task retries may still repeat
   provider billing after an ambiguous API response.

## Current execution and recovery boundaries

- Ordinary reads partition by Lance fragments. Each FTS/vector source currently
  uses one whole-table search partition. Independent sources can be placed on
  different workers; this does not mean one source is sharded across workers.
- DML and index operations execute on workers. Catalog DDL, create-ingestion and
  reconciliation/fencing also use Lance directly from the frontend.
- One active frontend owns each exact catalog root through PostgreSQL. This is
  failover coordination, **not active-active service ownership**.
- Scheduler-crash handling protects supported write outcomes; it does not
  persist and resume arbitrary Ballista job graphs or partially consumed reads.
- DROP unregisters data; physical garbage collection is separate. Ambiguous
  staging files must not be deleted merely because no reply was received.
- Automatic index maintenance, HNSW SQL exposure, ANN over arbitrary joined
  eligibility, and production security hardening are not implied by this baseline.
- A general-purpose `distance` scalar function or mandatory placeholder rewrite
  is not part of the current SQL interface.

## Evidence behind the pages

| Diagram claim | Source / verification anchor |
|---|---|
| Unified planning, local ANN boundaries, optional exact optimization | `crates/lance/src/planning/ann_planner.rs`, `vector_optimizer.rs`, `compat.rs`; [CODE_MAP.md](CODE_MAP.md) |
| Source provider and partition counts | `crates/lance/src/table/unified_provider.rs`, `table/scan.rs`, `search/fts/execution.rs`, `search/vector/execution.rs` |
| One mixed ANN + FTS + normal-table query | `crates/lance/tests/mixed_search.rs`; [COORDINATED_LIVE_VERIFICATION.md](COORDINATED_LIVE_VERIFICATION.md) |
| Numeric result on page 3 | `.recovery-verification/coordinated-live/before-checks.json`, check `ann_fts_ordinary_score_bits`; displayed scores are rounded, original Float32 score bits were verified unchanged |
| PostgreSQL ownership, request replay and barriers | `crates/controller/src/control/postgres.rs`, `ledger.rs`, `writes.rs`; `crates/controller/src/flight/write.rs` |
| Native commit evidence and fencing | `crates/lance/src/write/recovery.rs`, `mutation.rs`, `outcome.rs`; catalog publication in `crates/lance/src/catalog/write.rs` |
| Execution-only embeddings and coordinated cache | `crates/embedding/src/runtime.rs`, `udf.rs`, `cache.rs`, `cache.sql`, `codec.rs` |
| Deployment / ordinary joins | [MAIN_JOIN_VERIFICATION.md](MAIN_JOIN_VERIFICATION.md) |
| Local default-stack regression and distributed planning | [COORDINATED_VERIFICATION.md](COORDINATED_VERIFICATION.md) |

The local suite recorded **101 passing tests, 13 external opt-in tests ignored**.
Separate isolated MinIO/PostgreSQL verification recorded **104 completed jobs,
zero failed jobs**, including mixed search joins, normal-stack EXPLAIN, distributed
scans, writes and frontend restart. Main-cluster verification recorded **35
completed jobs, zero failed jobs**, including ordinary joins and cross-database
queries. These are bounded test results, not proof against every failure mode.

## How to change this baseline

For a future architecture change:

1. Identify the affected page, ownership boundary and SQL/recovery contract.
2. State whether the change is implemented, proposed or deferred; do not silently
   draw a proposal as a deployed component.
3. Update source navigation, the editable diagram and relevant regression evidence
   together. Preserve existing score, snapshot, bound, codec and recovery semantics
   unless an explicit compatibility change is agreed.
4. Increment the baseline version/date when a material architectural change is
   accepted. Service PIDs, ports and transient job status belong in verification
   reports, not the stable architecture model.

Creating this baseline changes documentation only: it does not restart services,
modify stored data, introduce a new execution layer or commit application changes.
