# Lance / Ballista coordination and recovery research

Research scope: concurrency, rejected commits, process failures, lost responses, and implications for rusty-lake. Checked against the installed **Lance 14.0.3 / Ballista 54.1.0 / DataFusion 54.2.0** sources and primary documentation. Rolling documentation can describe features beyond these versions. The original investigation was source/documentation research, not a chaos-test certification. Subsequent implementation and controlled verification are summarized separately below; the original recommendations remain historical research.

## Executive conclusion

1. **Lance already coordinates concurrent commits.** Its normal model is optimistic concurrency control (OCC): one writer wins a manifest version, other writers check concurrent transactions and can rebase compatible operations. It does not normally reject every intervening version.
2. **Our strict version rule is an additional restriction.** `FixedVersionCommit` and the pre-execution version checks intentionally bind a mutation to one read version and one candidate commit version. This also makes our current task-replay check simple.
3. **Lance already checks ambiguous object-store commits.** It reads back the attempted version and compares the durable transaction. It can distinguish our commit, another writer's commit, definite absence, and an unknown outcome.
4. **Ballista recovers computation, not arbitrary external side effects.** Executor-loss and shuffle-recovery paths can rerun tasks. A custom sink must make those repetitions safe.
5. **Our scheduler state and write lanes are in memory.** A surviving Lance table is not evidence that a restarted frontend/scheduler knows whether a particular SQL request completed.
6. The next incremental work should be **outcome classification and reconciliation**, followed by durable operation identity/recovery—not a background optimizer timer or blindly removing version guards.

## Implementation follow-up (after this research)

The first safety increment is now in source: `FixedVersionCommit` delegates the underlying handler's readback resolvers and both outcome-policy flags without removing its strict version guard. DML/index commit errors carry conflict/unknown labels through Ballista; the Flight SQL execution boundary returns `ABORTED`/`UNKNOWN` and `erica-write-outcome` metadata, with unrecognized failures treated conservatively as unknown. The integration observations in §3 below describe the pre-fix state.

Local fault-injection tests and same-plan INSERT/DELETE replay tests are implemented. A subsequent increment adds a one-host durable intent journal, stable logical-plan DML identity, positive-evidence reconciliation on restart/admission, and persistent barriers for unresolved writes. A further bounded increment implements explicit offline INSERT/DELETE fencing by publishing a tagged empty Append into the exact next-version slot enforced on old workers. Recovery resolves either the matching original commit or the fence; foreign/absent/unreadable evidence stays blocked. This is not a generic lease/token implementation: it depends on Erica's fixed-slot DML guard and immutable manifests. A subsequent bounded increment adds stable index-write identities, tagged native transactions (including an explicit tagged empty Append for successful no-op optimization), same-plan replay and the same offline fixed-slot fencing for newly identified index writes. Local native-index publication races and journal-reopen cases pass. Subsequent isolated verification passed 20 native MinIO scenarios and eight Flight SQL/Ballista publication cases with actual frontend crash/recovery, plus unavailable-evidence fail-closed checks; see `INDEX_RECOVERY_VERIFICATION.md`. This is controlled publication-boundary fault injection, not arbitrary network-partition certification. Legacy index intents without IDs remain blocked. A subsequent increment adds PostgreSQL control state with one active owner session per catalog root, durable epochs/pending records and explicit offline local-journal import. Eight real-PostgreSQL tests and isolated Flight SQL/Ballista/MinIO restart checks pass. Subsequent increments add identified fixed-slot catalog publication for DDL/create ingestion, optional durable client request IDs with payload mismatch rejection, and scheduler-loss write-outcome reconciliation/fencing. These recover outcomes, not Ballista's lost job graph or partial query streams. The controlled scheduler-loss verification paused four actual worker operations, killed the scheduler, proved/fenced their outcomes, then verified new work after restart. PostgreSQL mode survives frontend-volume loss only while its control database remains durable and consistent with MinIO; legacy local mode still requires the same persistent journal volume. Legacy opaque DDL/ingest records retain their global barrier; new identified catalog writes are recoverable. The development instance was explicitly reset and initialized fresh with PostgreSQL, not migrated. PostgreSQL transport/security hardening remains deferred. This is not active-active ownership, general external-writer fencing, or a universal exactly-once client execution guarantee. See `README.md` → Durable write tracking and restart recovery for current scope; the staged recommendations below record the original research roadmap.

## 1. Three different meanings of coordination

| Layer | What it coordinates | What it does not establish |
|---|---|---|
| Frontend table lane | Orders admitted operations on the same table in one frontend process | Cross-process locking, crash recovery, fencing a remote worker |
| Ballista scheduler | Assigns tasks, handles failures, rebuilds lost intermediate results | Exactly-once Lance mutations or durable SQL request identity |
| Lance commit protocol | Publishes one atomic table version and resolves transaction conflicts | Client request deduplication across new submissions or scheduler recovery |

These layers complement each other. None substitutes for the others.

## 2. What native Lance does

### Commit publication and conflicts

The official transaction specification describes conditional creation / rename-if-not-exists of a manifest. Only one transaction can publish a given version. Losing that race is not automatically an application failure: Lance can inspect committed transactions and rebase compatible work.

The pinned source explicitly runs transaction catch-up and `TransactionRebase` before its first commit attempt. It uses `max(num_retries, 1)`, so setting `with_max_retries(0)` is **not** equivalent to prohibiting all rebasing.

Examples, subject to operation details:

- Concurrent appends can be compatible.
- An index build can coexist with an append; the index need not cover newly appended fragments for the dataset to remain correct.
- Some deletes can be reconciled, while overlapping row changes or rewrites may require recomputation.
- Schema changes, restores, and destructive changes can be incompatible.

There is an important distinction between:

- **Rebase:** publish already-staged work against an updated manifest when compatible.
- **Retryable conflict:** rerun/recompute the operation against an updated snapshot.
- **Incompatible transaction:** do not assume retrying the same staged transaction is valid.

A retry of a whole SQL statement may also change its meaning if its source data, predicate matches, or nondeterministic expressions change.

Evidence:

- [Lance transaction specification](https://lance.org/format/table/transaction/)
- [Pinned commit implementation](https://docs.rs/lance/14.0.3/src/lance/io/commit.rs.html), particularly local source lines 1748–1815.
- [Pinned conflict resolver](https://docs.rs/lance/14.0.3/src/lance/io/commit/conflict_resolver.rs.html), particularly local source lines 637 onward.

### Ambiguous storage outcomes

A conditional PUT can succeed while its response is lost. A subsequent retry can then report that the destination already exists. Treating that as a definite failure would be wrong.

Lance 14.0.3 has four internal verification outcomes:

| Outcome | Meaning |
|---|---|
| `Ours` | The manifest records this attempt's complete durable transaction |
| `Foreign` | Another transaction owns that version |
| `Absent` | The handler can establish that the version does not exist |
| `Unknown` | Verification reads cannot establish the outcome safely |

It compares serialized/protobuf transaction forms, not just a process-local object or a filename. Verification makes up to three read attempts. Non-definitive not-found is conservatively unknown, not proof of failure.

For an unknown outcome Lance preserves potentially referenced transaction artifacts and surfaces a commit-status-unknown error. The pinned error API provides `is_commit_status_unknown()`.

Its source also contains dedicated tests for lost-success responses, temporarily invisible manifests, definite failures, and unavailable verification. Those tests are upstream evidence, not tests we ran against our integration.

**Boundary:** this handles ambiguity inside a Lance commit attempt. It cannot by itself tell a disconnected Flight SQL client whether a later Ballista response was lost after a successful commit.

Evidence:

- [Pinned commit implementation](https://docs.rs/lance/14.0.3/src/lance/io/commit.rs.html): local lines 239–345 and 2030–2076; test cases around 3365–3630.
- [CommitHandler contract](https://docs.rs/lance-table/14.0.3/src/lance_table/io/commit.rs.html): local lines 868–898.
- [Pinned error API source](https://docs.rs/lance-core/14.0.3/src/lance_core/error.rs.html): local lines 775–787.

### Distributed work and crash boundaries

The documented distributed-write pattern is:

1. Workers stage fragments.
2. Collect fragment metadata.
3. Publish a single dataset operation/manifest.

Staged objects are not sufficient to make rows visible. A failure before publication can leave orphan files; a failure after publication can leave a committed operation whose caller never received success. Recovery therefore needs commit evidence, not a guess based on worker exit status.

All writers must use a compatible commit-handler protocol. Lance also supports external-manifest mechanisms, including DynamoDB-backed integration behind the appropriate feature, but adding a separate coordination service is not inherently required for ordinary conditional-put commits on our S3-compatible setup. Neither mechanism automatically persists Ballista jobs or client request identities.

Source: [Distributed writes](https://lance.org/guide/distributed_write/).

## 3. What our current code adds—and where it falls short

### Strict version binding

- `crates/lance/src/mutation.rs:41–64`: `FixedVersionCommit` rejects any target manifest version other than its expected value.
- `crates/lance/src/mutation.rs:164–212`: DML plans target `read_version + 1`; replay reads that version's transaction and checks `erica.mutation_id` / `erica.rows` before executing input again.
- `crates/lance/src/fts.rs:214–247`: index mutations also use the fixed-version wrapper and reject an intervening version change.

This is conservative, useful for current replay safety, and more restrictive than native Lance OCC. It can reject otherwise compatible appends or maintenance operations.

**Do not simply remove it.** Our DML replay lookup assumes the operation commits at exactly `read_version + 1`. Native rebasing can move the commit to a later version. Concurrent instances of one logical operation would also need durable deduplication; a pre-check followed by an independently rebasing append is not an atomic deduplication protocol.

### Concrete wrapper concern

`FixedVersionCommit` forwards `commit()` but does not override two relevant `CommitHandler` defaults:

- `is_version_not_found_definitive()` defaults to `false`.
- `propagate_commit_error_after_success()` defaults to `true`.

Built-in conditional-put/rename handlers override these appropriately. Our wrapper inherits the conservative defaults instead. Consequently, a storage `OtherError` can still be returned **after Lance has read back and proved that our commit landed**. A not-found result is also treated more conservatively than with the underlying built-in handler.

This is a specific integration audit item, not evidence of table corruption. A change must preserve the wrapper's intentional policy errors and be tested with lost-response and concurrent-writer fault injection; blindly copying all behavior from an underlying handler would not be sufficient review.

### Request outcome is flattened

`crates/frontend/src/flight.rs:302–303` converts errors to a generic `Status::internal(error.to_string())`. This loses a structured distinction between a known conflict, a definite failure, and an unknown commit outcome at the client boundary.

At the research baseline, DML had a serialized physical-plan replay identity but index maintenance did not, and native no-op optimization could return without a manifest. The later implementation binds DML/index identities before logical-plan submission. Index transactions now persist `erica.index_operation_id` and `erica.rows=0`; a successful no-op optimization explicitly occupies its guarded slot with a tagged empty Append. This closes that baseline gap for new identified operations, not old unidentified index journal records. A newly submitted SQL statement still gets a new identity; client request deduplication is not implemented.

### Frontend cancellation is handled only within one process

`crates/frontend/src/flight.rs:96–110` acquires the lane before planning and keeps it in an owned task. Client disconnect does not immediately release it. This is helpful.

But if `.collect()` returns a remote error while a worker is still running, the task can return and release the lane without proving that the worker is finished. Frontend process death loses both the lane map and the owned task. Therefore a memory mutex is not a durable remote-operation fence.

## 4. What Ballista 54.1.0 actually recovers

### Executor loss and shuffle failures

The pinned execution graph removes lost executor locations, resets affected running tasks, and can rerun successful map stages whose intermediate output was lost. Fetch failures trigger stage-level recovery.

This is a computational recovery model. If a task includes a Lance commit, rerunning it can repeat an external side effect unless the sink can recognize the same logical operation.

Ordinary task errors are classified:

- Recognized I/O failures can be retryable.
- Runtime execution failures are not generally retried.
- Fetch failures have their own recovery path.

Thus “Ballista retries every failed SQL write” is false. Our externally wrapped Lance errors also should not be assumed to inherit a special retry policy merely because the underlying problem involved storage.

The source defaults include task/stage failure limits of 4, but these are failure budgets, not end-to-end exactly-once or SQL deadline guarantees.

Evidence:

- [Shuffle design](https://datafusion.apache.org/ballista/contributors-guide/shuffle.html) — rolling documentation.
- [Pinned execution graph](https://docs.rs/ballista-scheduler/54.1.0/src/ballista_scheduler/state/execution_graph.rs.html): local lines 529–645 and 849–921.
- [Pinned task-error classification](https://docs.rs/ballista-core/54.1.0/src/ballista_core/error.rs.html): local lines 204–255.

### Scheduler crash/restart

Our scheduler calls `BallistaCluster::new_from_config()` in `crates/scheduler/src/main.rs:18–19`.

In the pinned scheduler:

- `ClusterStorage` offers `Memory`.
- `new_from_config()` constructs `new_memory()`.
- Queued/running/completed job state is stored in in-memory maps.

The extension traits could support another backend, but that is not evidence that our service has a persistent backend. Do not recommend obsolete etcd/sled configuration switches as a ready-made solution for this pinned release.

A scheduler restart therefore does not restore the previous live job registry/execution state in our configuration. Committed Lance data remains in object storage, but the SQL request outcome needs separate reconciliation.

Additionally, the executor task-status reporter's inspected path logs an RPC failure after draining an in-memory batch; it does not implement a durable acknowledgement/outbox protocol for that batch. A completion RPC is not a durable transaction receipt.

Evidence:

- [Pinned cluster construction](https://docs.rs/ballista-scheduler/54.1.0/src/ballista_scheduler/cluster/mod.rs.html): local lines 53–56 and 108–125.
- [Pinned memory backend](https://docs.rs/ballista-scheduler/54.1.0/src/ballista_scheduler/cluster/memory.rs.html): local lines 264–291 and 393 onward.
- [Pinned executor status reporter](https://docs.rs/ballista-executor/54.1.0/src/ballista_executor/executor_server.rs.html): local lines 675–766.

## 5. How other systems address the same problem

### Apache Iceberg: unknown is distinct from failed

Iceberg has a specific `CommitStateUnknownException`: neither success nor failure can be confirmed, and taking further action may corrupt the table. The transferable lesson is to reconcile durable state before retrying or cleaning artifacts. This is not a claim that Iceberg and Lance use identical commit protocols.

Source: [CommitStateUnknownException](https://iceberg.apache.org/javadoc/latest/org/apache/iceberg/exceptions/CommitStateUnknownException.html).

### Delta Lake: retries need stable, committed identity

Delta documents that `foreachBatch` alone does not make writes idempotent. Its `txnAppId` + `txnVersion` identifies repeated writes and lets the table ignore duplicates. The identity must survive retries; resetting a checkpoint requires care with the application identity.

The transferable lesson: **persist the logical operation identity with commit evidence, rather than assuming a task ID or SQL text identifies a request.** This is not an arbitrary multi-table SQL exactly-once guarantee.

Source: [Delta idempotent writes](https://docs.delta.io/delta-streaming/#idempotent-table-writes-in-foreachbatch).

### MinIO verification update

The opt-in `crates/lance/src/minio_fencing_tests.rs` suite has now passed against actual MinIO conditional manifest writes. Eight scenarios cover INSERT/DELETE with both publication race winners; injected lost replies after successful fence/original-write publication; fresh offline CLI recovery processes using isolated pending journals; offline CLI fence publication; and a never-published fence that correctly stays unresolved. Final run `run-904fc01a-1204-49e4-9c8d-9b30324c142b` was deleted and its prefix verified empty. The shared frontend journal stayed byte-identical (SHA-256 `6158bf242fdf9aac9da5692bd4b8055ddad30ad0c9471afbf5b8c5c8802e90b0`, 46 committed records, zero pending); running services were not restarted.

This verifies the actual object-store commit path, not arbitrary network partitions or killed scheduler/frontend recovery. Lost replies are injected at the handler boundary after publication; valid pending journal images emulate loss before terminal persistence. This MinIO run does not cover the later index-recovery increment. The later index-specific MinIO/Ballista verification is recorded in `INDEX_RECOVERY_VERIFICATION.md`; shared frontend ownership and the other scope limits above remain open. See `README.md` for the opt-in command.

## 6. Recommended incremental design

### Step 1 — Preserve and classify outcomes

Keep the current strict version guard and lane ordering initially. Introduce internal outcomes such as:

- `Committed { operation_id, version, affected_rows }`
- `DefinitelyNotCommitted`
- `ConflictRequiresReplan`
- `OutcomeUnknown`

Distinguish worker/execution uncertainty from commit uncertainty. Preserve typed Lance errors internally before DataFusion/Ballista/gRPC flattening. Audit the custom commit wrapper and add fault tests before changing its semantics.

An `OutcomeUnknown` result must not be advertised as safe to resubmit as a new operation.

### Step 2 — Reconcile before allowing conflicting follow-up work

For the current fixed-version DML design, inspect the candidate version and its persisted operation identity/count. A matching commit is success; a competing transaction can establish that this particular fixed-version attempt cannot publish there.

However, **absence now does not prove that an old remote worker cannot commit later**. Before retrying a noncommitted operation or reopening its lane, establish that the old attempt is stopped or fence it at the actual commit boundary. A timeout, a lost heartbeat, or releasing a mutex is not such a fence.

If unresolved, mark/block the table's write lane rather than silently proceeding. An in-memory blocked state is only an incremental safeguard; it must be durable to survive restart.

### Step 3 — Add a small durable operation journal

Persist intent **before** submitting remote work:

- stable logical operation ID and payload/parameter digest;
- immutable target identity / dataset URI, not only a reusable SQL name;
- read version and operation kind;
- submitted job/attempt identities when available;
- terminal outcome / commit version / affected-row count, or unresolved state.

On startup, reconcile unfinished records before accepting conflicting writes. A frontend crash can occur after Lance publication but before recording success, so the journal alone is not sufficient: the commit must carry correlatable evidence.

Client retries need to reuse the same logical operation identity, with payload mismatch rejected. Decide explicitly how to expose this alongside Flight SQL; do not invent an undocumented exactly-once guarantee for standard `CommandStatementUpdate` requests.

A journal may use a durable local store for a deliberately single-node deployment or shared durable storage for multiple frontends; deployment requirements should choose the backend, not the other way around.

### Step 4 — Safely relax selected conflicts

After replay/reconciliation works, allow native rebasing for explicitly tested compatible operations, especially append versus index upkeep. Redesign the fixed-candidate-version replay lookup first. Preserve query snapshot semantics; only replan whole SQL statements under an explicit retry contract.

For multiple frontends, add shared admission/ownership if needed, but remember: an expiring distributed lease is not sufficient unless stale workers are fenced at commit time.

### Step 5 — Add automatic maintenance

Only then add bounded, coalesced background index jobs using the same identity, coordination, and recovery path. Retain manual maintenance commands. Keep garbage collection separate and conservative about in-flight or unknown outcomes.

## 7. Essential fault tests before stronger guarantees

1. Commit succeeds but object-store response is lost: return or reconcile the original success without duplicating rows.
2. Verification reads fail after possible publication: report unknown and preserve potentially live files.
3. Ballista task is replayed after publication but before success delivery: same operation ID returns the original result.
4. Frontend dies after submission / after commit / before recording success: restart reconciles the durable intent.
5. Scheduler dies after a worker commit but before result delivery: table evidence resolves the operation independently of lost scheduler maps.
6. A partitioned worker continues after its owner loses authority: stale commit is fenced or the table stays blocked until resolved.
7. Index build races with append/delete: either correct rebasing or an explicit safe conflict; coverage/search results remain correct.
8. Table is dropped and recreated under the same SQL name: recovery must not apply an old request to the new dataset.
9. History cleanup overlaps unresolved operations: required evidence is retained until recovery is complete.

## Bottom line

Use Lance's existing OCC and outcome verification rather than building a second table transaction engine. Keep Ballista responsible for distributed computation, but make the Lance sink and frontend responsible for durable operation identity and recovery. The immediate next implementation should be a small, testable outcome/reconciliation layer—not automatic retries or a distributed-lock service by default.
