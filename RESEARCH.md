# Apache DataFusion, Ballista, and Lance: technical research

**Research date:** 20 November 2026.
**Method:** review of official documentation, project release reports, tagged source manifests, and published Rust package metadata. No engines were installed, no compatibility build was attempted, and no benchmarks were independently executed. Rolling documentation can describe capabilities newer than a particular release; those distinctions are called out below.

## 1. Executive summary

These projects occupy different layers:

- **Apache DataFusion:** the query engine you embed in an application. It plans SQL/DataFrame queries and executes them over Arrow record batches.
- **Apache DataFusion Ballista:** the distributed scheduler and execution layer around DataFusion. It distributes work across machines and exchanges intermediate results.
- **Lance:** a storage-format and library stack for persistent tables, efficient random access, multimodal data, and indexed retrieval. Its query implementation itself uses DataFusion.

In plain language: **DataFusion computes, Ballista coordinates machines, and Lance stores and retrieves data.**

They can form a coherent architecture, but sharing Arrow is not sufficient to make every release and custom query plan interoperable. The most important implementation finding is a current native Rust dependency mismatch: Lance 14.0.3 depends on DataFusion 54/Arrow 58, whereas Ballista 55.0.0 depends on DataFusion 55 and the observed DataFusion 55.3.0 package uses Arrow 59. A compatible version set and distributed scan integration must be established deliberately. [1–4]

### Recommendation

Start with **DataFusion alone** for custom analytical compute. Add **Lance** where indexed retrieval, random row reads, large binary data, or repeated feature/embedding backfills justify its storage model. Add **Ballista** only after demonstrating a need for distributed batch execution and validating custom-plan transport, correctness, failure recovery, and security boundaries.

For conventional SQL lakehouse analytics with broad tool interoperability as the first requirement, also benchmark Parquet plus an established table format. Lance is not automatically a better replacement for every Parquet workload.

## 2. Scope, governance, and observed versions

| Project | Category | Governance / license | Latest package observed | Relevant dependency facts |
|---|---|---|---|---|
| DataFusion | Embeddable query engine | Apache project; Apache-2.0 | Rust `datafusion` 55.3.0, published 17 Nov 2026 | Arrow `^59.2.0`; MSRV 1.94.0 |
| Ballista | Distributed compute layer | Apache DataFusion ecosystem; Apache-2.0 | Rust `ballista` 55.0.0, published 6 Oct 2026 | DataFusion `^55`; MSRV 1.94.0 |
| Lance | File/table/index/catalog specifications and SDKs | Separate open-source project, not an Apache project; Apache-2.0 | Rust `lance` 14.0.3, published 15 Nov 2026 | DataFusion `^54.0.0`, Arrow `^58.0.0`; MSRV 1.94.0 |

These are **Rust crate versions**, not claims about the latest Python or Java packages. Lance SDK version 14 is not Lance file-format version 14. Ballista release-blog dates and package-publication dates also differ. [1–3]

Current package activity is evidence against treating Ballista as an abandoned historical project. It is not evidence of feature parity with Spark, production suitability for every workload, or a particular support SLA.

## 3. Apache DataFusion

### 3.1 What it supplies

DataFusion is a Rust query-engine toolkit with SQL and DataFrame interfaces, a logical optimizer, a physical planner/optimizer, and a multithreaded execution engine. Apache Arrow is the in-memory columnar representation. Built-in data sources include Parquet, CSV, JSON, and Avro, with extensibility for other sources. [5]

The useful mental model is:

```text
SQL / DataFrame operations
         ↓
Logical plan → logical optimization
         ↓
Physical plan → physical optimization
         ↓
Partitioned execution → asynchronous Arrow RecordBatch streams
```

Optimizations include projection pruning, predicate and limit pushdown, expression simplification, subquery rewrites, join selection, and enforcement of required sorting and partitioning. Actual effectiveness depends on source statistics, source pushdown support, and the query. [6]

### 3.2 The extension interfaces that matter

- **`TableProvider`:** table schema, capabilities, statistics and scan planning; the natural boundary for a new table format or service.
- **`ExecutionPlan`:** physical operators, output ordering/partitioning and execution requirements.
- **`SendableRecordBatchStream`:** asynchronous production of result batches.
- **Optimizer rules:** custom logical or physical transformations.
- **Function registries:** scalar, aggregate, and window functions.
- **Catalog and runtime/object-store integration:** application-specific discovery and storage access.

The key execution boundary is `TableProvider::scan()` producing a plan, `ExecutionPlan::execute()` constructing a stream per partition, and polling that stream doing the actual work. Avoid substantial I/O or computation in planning. Correct partitioning and ordering metadata can eliminate redundant exchanges or sorts; incorrect metadata can produce incorrect answers. [6]

Filter pushdown must distinguish:

- **Exact:** the source fully enforces the predicate.
- **Inexact:** the source prunes some data but DataFusion must still apply the predicate.
- **Unsupported:** DataFusion handles the predicate itself.

Advertising Exact merely because an index or zone map prunes candidates is a correctness bug if false-positive rows remain. [6]

### 3.3 What you still need to build

DataFusion is not, by itself, a complete database service. An application generally still owns persistent catalog policy, authentication and authorization, tenant admission control, operational APIs, deployment, observability, transactional storage, and any distributed scheduling.

SQL syntax support must not be confused with durable storage capabilities. For example, the DataFusion 55 release added `MERGE INTO` planning and a `TableProvider::merge_into` hook, but the release announcement explicitly says built-in providers do not implement that hook. Update/delete/write support is provider-specific. [7]

Likewise, asynchronous streaming of batches does not automatically provide a complete event-streaming platform with checkpoints, watermarks, and end-to-end exactly-once semantics.

### 3.4 Performance and engineering implications

**Strengths:** columnar/vectorized processing; native Rust embedding; parallel local execution; Arrow interoperability; source-aware optimization; customization without implementing an entire SQL engine.

**Costs:** fast-moving APIs; dependency alignment; compilation and integration work; source-specific tuning; spills and memory budgets; responsibility for surrounding database/service functionality.

The project recommends extension APIs rather than maintaining a substantial fork, because internal changes make forks expensive to track. Public APIs also change across releases. [8]

The 55 release highlights range partitioning, TopK runtime pruning, nested Parquet leaf pruning, optimizer improvements and spill-path work. These make DataFusion a serious analytical engine, but project ClickBench and microbenchmark results do not establish universal superiority over DuckDB, ClickHouse, Spark, or other engines. [7]

## 4. Ballista

### 4.1 Architecture

```text
Rust / Python / SQL client
             ↓
Scheduler: query planning, stage DAG, task assignment, runtime statistics
             ↓
Executors: DataFusion plans over assigned partitions
             ↕
Local shuffle files + Arrow Flight data exchange
```

Control messages and plans use protobuf/gRPC. Execution data uses Arrow; shuffle files use Arrow IPC. Executors register capacity, receive tasks and report heartbeats/status. Docker and Kubernetes are deployment options, not substitutes for recovery testing or resource planning. [9]

The current architecture uses **multi-partition tasks**: one task can execute a slice of partitions on an executor, allowing shared DataFusion state within the task. A custom scan must respect the mapping between global partitions and task-local partition indices. [9, 12]

### 4.2 Its defining trade-off: staged shuffle

Ballista materializes stage output to executor-local storage. Under the documented scheduler, downstream stages wait for the entire upstream stage to finish. Consumers read the resulting files locally or through Arrow Flight. [10]

**Benefits:**

- Producers and consumers need not occupy cores simultaneously.
- Intermediate data can exceed RAM, provided adequate local storage and spill paths exist.
- Finished stages provide exact row/byte statistics for adaptation.
- Materialized outputs support selective recomputation in implemented recovery paths.

**Costs:**

- Intermediate bytes are written and read again.
- Stage barriers amplify straggler and skew effects.
- Small interactive queries pay relatively high fixed scheduling/shuffle overhead.
- Executor scratch capacity, throughput and cleanup become first-class operational concerns.
- This staged model does not support unbounded continuous input as-is.

“Materialized” is not equivalent to “replicated” or “survives losing the executor disk.” Lost local outputs must be regenerated. [10]

### 4.3 Adaptive Query Execution and recovery caveat

The Ballista 55 announcement says AQE is now default. It uses measured stage results to improve later planning, including join decisions; the release also adds multi-partition task defaults, Flight SQL, and durable event logging/history tooling. [11]

However, official rolling documentation is internally important to read carefully:

- The shuffle-design page describes partial re-execution after lost executors or fetch failures.
- The architecture page explicitly lists **executor failure handling on the AQE path** as an outstanding limitation, issue #1986, and calls the adaptive path happy-path coverage.

Therefore, a defensible conclusion is: **Ballista has recovery mechanisms, but do not infer complete recovery on every planner mode—especially the default adaptive path.** Verify the exact release and fault scenario. Static-mode behavior is not proof of adaptive-mode behavior. Durable event logs also do not prove scheduler restart/resume of running jobs. [9–11]

### 4.4 Security and SQL frontend limitations

Current official Flight SQL documentation warns that Ballista ships **no built-in credentials/authentication configuration that makes the cluster a secure multi-tenant boundary**. The default frontend accepts clients; an application can supply an authenticator, but other APIs on the same port do not all check its token. The documentation explicitly says to keep the scheduler port on a trusted network even with an authenticator. It also documents a result-ticket proxy address-validation concern. [13]

Flight SQL is optional at build time and runtime. The documented service uses plain gRPC unless deployment infrastructure adds encryption. The current frontend also documents:

- No bound prepared-statement parameters.
- No Flight SQL transaction/savepoint support.
- No SQL write path through this frontend.
- No effective query cancellation through this frontend's current query-information flow.
- Query-information requests wait for completion, which can trigger client timeouts.

These are **frontend-specific limitations**, not a claim that Ballista's native scheduler has no cancellation API or that every native write API is unavailable. [9, 13]

### 4.5 What benchmark evidence actually says

The Ballista 55 project release report gives this TPC-H SF1000 comparison over Parquet in S3 with 32 executors, each 8 vCPUs and 64 GiB:

| Engine | Reported total elapsed time |
|---|---:|
| Ballista | 502.4 s |
| Spark 4.1.3 | 898.2 s |
| Comet 1.1.0 | 455.1 s |

That is about 1.79× faster than the reported Spark run and about 10% slower than Comet. **It is project-reported evidence, not an independent result.** Configuration differed: Spark/Comet used more tasks per executor, and Comet had additional off-heap memory. The Ballista 502.4 s figure used a corrected benchmark runner declaring date partition columns; the release runner produced 571.6 s. The comparison is promising but not a universal engine ranking or a drop-in Spark-compatibility guarantee. [11]

## 5. Lance

### 5.1 What “Lance format” now includes

Modern Lance documentation describes multiple independent layers: **file container and encodings, table metadata/transactions, index formats, and catalog/namespace interfaces**. Do not conflate those with LanceDB, the database product built around Lance. Lance also provides Rust, Python, and Java libraries. [14, 15]

The Python distribution is `pylance`, imported as `lance`; this differs from the `lancedb` client and the unrelated Microsoft Pylance language tooling. [15]

### 5.2 File format and why random access differs from Parquet

Parquet organizes column chunks within row groups. Lance's modern file layout does not have Parquet-style row groups: columns have independent pages, with metadata describing byte locations and encodings. Large storage pages can still support partial-page reads when the encoding allows them. [16]

This targets a common AI retrieval sequence:

```text
Search index → a small set of row IDs → fetch vectors/text/blobs for those rows
```

It also suits shuffled training samples. A format optimized only for large sequential scans can incur substantial read/decode amplification for those accesses.

Lance separates structural encoding from compression. Mini-block layouts bound the amount that must be decoded for small values; full-zip layouts make larger individual values addressable; blob layouts place large payloads out of line and allow deferred fetching. Metadata/search caching matters, so warm and cold random access are different workloads. [16, 17]

Important nuance: **Arrow-native does not mean the persistent file is just Arrow IPC, or that every disk read, compressed value and network transfer is zero-copy.** Parsing, decompression, buffer construction and transport can still cost CPU and memory copies.

### 5.3 Table layer, MVCC, and evolution

A dataset version has an immutable manifest referencing schema, fragments, data files, deletion information and indexes. A fragment can reference different files for different columns, enabling vertical evolution as well as horizontal appends. [18]

Consequences:

- Appends can preserve existing files.
- A new computed embedding column can be written without rewriting all older columns.
- Dropping a column can be metadata-only initially.
- Type conversion may rewrite that column rather than the whole table.
- Old versions support time travel while their referenced data is retained.

Backfilling still writes the new values; it is not free computation or literally zero writes. Schema evolution can conflict with concurrent appends and other writes. [19]

Lance uses optimistic concurrency: prepare files, attempt an atomic version commit, then rebase/retry or reject conflicts. Storage must provide the required conditional creation/rename behavior, or a suitable commit mechanism must supply it. Verify this on the actual object store, especially an S3-compatible implementation. [20]

**Transaction boundaries and caveats:**

- Table-version atomicity is not general multi-table database transactions.
- The manifest's primary-key declaration is explicitly unenforced. It is not a unique constraint.
- The transaction specification describes serializable histories, but newer composite transaction semantics also explicitly distinguish snapshot isolation without read assertions. Do not promise serializable arbitrary read-modify-write logic just because commits receive sequential versions.
- Data overlay files described in the table specification are experimental and explicitly not yet supported in a library; a specification is not shipping feature evidence. [18, 20]

### 5.4 Indexes and search

Index structures are separate immutable data, referenced by table metadata. Categories include scalar structures such as B-tree/bitmap/zone maps, full-text indexes, vector indexes, and internal row-resolution structures. Indexes can load lazily and progressively. [21]

Vector search supports exact distance evaluation without a usable index and ANN with IVF-based and HNSW-containing index families. Compression and candidate selection affect recall. Search breadth/probes and refinement trade latency and I/O for retrieval quality. Measure **Recall@k against exact search**, not latency alone. [22]

Two particularly important correctness/operations details:

1. **Pre-filter versus post-filter:** selecting top-k first and filtering afterward may return fewer than k matching rows. Pre-filtering restricts candidates before top-k, but does not make ANN exact.
2. **New data:** appending does not automatically put new rows into an existing vector index. The normal query path combines indexed search with an exact scan of unindexed data. Results remain visible, but latency can worsen until index maintenance catches up. Options that deliberately skip unindexed rows change that coverage contract. [22]

Compaction changes physical row locations, so index maintenance must remap references, rebuild coverage or use an appropriate indirection scheme. This is a real maintenance cost, not merely an implementation detail. Some stable-row-ID/index features in the rolling specification remain experimental. [21]

### 5.5 Compatibility and lifecycle

File versions, encodings, table feature flags, index versions, and SDK versions are distinct compatibility dimensions.

Current file-version documentation identifies 2.3 and `next` as unstable, with no compatibility guarantee. `stable` resolves according to the SDK release; explicitly pin storage versions for deterministic mixed-client operation. Stable-format promises do not mean every old reader understands future encodings, feature flags, or bug fixes. The documentation lists a concrete FixedSizeList all-null-inner-values compatibility caveat requiring reader 11.1.0 for affected newer writes. [23]

Operational maintenance includes file compaction, index optimization/retraining, and old-version cleanup. Retention enables rollback and reproducibility but consumes storage. Dropping a column does not erase its bytes from retained files; compaction plus cleanup can make removal permanent. Keep a rollback window and account for long-running readers and tagged snapshots. [19]

## 6. How they fit together—and where integration gets difficult

### 6.1 A plausible architecture

```text
Application/API
  ├─ authorization, admission control, catalog policy
  ├─ DataFusion SQL / DataFrame planning
  │      └─ Lance TableProvider / scan nodes
  └─ optional Ballista distribution
           ├─ scheduler: stage planning and task assignment
           └─ executors: compatible DataFusion + Lance integration
                         ↓
              Lance manifests, data and indexes on storage
```

Lance officially documents a Rust `lance::datafusion::LanceTableProvider` and a Python FFI table-provider integration. This establishes a supported **local integration path** for compatible versions. It does not establish that an arbitrary SQL expression triggers ANN or full-text index pushdown, or that Ballista can serialize those scans out of the box. Inspect plans and test supported predicates. [24]

### 6.2 Current dependency mismatch

| Component | DataFusion line | Arrow line |
|---|---|---|
| Observed DataFusion 55.3.0 | 55 | 59 |
| Observed Ballista 55.0.0 | 55 | Through its compatible DataFusion dependencies |
| Observed Lance 14.0.3 | 54 | 58 |
| Ballista tagged 54.1.0 source manifest | 54 | 58.3 |

The tagged Ballista 54.1.0 manifest confirms a **candidate alignment path** with Lance's DataFusion/Arrow major versions. It is not a tested complete bill of materials: other dependencies, features, custom operators and protocol details must still be checked. Choosing Ballista 54 also means the Ballista 55 feature/default/security descriptions cannot simply be carried backward. [1–4]

Rust can resolve multiple dependency major versions simultaneously, but `TableProvider` and Arrow types from different major crate instances are different Rust types. “Cargo accepts both” does not mean direct native trait interoperability.

Possible approaches:

- Select and lock mutually compatible releases.
- Port the Lance adapter to the desired DataFusion line and maintain that port.
- Introduce an explicitly tested IPC/FFI/service boundary; do not assume any FFI interface is universally version-independent.

### 6.3 Distributed integration checklist

Before claiming Ballista + Lance works:

1. Serialize/deserialize all custom provider/plan nodes using the appropriate logical/physical codecs.
2. Install compatible codecs, functions, scan implementations and configuration on client, scheduler and workers.
3. Handle task-local partition slicing correctly for custom physical nodes. Rolling Ballista documentation explicitly warns about duplicate/missing partitions if custom nodes retain global per-partition state without a resolver.
4. Ensure every worker can access the same storage and credentials; a client-local path is not automatically shared.
5. Pin the Lance snapshot/version consistently across all tasks, especially during concurrent writes or retry.
6. Confirm pushdown and index use with physical plans and I/O metrics.
7. Treat distributed writes as a separate project: retries, idempotency, task output ownership and table commit coordination require explicit design.
8. Test top-k merging and filter semantics for distributed retrieval. Parallel scans do not automatically yield a correct distributed ANN protocol.

Ballista's extension documentation provides codec composition and partition-slicing mechanisms, including the requirement that ordered codec lists match across participants. [12]

## 7. Decision matrix

| Need | Best starting point | Important qualification |
|---|---|---|
| Embed SQL in a Rust product | DataFusion | You own surrounding service/database features |
| Query ordinary Parquet files | DataFusion | Use real query/data-layout benchmarks |
| Read a few arbitrary rows or sampled training batches | Lance | Measure cold object-store access and metadata costs |
| Store vectors, text, images/audio/video payloads | Lance | Check exact blob/type/index support in chosen SDK |
| Repeated embedding/feature-column backfills | Lance | Writes new columns; concurrent schema changes need coordination |
| Distribute large DataFusion batch queries | Ballista | Validate codecs, spills, scratch storage and recovery |
| Very low-latency distributed interactive queries | Evaluate alternatives as well | Staged-shuffle latency is structural |
| Replace all Spark jobs | Not established by this stack | Ecosystem, APIs, connectors and semantics need separate migration work |
| General OLTP with enforced relational constraints | Not this stack by default | Storage/query primitives are not a full transactional DB |
| Unbounded stream processing | Not Ballista's staged model | DataFusion streaming batches alone are not a full streaming platform |
| Broad cross-engine lakehouse interchange | Benchmark Parquet/table-format alternatives | Lance integrations vary; advertised support is not capability parity |

## 8. Practical validation plan

Use a small, representative proof of concept before committing architecture.

### A. Compatibility and query correctness

- Lock the entire Cargo dependency graph, storage version and index features.
- Build the local Lance provider first; then the distributed plan path.
- Test nulls, nested columns, strings, timestamp/time-zone/decimal behavior, deletes, joins, aggregates, filters and limits.
- Compare local and distributed outputs with canonical ordering/checksums.
- Force many partitions and low partitions-per-task to expose slicing bugs.
- Query one pinned snapshot while appends, index updates and compaction occur.

### B. Performance

Benchmark separately:

- Full scans and grouped aggregation.
- Selective scalar-index reads and random row `take` workloads.
- Vector ANN at a fixed Recall@k target, including selective metadata filters.
- Feature-column backfills.
- Large joins and shuffle-heavy batch queries.
- Mixed query and append/update traffic.

Report p50/p95/p99 latency, throughput, CPU, peak process RSS, spill and shuffle bytes, local disk utilization, object-store requests/bytes, index build time, index coverage, and total infrastructure cost. Separate cold/warm caches and local/object storage. Keep hardware, data, concurrency, SQL semantics and retrieval quality comparable.

### C. Reliability and deployment

Inject executor loss mid-stage, shuffle-file loss/fetch failure, scheduler restart, task retries, cancellation/disconnect, disk exhaustion and object-store throttling. Run both AQE and static modes where relevant. Verify no duplicated writes, consistent snapshots and bounded orphaned files. Check network isolation, TLS termination, authentication/authorization coverage and credential handling.

These are **recommended tests not executed in this research**. Their pending execution is distinct from source-documented gaps such as AQE failure-handling limitations, Flight SQL restrictions, and unstable Lance formats.

## 9. Structured conclusion

**Decision:** strong components worth evaluating together, but not an approved turnkey distributed database stack. Prefer incremental adoption and a locked, validated compatibility set.

**Material findings:**

1. Different layers, not interchangeable databases.
2. DataFusion is the primary compute building block; its extension interfaces are preferable to a fork.
3. Ballista's staged shuffle favors large batch execution but increases interactive overhead; adaptive-mode failure recovery needs explicit validation.
4. Lance's distinctive value is random access, multimodal payloads, indexed retrieval and vertical data evolution—not blanket superiority to Parquet.
5. Current latest observed Lance/Ballista native dependencies do not align.
6. Current Flight SQL deployment requires a trusted-network security model; frontend authentication alone is not a complete cluster boundary.

**Unresolved:** exact production workload, scale/concurrency/SLOs, preferred SDK, object-store commit semantics, compatible package lockfile, distributed Lance codec/slicing implementation, fault recovery and cost/performance results.

**Limitations:** primary-source desk research only; no compiled integration, independent benchmark, security audit, complete connector inventory, or production certification. Rolling docs sometimes disagree or move ahead of releases.

**Coverage:** architecture, interfaces, versions/dependencies, execution and shuffle, storage layouts, transactions/evolution, indexes/search semantics, interoperability, deployment/security, benchmark interpretation, alternatives and validation.

## Sources

All accessed 20 November 2026; prefer versioned artifacts when implementing.

1. DataFusion package and dependency metadata: https://crates.io/crates/datafusion
2. Ballista package and dependency metadata: https://crates.io/crates/ballista
3. Lance package and dependency metadata: https://crates.io/crates/lance
4. Ballista 54.1.0 tagged workspace manifest: https://raw.githubusercontent.com/apache/datafusion-ballista/54.1.0/Cargo.toml
5. DataFusion overview: https://datafusion.apache.org/
6. DataFusion custom table providers and execution model: https://datafusion.apache.org/library-user-guide/custom-table-providers.html
7. DataFusion 55 release report: https://datafusion.apache.org/blog/2026/08/25/datafusion-55.0.0/
8. DataFusion extension/fork guidance: https://datafusion.apache.org/contributor-guide/architecture.html
9. Ballista architecture and AQE limitations: https://datafusion.apache.org/ballista/contributors-guide/architecture.html
10. Ballista shuffle design and trade-offs: https://datafusion.apache.org/ballista/contributors-guide/shuffle.html
11. Ballista 55 release report and benchmark methodology: https://datafusion.apache.org/blog/output/2026/10/03/datafusion-ballista-55.0.0/
12. Ballista extension codecs and custom partition slicing: https://datafusion.apache.org/ballista/user-guide/extending-components.html
13. Ballista Flight SQL security and limitations: https://datafusion.apache.org/ballista/user-guide/flightsql.html
14. Lance format overview: https://lance.org/format/
15. Lance repository and SDK overview: https://github.com/lance-format/lance
16. Lance file container specification: https://lance.org/format/file/
17. Lance encoding strategy: https://lance.org/format/file/encoding/
18. Lance table specification: https://lance.org/format/table/
19. Lance data/schema evolution and cleanup: https://lance.org/guide/data_evolution/
20. Lance transaction specification: https://lance.org/format/table/transaction/
21. Lance index specification: https://lance.org/format/index/
22. Lance vector search and maintenance: https://lance.org/guide/vector_search/
23. Lance file versioning and compatibility caveats: https://lance.org/format/file/versioning/
24. Lance DataFusion integration: https://lance.org/integrations/datafusion/
