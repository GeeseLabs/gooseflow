# RFC-0001: GooseFlow — Incremental Flow Tables over Apache Iceberg

- **Status**: Draft v1
- **Date**: 2026-12-15
- **Repository**: `GeeseLabs/gooseflow`

> **Historical Note:** Sections in this RFC referencing the legacy standalone crates (`gooseflow-zset`, `gooseflow-engine`) and `gooseflow inspect --metrics` reflect the initial prototype architecture. The current implementation uses the Flock Client architecture (`gooseflow-cli`, `gooseflow-flock`, `gooseflow-plan`) with operator commands `gooseflow flock status`, `pause`, `resume`, and `recompute`.

### Managed publication

GooseFlow jobs send `write_origin = {"managed": "gooseflow"}` by default
(or `"override"` under authorized cross-manager `MAINTAIN --override-ownership`,
and `"adhoc"` for unmanaged origins) so a server that enforces managed writes
can authorise them.

Both lineage and watermark commits check the prior metadata before writing.
An absent or blank owner is adopted in the same conditional metadata commit.
An existing GooseFlow owner is preserved. Any other manager blocks the write.

## 1. Motivation & Product Contract

Modern open lakehouses can already ingest transactional changes into Apache Iceberg in near real time (e.g., PostgreSQL logical replication via Postberg) and run fast analytical queries over Iceberg snapshots (e.g., GooseDB). What is missing is a clean, open-storage **declarative incremental materialization layer** with Flow Table ergonomics:

```sql
CREATE FLOW TABLE order_revenue
  FRESHNESS = '30s'
  REFRESH_MODE = AUTO            -- AUTO | INCREMENTAL | FULL
  INITIALIZE = ON_CREATE
AS
SELECT
  o.order_id,
  o.cust_id,
  COUNT(*) AS item_cnt,
  SUM(l.price_cents * l.qty) AS rev_cents,
  SUM(l.price_cents * l.qty)::DOUBLE / COUNT(*) AS avg_price
FROM orders o
JOIN lineitem l ON o.order_id = l.order_id
WHERE o.status = 'OPEN'
GROUP BY o.order_id, o.cust_id;
```

### Core Invariants

1. **Pure Apache Iceberg v2/v3 Targets**: Target Flow Tables are standard Iceberg tables (Parquet data files with explicit Iceberg `field_id` metadata + v2 Position Delete files or v3 Puffin Deletion Vectors). Downstream readers need zero custom plugins.
2. **Atomic Snapshot Watermarks**: Every target Iceberg snapshot atomically embeds the consumed upstream watermark vector (`gooseflow.upstream_watermarks`), aligned root cut (`gooseflow.root_cut`), query fingerprint (`gooseflow.query_hash`), and refresh mode (`gooseflow.refresh_mode`) inside the Iceberg snapshot summary committed via non-overwriting catalog CAS. Local state is a disposable acceleration cache; Iceberg metadata is always the single source of truth.
3. **Cascading Flow Table DAGs**: A Flow Table may reference one or more upstream Flow Tables. The scheduler refreshes the DAG in topological order using the exact same Iceberg snapshot-lineage protocol.
4. **Compaction preserves logical rows** but can change physical row locations. A compaction-only refresh can advance watermarks without recomputation only for an invariant query with valid metadata.
5. **Standard SQL Contract with GooseDB**: Model bodies are standard SQL by default; ScopeQL pipelines are an Experimental alternative that GooseFlow lowers to standard SQL when the pipeline is linear. Every snapshot-pinned read GooseFlow emits uses GooseDB's canonical `<table> AT (VERSION => <snapshot_id>)` (one helper, `pin_relation_at_version`, owns the format), publication uses `CREATE OR REPLACE TABLE ... USING ICEBERG [WITH (...)] AS`, views use `CREATE OR REPLACE VIEW ... WITH (...) AS`, and delegated re-clustering uses `OPTIMIZE TABLE <table>`. Legacy `VERSION AS OF` / `TIMESTAMP AS OF` in model SQL is rejected during validation; an explicit `AT (...)` pin in model SQL is kept as written and the model refreshes with `FULL`.

---

## 2. Three-Layer Decoupled Architecture

```text
Source Iceberg Tables (CDC / Batch / Upstream Flow Tables)
   │
   ▼
[1. Iceberg Changelog Extractor]  ── snapshot lineage (from_snap, to_snap] ──▶ Z-Set ΔS
   │
   ▼
[2. AUTO Cost & Operator Planner]
   ├── NOOP (unchanged / safe compaction)        ──▶ Watermark advance only
   ├── INCREMENTAL (supported ops & churn <= θ)  ──▶ [3a. DBSP Z-Set Engine + Indexed State]
   └── FULL (unsupported op / overwrite / churn) ──▶ [3b. Vectorized Full Refresh]
   │
   ▼
Target Iceberg v2/v3 Table (Data Files + Position Deletes/DVs + Atomic Watermark Summary)
```

### 2.1 Layer 1: Iceberg Snapshot Lineage → Exact `Z`-Set Changelog

#### Source watermarks and metadata

Each declared source supplies one `SourceDeltaSummary`. Its `from_watermark: Option<SourceWatermark>` represents the last committed consumption. Its required `to_watermark: SourceWatermark` describes the current Iceberg table. An absent or null Iceberg `current-snapshot-id` maps to `Empty`. A concrete snapshot with zero visible rows still has a snapshot ID.

| State | Rust | Planner JSON | Target snapshot summary (`gooseflow.watermark.<source>`) |
| --- | --- | --- | --- |
| Never consumed | `None` (start only) | `null` | Key absent |
| Initialized without a current snapshot | `Empty` | `"Empty"` | `empty` |
| Concrete snapshot | `Snapshot(42)` | `{"Snapshot":42}` | Decimal ID `42` |

For example, the first append after consuming a snapshot-less table has `"from_watermark":"Empty"`, `"to_watermark":{"Snapshot":1}` and `"operations":["Append"]`. Replace numeric `from_snapshot_id` and `to_snapshot_id` fields with tagged snapshot values in `from_watermark` and `to_watermark`. A null start remains uninitialized. Never use a numeric sentinel for an empty source.

| Transition | Required handling |
| --- | --- |
| Uninitialized → `Empty` or snapshot | Initialize by full scan (`InitialLoad`), including committing the empty watermark. No prior history is required. |
| `Empty` → `Empty` or same snapshot ID | No operations, zero `delta_rows` and zero `touched_files`. Eligible for `NOOP` after checking metadata. |
| `Empty` → snapshot or snapshot → different snapshot | Require a nonempty operation history. Apply normal mode and cost rules, including for the first append. |
| Snapshot → `Empty` | Force a full refresh even with no operation history. Strict incremental mode rejects the reset. |

The extractor checks metadata independently of snapshot ancestry. It must compare the schema used for the last successful refresh with the current schema, even at equal watermarks. Persist the consumed schema identity with the watermark when needed to make this comparison after restart. Set `metadata_invalidation` to `"SchemaBreaking"` for incompatible changes or `"ForceFullRefresh"` if metadata safety cannot be established. Otherwise use `null`. A metadata-only change leaves `operations` empty and both change counters zero. Successful recomputation must record the new metadata identity even when the snapshot ID stays the same.

#### Snapshot operations

For concrete endpoints GooseFlow walks the snapshot ancestry chain `(from_snap, to_snap]` through Iceberg manifest lists and manifests to emit exact integer-weighted multisets (`Z`-sets, `weight ∈ ℤ`, typically `+1` / `-1`). From `Empty`, start with no visible rows.

| Upstream Snapshot Operation | Manifest Signal | Changelog Extraction | Complexity |
| --- | --- | --- | --- |
| **Append (`append`)** | `ADDED` data files only | Emit each visible added row with `w = +1` | Scan added data |
| **MoR Update/Delete (`overwrite` or `delete`)** | Changed delete files or DVs, optionally added data files | Emit visible added rows and the net visibility changes on retained files as defined below | Resolve deletes at both endpoints and read affected rows |
| **Compaction (`replace`)** | `summary.operation == "replace"` | Emit zero logical delta. Subsequent changes use the post-compaction layout | No logical row scan. Check plan invariance before skipping recomputation |
| **Full Overwrite / Truncate / Unsafe Lineage** | `DELETED` data files without matching deletes or non-linear ancestry | Emit `FullOverwrite` or `ForceFullRefresh` | Safe fallback — never silently diverges |

#### Net row visibility for Iceberg v2 and v3

For each affected data file retained across the interval, compute `effective_deletes(file, snap)` independently at both endpoints. This is the **set of hidden row positions** under [Iceberg's scan rules](https://iceberg.apache.org/spec/#scan-planning), including file identity, partition and data sequence number applicability. Union overlapping v2 Position Deletes by position. In v3 an applicable [Deletion Vector](https://iceberg.apache.org/spec/#deletion-vectors) supersedes position deletes for that file and includes earlier deletes merged by the writer. In either version include positions matched by applicable equality deletes.

```text
Δ_deleted(file) = effective_deletes(file, to_snap) \ effective_deletes(file, from_snap)
Δ_restored(file) = effective_deletes(file, from_snap) \ effective_deletes(file, to_snap)
```

Emit the pre-image with weight `-1` once per position in `Δ_deleted` and the newly visible row with weight `+1` once per position in `Δ_restored`. For example, a replacement DV changing `{4}` to `{4, 9}` retracts only position `9`. The same rule applies if two v2 delete files both reference position `4`. Deduplicate positions within each file before consolidating row values so equal rows at distinct positions retain their multiplicity.

For a multi-snapshot interval, apply these rules to each parent and child in order and consolidate the resulting logical deltas. A `replace` contributes zero and establishes the physical baseline for the next transition. Never compare positions across different data files. On an insertion, count only rows visible in the added file at that transition.

If exact visibility differences or required row images cannot be established, the extractor **must discard the partial delta and emit `ForceFullRefresh`** for the interval. Examples include expired prior manifests or DV lineage, ambiguous file identity, and equality deletes without recoverable pre-images.

**Format Invariant**: Every Parquet data file and position-delete file written by GooseFlow MUST carry explicit Parquet `field_id` metadata (including Iceberg reserved delete field IDs `file_path = 2147483546` and `pos = 2147483545`) so external engines (`GooseDB`, `DuckDB`, `Spark`) resolve columns by ID rather than position.

### 2.2 Layer 2: Narrow, Provably Exact DBSP `Z`-Set Kernel

GooseFlow models relational deltas as elements of the abelian group of `Z`-sets (`row -> i64` weight, with zero weights automatically cancelled):

1. **Stateless Linear Operators** (`Filter σ`, `Project π`, `UNION ALL`):
   - `Δ(σ_p(R)) = σ_p(ΔR)`, `Δ(π(R)) = π(ΔR)`, `Δ(R ∪+ S) = ΔR + ΔS`. Zero persistent state.
2. **Linear Aggregations** (`COUNT`, `SUM`, `AVG`):
   - `AVG` decomposes into exact `(sum, count)` group accumulators.
   - When a group's post-delta `count == 0`, GooseFlow emits a target Position Delete / DV retracting the group completely.
   - Group state tracks `(accumulators, current_target_file_path, current_target_row_pos)` so updating `k` groups writes only `k` targeted delete entries plus a small new Parquet file.
3. **Bilinear Equi-Join** (`A ⋈ B`):
   - Exact DBSP identity:
     `Δ(A ⋈ B) = (ΔA ⋈ B_prev) + (A_prev ⋈ ΔB) + (ΔA ⋈ ΔB)`
   - Maintained over key-indexed local state (reconstructible from Iceberg snapshots at any time). Phase 1 prioritizes star-schema joins (large append/MoR fact table joined to bounded dimension tables) and single-table filter/project/linear-agg pipelines.
4. **Explicitly Deferred from Incremental Kernel (`AUTO -> FULL`)**:
   - Arbitrary `WINDOW` functions (`ROW_NUMBER`, `RANK`, frame aggregates), retractable `MIN`/`MAX` under deletes, `TOP-K`, and non-decorrelated subqueries.
   - Keeping these on the full-refresh path preserves a tiny, auditable, formally verifiable DBSP core while guaranteeing 100% SQL coverage.

#### Determinism and compaction invariance

All queries must yield a deterministic multiset for fixed declared inputs and metadata. Callers must account for all dependencies, including dependencies inside opaque SQL. Volatile expressions or untracked external inputs violate this contract.

`Scan`, `Filter`, `Project`, `UnionAll`, `EquiJoin`, `LinearAggregate`, `Window`, `TopK` and `NonRetractableAggregate` operate purely on logical user rows. Their results must be independent of file layout and scan order, including deterministic tie-breaking where ties affect output. A structured node is compaction-invariant exactly when all its inputs are invariant. This property is separate from incremental support.

Use `OpaqueSql` for deterministic expressions that depend on physical layout or cannot be represented by structured operators. For example, `{"OpaqueSql":{"sql":"SELECT _file, _pos FROM sales"}}` defaults to `compaction_invariant: false`. The caller may set the flag to `true` only after proving exact multiset parity under physical rewrites. The planner never infers that proof from SQL text. A sale may move from `(a.parquet, 7)` to `(b.parquet, 2)` with zero logical churn. Even one such opaque subtree without proof makes `LogicalPlan::is_compaction_invariant()` false for the whole plan.

#### Phase 1a in-memory contract

The kernel consolidates equal keys on insertion and removes zero weights. `distinct` maps positive weights to one and all other weights to zero. Its delta compares the old and new signs only for changed keys. Weight arithmetic uses checked `i64` operations and sums use checked `i128` operations. An overflow returns an error, including when it occurs in an intermediate product.

**Atomicity is local to each operator call.** An error leaves that operator unchanged. A successful `step` advances its indexes or group totals immediately. If applying its output then overflows, the target remains unchanged while the upstream operator has advanced.

The executor must stage operator state and target changes together, for example on clones. After all downstream applications succeed, commit the target and watermark vector together via catalog CAS, then publish the staged cache. Discard staged state on failure. An in-place executor must restore every affected operator and output from a common committed checkpoint before retrying. After a CAS conflict or uncertain commit, read the authoritative target snapshot and its watermarks to determine what remains to replay.

Grouped aggregates accept a measure function and emit the exact `(count, sum)` pair. An update retracts the previous output and inserts its replacement. Identical outputs cancel. A final count of zero removes the group, while a negative count or a nonzero sum at zero count rejects the batch. Callers supply valid row retractions because group totals cannot establish row membership. Only the optional AVG display projection uses floating point.

### 2.3 Layer 3: `REFRESH_MODE = AUTO` Cost Model

Empirical PoC benchmarking demonstrated why **"DBSP everywhere" is an anti-pattern on Iceberg**:

1. **MoR Old-Row Re-Read Tax**: Iceberg v2 Position Deletes and v3 DVs identify positions. Resolving net visibility requires both endpoint delete sets, and missing pre-images require reading affected data files. If updates scatter randomly across an unpartitioned single-file table, a 5% update touches 100% of files and costs more than a vectorized full scan.
2. **State Maintenance Tax**: Updating join/group indices and emitting target delete files adds fixed overhead per affected key.
3. **Read Amplification Tax**: Frequent incremental snapshots create small data/delete files that must be periodically merged via `operation = replace` compaction.

The planner evaluates the following `AUTO` rules in order.

- Initialization, metadata invalidation, unsafe lineage or a `replace` affecting a plan without proof of invariance → **`FULL`**.
- All sources unchanged, or only compactions for an invariant plan → **`NOOP`**.
- Query contains non-incremental operators → **`FULL`**.
- Base input bytes `< B_min` (default `64 MiB` in production; configurable for testing) → **`FULL`**.
- Estimated `touched_files / total_files > θ_f` (default `0.30`) or row churn `ρ = |Δ| / |Base| > θ_r` (append default `0.20`, MoR default `0.05`) → **`FULL`**.
- Otherwise → **`INCREMENTAL`**.

#### Phase 1a scheduling and decision precedence

The DAG resolves named dependencies against declared base tables and Flow Tables. Kahn's algorithm chooses the lexicographically first ready Flow Table at each step. A cycle diagnostic follows direct dependencies back to the first repeated table.

The planner validates every source before making a decision. Contradictory data history at equal watermarks returns `PlanError::InvalidLineage` even if metadata also changed. A missing history for an initialized source advancing to a concrete snapshot returns `PlanError::MissingOperations`.

The Rust and JSON ratio limits in `AutoThresholds` use whole basis points. The defaults for `max_touched_file_bps`, `max_append_churn_bps` and `max_merge_on_read_churn_bps` are 3000, 2000 and 500 respectively. To migrate a `*_ratio` field, change the suffix to `_bps` and multiply its value by 10000. For example, `max_append_churn_ratio = 0.20` becomes `max_append_churn_bps = 2000`. The `min_base_bytes` field stays in bytes.

Deserialization, DAG construction and planning validate every ratio limit in `0..=10000` in all modes, including initialization and `NOOP`. The planner tests `changed × 10000 > total × limit_bps` using `u128` products for exact comparisons across the full `u64` counter range.

1. Explicit `INCREMENTAL` rejects unsupported operators and forced full scans with a structured error, even before checking for a logical change.
2. `AUTO` and `FULL` recompute on metadata invalidation, a reset to `Empty`, `FullOverwrite` or a `ForceFullRefresh` signal. Any `Replace` in any source history forces `Full` with reason `CompactionSensitivePlan` for a non-invariant query unless another safety condition already forced a full scan.
3. Initialize unconsumed sources by full scan. Otherwise, if every source is unchanged, return `NOOP` even for opaque SQL that passed the mode checks. A mix of unchanged sources and compactions also yields `NOOP` when the whole query is compaction-invariant.
4. For remaining changes, explicit `FULL` recomputes and `AUTO` recomputes for unsupported operators. Explicit `INCREMENTAL` bypasses cost thresholds.
5. `AUTO` compares combined base bytes with the minimum and checks each changed source's ratios independently, in source-name order. A mixed history containing MoR uses the MoR limit. Churn counts both inserted and retracted rows. Equality at a threshold permits incremental execution. For a zero denominator, a zero numerator passes and any positive numerator exceeds the limit.

### 2.4 Phase 1b local execution contract

The local catalog resolves existing directory prefixes, including symlinks, and normalizes remaining path components before checking for duplicate target locations. For locations that differ only by ASCII case, write-capable initialization probes the nearest existing shared directory with a temporary file (when both directories do not already exist on disk) and rejects aliases before creating either target; read-only inspection and verification (`Config::local_read_only` / `Engine::new_read_only`) compare existing directory identities without creating temporary probe files and propagate `read_only = true` to every `Table` handle returned by `Engine::table`. Historical views (`Table::at_snapshot` and `Table::at_committed_cut`) are strictly read-only handles that forbid publication and restore committed schema identities (including historical `Empty` cuts); writable commits verify that the pinned write base matches `current-snapshot-id` (and `refs.main`) before staging objects and preserve existing `refs.main` retention properties (`min-snapshots-to-keep`, `max-snapshot-age-ms`, and other references). Staged physical compactions (`StagedCompaction`) are opaque handles bound to the originating table UUID, metadata version, snapshot ID, schema, and v3 row-ID allocation cursor, rejecting stale or cross-table commits before staging any objects. It pins a table by reading `metadata/version-hint.text` once, syncing its directory and loading the corresponding `vN.metadata.json`. A writer stages uniquely named Parquet, Puffin and Avro objects, takes a per-table filesystem lock, and compares the expected version. Only a successful comparison can publish the metadata and atomically rename the hint. The local writer syncs each new directory entry in its parent, syncs staged file contents before rename and syncs the containing directory after each rename. A failed hint directory sync returns `DurabilityUncertain` and discards staged operator state even if the new version is visible. Every reload repeats the directory sync before accepting that version, including after a process restart or on a no-op retry. A failed attempt may leave unreferenced objects. Readers must follow the hint. Each Flow Table has its own commit boundary. A failed child resumes from its own watermarks after its parents have committed.

An unchanged refresh creates no snapshot. A safe compaction advances the watermark with a `replace` snapshot and `gooseflow.mode=NOOP`. An incremental update whose output cancels can also use `replace`, with `gooseflow.mode=INCREMENTAL`. A full refresh rewrites the complete target. The snapshot summary includes the following string values.

| Key | Encoding |
| --- | --- |
| `gooseflow.watermark.<source>` | `empty` or a decimal snapshot ID |
| `gooseflow.schema.<source>` | JSON array containing the table UUID and current Iceberg schema object, including its ID |
| `gooseflow.query` | JSON array `["v1", query, double_bits]` with the unsigned binary64 bit patterns of filter doubles in pre-order, visiting left inputs first |
| `gooseflow.mode` | `FULL`, `INCREMENTAL` or `NOOP` |
| `gooseflow.manifest-crc32` | Decimal CRC32 of the manifest list |
| `gooseflow.manifests-crc32` | Decimal CRC32 of manifest bytes concatenated in list order |
| `gooseflow.refresh_id` | Optional logical refresh identifier ([RFC-0002](rfc-0002-capacity-and-lag-scheduling.md)) |
| `gooseflow.root_cut` | Optional compact upstream root-cut provenance token ([RFC-0002](rfc-0002-capacity-and-lag-scheduling.md)) |

The checksums are optional on external sources. Avro decoding checks both field names and Iceberg IDs, manifest schema and spec metadata, content, snapshot references, live minimum sequence and descriptor counts. A null entry snapshot ID inherits the manifest snapshot ID for all statuses. Rewriting a manifest can therefore change the snapshot ID of retained data and delete entries. An append still requires both sequence numbers and all delete descriptor fields, including references, to match. Only added v2/v3 entries inherit missing sequences. Parquet and Puffin format names are case-insensitive. Each block must decode to exactly its declared records with no remaining decompressed bytes. An explicit `refs` map must agree with `current-snapshot-id` on the main branch. An omitted or null map implies the main branch from that ID. A change of source UUID or executable query invalidates the checkpoint. Query checkpoints from before version 1 also require a full refresh. Schema changes conservatively trigger a full scan even at equal watermarks. Output schema and target format must still match the declared table. Unverifiable history discards every staged delta. If the current table cannot be scanned, the refresh fails without publication. On an explicit CAS `Conflict`, a writer NEVER classifies the error as self-publication and immediately discards staged operator state; on genuinely ambiguous post-staging I/O errors, reload the target and confirm self-publication ONLY when retained main-branch ancestry contains BOTH the attempt's prepared `snapshot_id` AND exact `manifest_list` object path (plus `gooseflow.refresh_id` for refreshes), installing prebuilt warm operator state only when the authoritative HEAD still matches that exact identity. Maintenance compactions (`operation = replace`) omit `gooseflow.refresh_id` so recovery distinguishes maintenance snapshots from refresh publications, and preserve prepared output statistics across ambiguous commit errors. A cold executor reconstructs operators from the previous inputs and indexes every visible target position, checking exact output equality before applying changes. After compaction removes a previous data file, a verified delta can instead be subtracted from the current input to recover its prior logical contents.

The local storage profile uses unpartitioned spec 0, flat required `long`, `double` and `string` fields, uncompressed Parquet and Avro object containers with null or deflate codecs. DuckDB 2.0.1 opens the path following `file://` literally. New local locations use `file:///` with literal spaces and UTF-8. Paths containing `%`, `?` or `#` use a literal absolute filesystem path to avoid ambiguity with URI syntax. The local reader also accepts older percent-encoded URIs. Position deletes and Puffin descriptors preserve the exact manifest reference.

JSON ingestion rounds finite double constants and schema defaults to binary64 with round-trip precision. Column reads bind by Parquet field ID. A missing v3 data field uses its typed `initial-default` when present. A missing required field without a default fails the scan. Equality deletes on long or string keys require a strictly newer data sequence and use historical fields even after a key is dropped. Composite keys bind by distinct field IDs and types across schema versions where names may be reused. Position deletes also apply at equal sequence. Replacing an existing delete set uses `overwrite` because it may restore rows. V3 uses [Puffin deletion vectors](https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type) with descriptor, bounds, cardinality and CRC checks. Each layout reads and indexes each Puffin file once.

For [v3 row lineage](https://iceberg.apache.org/spec/#row-lineage), each new manifest reserves IDs for every unassigned live data file, including retained v2 files on upgrade. The snapshot records this range in `added-rows` and advances `next-row-id` by that amount. All retained snapshot ranges, including other branches, must be ordered by sequence, disjoint and bounded by the table’s signed-long `next-row-id`. Before staging a v3 commit, the writer checks the manifests of every retained snapshot against its reservation, including snapshots outside the current ancestry. Expired history can leave gaps. Pre-upgrade snapshots can omit both allocation fields. Live file ranges must also be disjoint and within the high-water mark. Later rewrites preserve assigned file IDs. Compaction preserves explicit lineage values and independently resolves absent or null row IDs from the file base plus physical position and update sequences from the data sequence. The extractor trusts the Iceberg logical equivalence contract for `replace` after checking visible row counts and reading each newly introduced Parquet file, including its size, footer, field IDs and rows. Before advancing a watermark, the executor also checks readability of retained data and delete files in the current inputs and any reused target, even for unchanged inputs and warm caches. AUTO counts touched retained files that need pre-images and counts both sides of every visibility change before value cancellation.

The [CLI example](../README.md#flock-client-cli) shows how to declare a DAG. Column references are zero-based. `format` defaults to 2 and `mode` defaults to `Auto`. Other modes are `Full` and `Incremental`. Optional `thresholds` use the four planner fields above. The runtime derives dependencies and planner operators from one executable query tree.

| Query | Semantics |
| --- | --- |
| `Scan(name)`, `Locations(name)` | Logical rows, or physical file path and position. Locations uses the compaction-sensitive opaque plan. |
| `Filter(input, column, equals)`, `Project(input, columns)` | Typed equality and ordered column selection |
| `UnionAll(inputs)`, `EquiJoin(left, right, left_key, right_key)` | Bag union and inner join returning both complete rows |
| `Aggregate(input, keys, measure)` | Group keys, count, sum and average. Checked i128 totals must fit long on output. Empty groups disappear. |
| `Window(input, partition)`, `TopK(input, limit)` | Append a row number per partition or retain the first K rows in ascending whole-row order |
| `Min(input, keys, measure)`, `Max(input, keys, measure)` | Group keys followed by the minimum or maximum |

Window, TopK, Min, Max and Locations use full execution on logical changes. General SQL parsing, remote storage and persistent operator checkpoints remain outside this local profile. The verifier recomputes from source snapshots with independent join and group evaluation. Multiset keys distinguish signed zeros and NaN payloads. The mandatory native lifecycle runs under a directory containing spaces and `湖`. It compares DuckDB 2.0.1 `iceberg_scan()` results against independently maintained source rows and SQL recomputation for windows, TopK, Min, Max, joins, grouped aggregates and downstream projections. It encodes doubles as binary64 bytes and covers position deletes, deletion vectors and equality deletes.

---

## 3. Empirical Validation (Phase 0 PoC Summary)

Before opening this repository, a zero-mock Iceberg v2 PoC (real Avro manifests + Parquet `FIELD_IDS` + Position Deletes, natively cross-verified by both **DuckDB 2.0.1** `iceberg_scan()` and **GooseDB** `read_iceberg()`) validated:

- **Lifecycle Correctness**: 6 sequential snapshots (`500K initial load` → `1% append` → `MoR update + full group deletion` → `upstream replace compaction (0.0 ms NOOP)` → `35% churn AUTO->FULL` → `upstream overwrite`) across 3 Flow Tables (including cascading Flow Table chaining and window-function `AUTO->FULL` fallback) achieved **100% bit-exact parity** against full recomputation on both DuckDB and GooseDB.
- **10M-Row Multi-File Scaling (20 Parquet files, local NVMe)**:
  - Append-only (`0.05%`–`15%` churn): **`6.12×` – `43.78×`** faster than cold full scan (`4.9–36.2 ms` vs `193–222 ms`).
  - Localized MoR update (1/20 files touched, `0.05%`–`5%` churn): **`2.42×` – `6.56×`** faster (`30.5–108.6 ms` vs `200–263 ms`).
- **500K Single-File Unpartitioned MoR Join (Crossover Counterexample)**:
  - `0.05%`–`1%` churn: **`1.70×` – `2.10×`** faster.
  - `≥ 5%` churn: full refresh overtakes DBSP (`0.78×` at 5%, `0.31×` at 20%), confirming `REFRESH_MODE = AUTO` is essential.

On cloud object storage (S3 Standard, 100 GB–10 TB), skipping untouched Parquet files amplifies these local-NVMe speedups by another order of magnitude while proportionally slashing compute and scan cost.

---

## 4. Workspace Layout & Crate Boundaries

```text
crates/
├── gooseflow-plan/     # Flow Table DAG definitions, REFRESH_MODE=AUTO cost & operator planner, offline simulator
├── gooseflow-flock/    # Flock Client SQL AST parser, Z-set IVM rewriter, local & iceberg-s3 CAS lineage, controller
└── gooseflow-cli/      # CLI for validating, planning, refreshing, operating, and simulating Flow Tables
```

### Shared Iceberg Catalog Integration

GooseFlow integrates `GeeseLabs/goose-iceberg` (`goose-iceberg-catalog`, `goose-iceberg-spec`, `goose-iceberg-storage`) directly for serverless S3-CAS (`iceberg-s3`) catalog introspection and atomic `If-Match` lineage/watermark commits, sharing the exact same on-S3 pointer layout as Postberg and GooseDB with zero external REST or Glue catalog servers. Warehouse catalogs and credentials are loaded from GooseDB's `Goosefile.toml` (`[auth.*]`, `[catalogs.*]`, `[defaults].use`), and Flock server endpoints/credentials are resolved from `config.toml` (`$XDG_CONFIG_HOME/goose/config.toml` / `GOOSE_CONFIG`, supporting `[connection.<name>]` / `[client]` as well as legacy `client.toml` `[connections.<name>]` / `[defaults]` keys); legacy `warehouse.json` and `--warehouse` have been retired.

---

## 5. Phased Milestones

- **Phase 1 (Rust MVP)**:
  - `gooseflow-zset`: exact Z-set algebra + `Filter`, `Project`, `UnionAll`, `LinearAggregate` (`COUNT`/`SUM`/`AVG` with zero-count retraction), `EquiJoin` (`ΔA ⋈ B_prev + A_prev ⋈ ΔB + ΔA ⋈ ΔB`), and property-based differential oracle tests.
  - `gooseflow-plan`: DAG topological scheduler + `AUTO` planner (`NOOP` / `INCREMENTAL` / `FULL`).
  - `gooseflow-iceberg`: Iceberg v2/v3 snapshot lineage changelog extractor (append, net visibility across overlapping position deletes, `replace` with zero logical delta, full overwrite or uncertain visibility → `ForceFullRefresh`) + target Parquet/Position Delete/Puffin DV writer with explicit `field_id`s and atomic watermark summaries.
  - `gooseflow-engine` + `gooseflow-cli`: End-to-end local & S3/MinIO refresh loop with bit-exact oracle verification and native DuckDB `iceberg_scan()` / GooseDB `read_iceberg()` E2E tests.
- **Phase 2 (Production Durability & Postberg/GooseDB Integration)**:
  - Persistent Fjall-backed local state with cold rebuild from Iceberg snapshots, aligned multi-table Postberg watermark consumption, and background target compaction (`operation = replace`).
- **Phase 3 (Cloud-Native Scaling)**:
  - Remote state checkpoints on object storage, partition-level incremental replace (zero delete-file read amplification for partitioned `GROUP BY`), and demand-driven `FRESHNESS` scheduling.

## Audited publication

Before the top-level `AS`, models may declare any number of `CHECK (name: predicate)` or `ASSERT (predicate)` clauses. Each accepts `ON FAILURE BLOCK` (default) or `ON FAILURE WARN`. An unnamed assertion receives `assert_N` using its one-based position among all checks. Names must be distinct within a model.

When a checked table needs a refresh, the planner selects full materialization. A signed delta alone cannot establish a predicate on the resulting rows. The executor binds that exact job's retained result as `gf_candidate` through Flock's `inputs` map. Each audit returns one row per false or null predicate. A missing result, input size limit, failed query or absent terminal row count is an audit error. The report carries the table, assertion, level, violation count (null on error) and reason.

Any blocking failure suppresses the commit callback. The last good snapshot, watermarks and root cut remain unchanged. Descendants requiring that publication skip execution even if a previous snapshot exists. Independent branches can still commit. A warning is observable and permits publication. After fixing data, run the next tick. Use `recompute` to recheck unchanged input, for example after editing a predicate.

### Metadata-only views

The loader orders views across the model directory. Views can read base tables
and other views. A view cannot depend on a flow table because publication
precedes wave execution. The controller binds the SELECT against empty
in-memory relations populated with Iceberg schemas. It publishes Goose SQL
and its schema to the S3-CAS catalog with owner `gooseflow`. An unchanged
definition keeps its version and ETag. Replacement requires the loaded ETag.

Flow tables inline view bodies before query hashing and snapshot pinning.
They use full recomputation when due because the outer SELECT alone cannot
prove a delta rewrite for a nested view. Explicit incremental mode rejects
these models. View declarations generate no compute waves of their own.
