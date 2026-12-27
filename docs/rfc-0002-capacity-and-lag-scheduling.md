# RFC-0002: GooseFlow Engine Observability & Control-Plane Contract

- **Status:** Approved (v1.0 — Observability-First / Control-Plane-Decides boundary)
- **Author:** GooseFlow Developers
- **Target Repo:** `GeeseLabs/gooseflow`
- **Scope:** Phase 2a — Engine-side append-only telemetry event log, read-only `inspect --metrics` operational observability (frontiers, root-anchored lag, file-keyed compaction debt), and explicit per-call control-plane actuation hooks (`cut`, `mode`, `memory_credit`, `compact`)

> **Historical Note:** Sections below describing the legacy standalone engine crates (`gooseflow-zset`/`gooseflow-engine`) and `gooseflow inspect --metrics` command reflect the earlier Phase 1/2a design. They have been superseded by the Flock Client architecture (`gooseflow-cli`, `gooseflow-flock`, `gooseflow-plan`) and the `gooseflow flock status`, `pause`, `resume`, and `recompute` CLI commands.

---

## 1. Architectural Boundary: Engine Observes & Executes, Control Plane Decides

GooseFlow Phase 1 ([RFC-0001](rfc-0001-gooseflow-architecture.md)) executes single-shot Iceberg Flow Table refreshes (`NOOP` / `INCREMENTAL` / `FULL` / `AUTO`) with bit-exact Iceberg v2/v3 parity.

Rather than embedding a speculative, hardcoded closed-loop scheduler or autoscaler inside the engine, Phase 2 establishes a clean **Data-Plane / Control-Plane separation**:

1. **Engine (Data Plane — Phase 2a, this RFC):**
   - **Records lossless operational truth** in an append-only, writer-epoch-fenced Telemetry Event Log.
   - **Exposes structured read-only snapshots** (`gooseflow inspect --metrics [--json]`) covering per-source frontiers, ordered unresolved visibility history, root-anchored operational lag, recent attempt/phase/resource telemetry, and physical file-keyed compaction debt.
   - **Provides explicit, deterministic per-call actuation hooks** so an external control plane (or CLI operator) can command *what* cut, *which* mode, *what* memory credit ceiling, and *when* to run physical maintenance — without any hidden heuristic loops inside the engine.
2. **Control Plane (External / Phase 2b+):**
   - Consumes the telemetry log and `inspect --metrics` snapshots to decide whether compute is keeping up, how to size clusters, when to switch modes or batch cuts, how to coordinate diamond DAG cuts, and when to shed non-critical work or trigger compaction.

This boundary keeps the engine small, deterministic, and easy to verify while giving any future control plane lossless, mathematically sound primitives.

---

## 2. Append-Only Telemetry Event Log

### 2.1 Storage & Durability Contract

- **Separation from Iceberg Metadata:** Iceberg snapshot summaries remain compact and authoritative ONLY for RFC-0001 watermarks, schema/query checkpoints, CRC32 checksums, optional compact root-provenance tokens (`gooseflow.root_cut`), and `gooseflow.refresh_id`. High-frequency operational events are NEVER stuffed into Iceberg snapshot properties.
- **Format:** Append-only JSONL segment files under a configurable telemetry directory (default `<state_dir>/telemetry/` or explicit `--telemetry-dir`), one JSON object per line with `schema_version = 1`.
- **Idempotency & Fencing:** Every event carries:
  - `event_id` (monotonic RFC 9562 UUIDv7 ID with rollback/overflow handling, explicit error on 48-bit max-timestamp sequence exhaustion, and collision-free 64-bit deterministic namespace encoding in tests)
  - `writer_epoch` (strictly increasing u64 fencing token persisted to an independent acquired-epoch high-water mark `writer.epoch.hwm` and `writer.epoch` under `.telemetry.lock` before returning writer ownership, and cross-checked against durable `writer.epoch.hwm`, `writer.epoch`, and incremental segment/sidecar epoch evidence on open and every append, failing closed on missing, regressed, or fenced epochs)
  - `recorded_utc_ms` (UTC epoch ms)
  - `recorded_mono_ms` (process monotonic ms + process-stable `boot_id` across `--telemetry-dir` overrides so restarts and wall-clock regressions are explicitly detectable!)
- **Torn-Line, Continuity & Bounded-Retention Safety:** Normalized telemetry directory creation preserves the original pre-creation synchronization root across retries and syncs the complete ancestor chain. Atomic single-record flush uses explicit newline framing and directory entry fsyncs; writers invalidate/refresh their segment cursor under `.telemetry.lock` and follow a **seal-and-advance** torn-tail policy (any segment ending without `\n` is sealed and rotated to `segment-(id+1).jsonl` without mutating prior bytes). Readers hold a shared `.telemetry.lock` across immutable segment length snapshots and sidecar reads (and when `.telemetry.lock` is initially absent, verify no lock appeared and segments/continuity remained unchanged before returning, retrying under the shared lock on any race), ignore an incomplete trailing line while surfacing `truncated_tail_ignored`, and fail closed on lock errors. Segment rotation by max bytes, max segment count, and max segment age keeps JSONL footprint bounded while a compact, reachability-GC'd `visibility.state.json` continuity sidecar (replaying only the unapplied JSONL suffix from `(last_applied_segment_id, last_applied_offset)` under `.telemetry.lock` before pruning) preserves generation-qualified unresolved first-observation timestamps, separate verified live-HEAD vs pinned-cut poll timestamps, active-schema-protected invalidation chains, bounded historical table-kind classifications, and bounded reconciled winning resolutions independently of segment pruning (evicting resolved entries before unresolved ones and recording explicit gaps if unresolved entries exceed `max_continuity_entries`). Post-commit telemetry failures never abort an already-committed Iceberg publication; missing `AuthoritativeResolutionEvent`s are reconciled atomically and idempotently under `.telemetry.lock` across the retained main-branch ancestry suffix from `gooseflow.refresh_id` and committed `gooseflow.query` checkpoints on subsequent runs.

### 2.2 Five Core Event Types

1. **`SourceObservationEvent`**:
   - Records every source table poll/inspect attempt: `table_name`, `source_name`, `source_uuid`, `branch_ref`, `poll_outcome` (`Ok | Failed`), `observed_watermark` (`Uninitialized | Empty | Snapshot(i64)`), `lineage_kind` (RFC-0001 classification), and `newly_visible_entries` (`Vec<VisibilityEntry>`).
   - Persisting observations makes unresolved visibility history reconstructible across restarts.
2. **`LogicalRefreshEvent`**:
   - Records start/completion of a logical refresh: `refresh_id`, `table_name`, `requested_mode`, `effective_mode`, `mode_reason`, `target_cut` (explicit per-source snapshot map), `memory_credit_bytes` (optional), `status` (`Noop | Succeeded | Failed | MemoryRejected | Aborted`), `total_wall_ms`, and `attempts_count`.
3. **`AttemptEvent`**:
   - Records each physical execution attempt (`attempt_no`, 1-based, tracking RFC-0001's 4-attempt publication loop separately from transient poll failures):
   - `expected_target_snapshot`, `outcome` (`Success | Conflict | Failed | MemoryRejected | UnknownCommit | Timeout`), `error_code` (optional).
   - **Mutually exclusive wall-clock phase timings** (`wall_queue_ms`, `wall_plan_ms`, `wall_execute_ms`, `wall_commit_ms`, `wall_backoff_ms`).
   - **Cumulative resource & structural counters**: `cpu_ms` (process/thread CPU time where measurable, optional), `physical_read_bytes`, `logical_unique_bytes`, `write_bytes`, `object_store_requests`, `throttled_requests`, `peak_mem_bytes`, `spill_bytes`, `resident_state_bytes`, `intermediate_rows`, `retained_files_checked`, `manifest_count`, `rows_in`, `rows_out`.
4. **`AuthoritativeResolutionEvent`**:
   - Emitted after `Success`, `Conflict` reload, or `UnknownCommit` reconciliation, recording the confirmed authoritative target snapshot ID, consumed source frontier map, and reconciled `refresh_id`. Prevents double-counting when retries or crashes occur.
5. **`MaintenanceEvent`**:
   - Emitted by explicit compaction runs (`gooseflow compact` / API hook): `maintenance_id`, `table_name`, `operation`, `input_files`, `output_files`, `rewritten_bytes`, `retired_delete_files`, `wall_ms`, `peak_mem_bytes`, `status`, and resulting target snapshot ID.

---

## 3. Read-Only Observability Snapshot (`gooseflow inspect --metrics`)

`gooseflow inspect --metrics [--json]` (and the underlying Rust API `inspect_metrics(...)`) produces a structured, side-effect-free `TableMetricsSnapshot` for one or more Flow Tables.

### 3.1 Per-Source Frontier Vector & Ordered Unresolved Visibility History

Iceberg commit timestamps are external wall-clock values (subject to clock skew, ties, or idle dimension tables) and are **never** treated as a universal progress clock.

For each direct parent source $j \in \text{parents}(i)$, `SourceFrontierSnapshot` reports:
- `source_name`, `source_uuid`, `branch_ref`
- `committed_watermark`: `Uninitialized | Empty | Snapshot(i64)`
- `observed_watermark`: `Uninitialized | Empty | Snapshot(i64)`
- `lineage_kind`: RFC-0001 lineage classification (`Unchanged | SafeCompaction | Append | MoR | FullOverwrite | Reset | SchemaChanged | UnsafeLineage`)
- `unresolved_visibility`: bounded ordered list of `(snapshot_id, first_observed_utc_ms, first_observed_mono_ms, root_anchors)` for snapshots observed after `committed_watermark` — so when a partial cut consumes the oldest of multiple pending snapshots, the next oldest pending timestamp is accurately preserved.
- `root_provenance`: `Exact(BTreeMap<String, RootAnchor>)`, `Mixed(BTreeMap<String, Vec<i64>>)`, or `Unknown { reason }` — resolved recursively from canonical `gooseflow.query` (restoring exact non-finite `DOUBLE` bit patterns) and `gooseflow.schema.<source>` checkpoints (including root table UUIDs and persisted/marker-verified historical Flow Table classifications) so removed, unbound, or expired intermediate Flow Tables and reused snapshot IDs across distinct table incarnations are never misclassified as an `Exact` consistent root cut.
- `last_verified_utc_ms` and `observation_age_ms` (selected by fenced log order, using monotonic elapsed time within a boot and conservative `Unknown` handling across clock rollbacks).

### 3.2 Operational Processing Freshness & Unknown Semantics

`FreshnessSnapshot` reports:
- `operational_lag_ms: Option<u64>` and `lag_status: Current | Pending | Unknown { reason }`:
  - `Current` (`operational_lag_ms = Some(0)`): all direct sources verified within `max_observation_age_ms` and no unresolved logical changes (including safe compactions with zero logical change).
  - `Pending` (`operational_lag_ms = Some(age_ms)`): oldest unresolved root-anchored (or local-source when no upstream root anchor exists) visibility age across all parents, pairing matching dependency-path identities 1-to-1 across diamond branches and retaining schema-qualified equal-watermark invalidation ages until every downstream hop consumes them.
  - `Unknown { reason }`: whenever any parent poll is stale (`> max_observation_age_ms`), failed, or verified live-HEAD telemetry visibility history is missing or evicted across a restart while unresolved snapshots exist (partial `--source-snapshot` cuts never fabricate live-HEAD observation coverage or restamp older siblings to present!).
- `root_anchored_lag_ms: BTreeMap<String, u64>`: per-root-table end-to-end age preserving original root visibility timestamps and evaluating `replace` compaction invariance per paired dependency path before taking the maximum across paths.
- `recent_window`: rollup over configurable lookback window (default 15m) reporting attempt counts by outcome, mean & p95 `wall_ms` / phase breakdown, mean `physical_read_bytes` / `write_bytes` / `object_store_requests`, conflict rate, and `FULL` fallback rate (so a control plane can directly compute mean offered demand without confusing p95 with long-run stability).

### 3.3 Physical File-Keyed Compaction Debt Inventory

Compaction debt is computed directly from the target table's current authoritative Iceberg snapshot as a **physical file-keyed inventory** (NEVER a blind scalar counter that double-counts multiple DVs targeting the same base file!):

- `target_snapshot_id: Option<i64>`
- `live_data_files: u64`, `live_data_bytes: u64`
- `small_file_count: u64`, `small_file_bytes: u64` (data files strictly below configurable `small_file_threshold_bytes`, default 32 MiB)
- `delete_file_count: u64` (position deletes + equality deletes + v3 Puffin DVs)
- `affected_base_file_count: u64` and `pending_rewrite_bytes: u64`: exact sum of `file_size_in_bytes` across **unique live data files** that are either targeted by ≥1 uncompacted delete/DV or below `small_file_threshold_bytes` (so 10 DVs targeting one 512 MiB file contribute **512 MiB** to `pending_rewrite_bytes`, NOT 5 GiB!)
- `manifest_count: u64`
- `oldest_debt_age_s: Option<u64>`: wall-clock age since the earliest uncompacted delete/small-file physical introduction sequence (`file_sequence_number` resolved against retained main-branch snapshot history, preserving inception time across manifest rewrites and returning `None` when the original snapshot was expired or clock skew prevents establishing age).
- `files`: optional verbose breakdown keyed by `(file_path, partition_key, file_size_bytes, delete_count, is_small_file)`.

---

## 4. Explicit Per-Call Control-Plane Actuation Hooks

All execution parameters are passed explicitly per invocation (via Rust `RefreshOptions` / `CompactOptions` and matching CLI flags); the engine executes the exact requested contract deterministically without running an internal scheduling loop:

1. **Explicit Source Snapshot Cut (`--source-snapshot <source>=<snapshot_id>` / `source_cuts: BTreeMap<String, i64>`):**
   - Pins each named direct source to the exact requested historical snapshot ID via a read-only handle instead of blindly taking `HEAD`. Against an initialized target checkpoint, requires equality or positive proof that the committed watermark (with matching source UUID) is an ancestor of the requested cut, rejecting expired, divergent, or regressed lineage with a structured `CutValidationError`.
   - Enables a control plane to perform bounded-batch catch-up cuts or coordinated `CONSISTENT_ROOT_CUT` diamond refreshes without changing RFC-0001's per-table CAS semantics.
   - Optionally accepts `--root-cut <token>` to record compact `gooseflow.root_cut` provenance in the committed target snapshot summary.
2. **Explicit Mode & Policy Selection (`--mode auto|incremental|full`, `auto_policy = "static_v1"`):**
   - Preserves strict RFC-0001 6-step precedence: configuration/lineage validation → explicit `INCREMENTAL` rejection rules → mandatory recompute / initialization / unchanged `NOOP` / safe compaction → legal mode set → hard memory credit check → `static_v1` thresholds.
   - Never silently overrides an explicit user/control-plane mode with a heuristic dwell timer.
3. **Explicit Memory Credit Ceiling (`--memory-credit-bytes <bytes>` / `memory_credit_bytes: Option<u64>`):**
   - Enforces a deterministic pre-execution and runtime memory budget check across byte-bounded Parquet/Puffin/Avro/JSON decode and encode, pre-clone Z-set join/aggregate operator reservations, explicit warm-vs-lean `AUTO` execution strategies, and immutable-pin runtime fallback.
   - If the planned or executing refresh exceeds `memory_credit_bytes`, fails cleanly with structured `MemoryInfeasible` (using metadata-only source observation on failure without data-file reads, and emitting a `LogicalRefreshEvent` + `AttemptEvent` with `outcome = MemoryRejected` and observed/estimated bytes) rather than crashing via OOM, allowing the control plane to pick a smaller cut or larger worker.
4. **Explicit Target Compaction Trigger (`gooseflow compact` / `compact_target(CompactOptions)`):**
   - Runs an explicit physical compaction (`operation = replace`) on the target Iceberg table using an origin-bound `StagedCompaction` handle to retire small files and pending delete/DV debt while preserving exact table contents (verified by DuckDB `iceberg_scan()` parity), reporting `output_files` and `rewritten_bytes` directly from the writer receipt without mandatory post-CAS manifest reads, and invalidating/rebuilding any cached target physical row-position indexes.
   - Emits a `MaintenanceEvent` recording retired debt and resulting snapshot ID.

---

## 5. Non-Goals for Phase 2a (Deferred to External Control Plane / Phase 2b)

The following remain explicitly **out of scope** for the Phase 2a engine:
- Long-running daemon / background scheduling loop (`gooseflow-scheduler`)
- Automatic cluster autoscaling or worker-pool provisioning
- Automatic `empirical_v2` online cost-model mode switching
- Automatic `P0/P1/P2` overload shedding policies

Those control-plane policies can be built cleanly on top of the Phase 2a telemetry log, `inspect --metrics` snapshot, and per-call actuation hooks without coupling policy churn into the storage/refresh engine.

## Flock operator state

`gooseflow status MODELS_PATH --workspace Goosefile.toml` reports flow tables by name under `tables`. Current lag is the nonnegative time since the last successful refresh, in milliseconds. It is null before the first publication. SLA breach requires a known lag greater than the effective freshness target, including downstream inheritance. Blockers are `paused`, `upstream_paused`, `missing_source` or `quality_blocked`. A new attempt may clear a prior quality failure.

Catalog entries default to `paused=false`, `pause_reason=null`, `force_full_recompute=false` and `last_run=null`. The latest attempt records `started_ms`, `wall_ms` through the end of auditing, `mode`, `degraded_reason`, `quality_gate` and `error`. A failed attempt may have diagnostics without a published snapshot.

Operator commands (`pause`, `resume`, `recompute`) persist mutable control records outside business table `metadata.json` under `<state_root>/control/<percent-encoded-table>.json`, where `<state_root>` defaults to `<warehouse>/_gooseflow` and can be overridden with `--state-uri` or `GOOSEFLOW_STATE_URI`. Each update uses atomic `CasObjectStore` conditional writes (`put_if_not_exists`, `put_if_match`, `delete_if_match`) so operator interventions perform zero mutations to business table `vNNNN.metadata.json` and never conflict with concurrent `OPTIMIZE` / `MAINTAIN` runs. Pause accepts `--reason TEXT` and fences descendants. Resume clears the pause and reason. Recompute records the table's current snapshot ID in the external control record, forces a one-shot full refresh while that snapshot remains current, and automatically clears the external control record upon wave commit without issuing an extra SQL property mutation against the data table. Use `--cascade` to include downstream tables. When no external control record exists yet for a table, GooseFlow preserves a read-only backward-compatible fallback to legacy `gooseflow.paused`, `gooseflow.pause_reason`, and `gooseflow.recompute_after_snapshot` keys in `TableMetadata.properties`.

### Tick wake tiers

Live ticks check views before running waves, including ticks with no due work.
The report lists each published view and its outcome in dependency order.
`L0Idle` covers unchanged metadata and no compute. `L1MetadataOnly` covers
view writes or compaction watermark advances without compute. Both tiers
avoid Flock HTTP. The first compute request resolves the connection and the
loop reuses it. Incremental waves give `L2Incremental`, and any full wave
raises the tick to `L3FullRecompute`. Dry runs perform no publication.
