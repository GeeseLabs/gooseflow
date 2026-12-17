# AGENTS.md — GooseFlow Engineering Guide

**GooseFlow** (`https://github.com/GeeseLabs/gooseflow`, `Elastic-2.0`) is the incremental Flow Tables control plane and IVM orchestrator over Apache Iceberg v2/v3, designed to run as a thin **Flock Client** delegating compute to GooseDB / Flock.

## Architecture & Anti-Drift Rules

- **Compute belongs in GooseDB / Flock**: Execute both full and incremental refreshes via GooseDB / Flock using standard SQL + `_weight` Z-set rewrites over Apache Iceberg snapshots.
- **Thin Control Plane**: Keep GooseFlow focused on `gooseflow-flock` (SQL `CREATE FLOW TABLE` models, cascading DAG & diamond-consistent root-cut planning, `_weight` Z-set rewrites, `FRESHNESS` scheduling, local & serverless `iceberg-s3` (`S3CasCatalog`) metadata/lineage commits, and Flock `/api/v1/jobs` dispatch) and `gooseflow-plan` (cost model and offline discrete-event simulation).
- **Zero Duplicate Catalog/Credential Stacks**: Reuse `goose-iceberg` (`S3CasCatalog`), Flock / `Goosefile` configuration, and standard Iceberg metadata rather than introducing parallel storage or catalog protocols.
- **Test Layout**: Keep all unit and integration tests under `crates/*/tests/`; never place `#[cfg(test)]` blocks inside `crates/*/src/`.

## Toolchain & Crate Conventions

- Edition `2024`, MSRV `1.98` (`resolver = "3"`), workspace lints enforced (`unsafe_op_in_unsafe_fn = "deny"`, `allow_attributes = "deny"`, `allow_attributes_without_reason = "deny"`, `dbg_macro = "deny"`, `disallowed_methods/types = "deny"`).
- Never introduce `chrono` or `tokio::sync::*` (enforced by `clippy.toml`); prefer `jiff` for calendar/timestamp logic and align new error types toward `exn` (matching GooseDB).
- Keep `Cargo.lock` locked in CI (`--locked`).

## Engineering Standards

- **License Header**: Every `.rs`, `.toml`, `.yml`, `.yaml`, `.py`, `.sh` file must begin with the Elastic License 2.0 (ELv2) header (`Copyright 2026 GooseFlow Developers`), enforced by `hawkeye check`.
- **Verification Gates**:
  - `hawkeye check`
  - `taplo format --check`
  - `typos`
  - `cargo +nightly fmt --all -- --check`
  - `cargo deny --all-features check advisories licenses bans sources`
  - `cargo +stable clippy --locked --workspace --all-targets -- -D warnings`
  - `RUSTDOCFLAGS="-D warnings" cargo +stable doc --locked --workspace --no-deps`
  - `cargo +1.98.0 check --locked --workspace --all-targets`
  - `cargo +stable test --locked --workspace --all-targets`
  - `cargo +stable test --locked --workspace --doc`
- **Correctness Bar**:
  - Every incremental refresh (`INCREMENTAL`, `NOOP`, `FULL`, and `AUTO` transitions) must be differential-tested against a ground-truth full-recompute oracle for bit-exact multiset parity.
  - Zero flaky tests; deterministic timestamps/IDs in tests; explicit Arrow/Parquet Iceberg `field_id` metadata on every written data and delete file.
- **Documentation**: Keep `docs/rfc-0001-gooseflow-architecture.md` and `docs/rfc-0002-capacity-and-lag-scheduling.md` synchronized with any contract or storage-format changes.
