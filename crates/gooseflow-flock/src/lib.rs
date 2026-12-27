// Copyright 2026 GooseFlow Developers
//
// Licensed under the Elastic License 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Lightweight Flock Client and cascading Flow Table-on-Flow Table
//! orchestration for GooseFlow.
//!
//! Responsibilities:
//! - Parse declarative `CREATE FLOW TABLE ... AS SELECT ...` SQL models.
//! - Compute cascading DAG topology, `DOWNSTREAM` freshness/priority inheritance, diamond
//!   `CONSISTENT_ROOT_CUT` wave plans, and upstream `FULL`-fallback handling.
//! - Rewrite Flow Table SQL into pinned-snapshot `FULL` or bilinear Z-set `__gf_zset_weight`
//!   `INCREMENTAL` SQL for execution on Flock (`goose serve`).
//! - Submit, poll, and cancel SQL jobs against Flock's `/api/v1/jobs` HTTP API while mapping
//!   GooseFlow priorities to Flock tenant weights and producing canonical Iceberg snapshot lineage
//!   properties.

pub mod cascade;
pub mod client;
pub mod compact;
pub mod control_state;
pub mod controller;
pub mod error;
pub mod loader;
mod local_cas;
pub mod maintain;
pub mod metrics;
pub mod optimize;
pub mod partition_diff;
pub mod rest_catalog;
pub mod s3_cas;
pub mod sql_ast;
pub mod sql_model;

pub use cascade::CascadeMode;
pub use cascade::CascadeModeReason;
pub use cascade::CascadeOrchestrator;
pub use cascade::CascadePlan;
pub use cascade::CascadeWave;
pub use cascade::EffectivePolicy;
pub use cascade::ExecutedWave;
pub use cascade::IcebergLineageSummary;
pub use cascade::LastRun;
pub use cascade::QualityGateReport;
pub use cascade::SnapshotRef;
pub use cascade::SnapshotSummaryEntry;
pub use cascade::SourceDeltaWindow;
pub use cascade::TableCatalogState;
pub use cascade::UpstreamTransition;
pub use cascade::build_cascade_plan;
pub use cascade::build_cascade_plan_with_options;
pub use cascade::build_direct_iceberg_publish_sql;
pub use cascade::build_iceberg_publish_sql;
pub use cascade::format_root_cut;
pub use cascade::rewrite_refresh_sql;
pub use client::FlockClientConfig;
pub use client::FlockColumnSchema;
pub use client::FlockExecutor;
pub use client::FlockJobRecord;
pub use client::FlockJobRequest;
pub use client::FlockJobState;
pub use client::FlockSinkSummary;
pub use client::HttpFlockClient;
pub use client::InMemoryFlockExecutor;
pub use client::JobLimits;
pub use client::ManagedOrigin;
pub use client::TenantPriorityMap;
pub use compact::InPlaceCompactOutcome;
pub use control_state::ControlStateStore;
pub use control_state::TableControlRecord;
pub use control_state::control_record_key;
pub use control_state::encode_control_table_name;
pub use controller::DeferredWave;
pub use controller::FlockControlOptions;
pub use controller::FlockController;
pub use controller::FlockTickPlan;
pub use controller::FlockTickReport;
pub use controller::WakeTier;
pub use controller::current_utc_ms;
pub use controller::format_utc_ms;
pub use error::Exn;
pub use error::FlockError;
pub use error::Result;
pub use goose_iceberg_catalog::WriteOrigin;
pub use loader::CatalogBackend;
pub use loader::CatalogRegistry;
pub use loader::GoosefileSpecExt;
pub use loader::WarehouseLayout;
pub use loader::WarehouseStore;
pub use loader::advance_iceberg_watermark_metadata;
pub use loader::catalog_state_from_iceberg_metadata;
pub use loader::iceberg_schema_column_names;
pub use loader::iceberg_schema_column_names_from_metadata;
pub use loader::load_goosefile;
pub use loader::load_goosefile_spec_with_profile;
pub use loader::load_local_iceberg_metadata;
pub use loader::load_local_iceberg_metadata_versioned;
pub use loader::load_model_decls_from_path;
pub use loader::load_models_from_path;
pub use loader::load_warehouse_catalog_state;
pub use loader::load_warehouse_layout;
pub use loader::load_warehouse_store;
pub use loader::non_empty_env;
pub use loader::parse_kv_watermarks;
pub use loader::validate_catalog_state;
pub use maintain::ExpireMaintainOutcome;
pub use maintain::dispatch_recluster;
pub use maintain::dispatch_recluster_with_options;
pub use maintain::dispatch_recluster_with_origin;
pub use maintain::verify_maintain_transition;
pub use maintain::verify_metadata_write_ownership;
pub use metrics::MetricsServer;
pub use metrics::WatchMetrics;
pub use optimize::AutoOptimizeDecision;
pub use optimize::AutoOptimizePolicy;
pub use optimize::HEALTH_DELETE_ROW_RATIO_PROP;
pub use optimize::HEALTH_PUFFIN_DV_FILES_PROP;
pub use optimize::HEALTH_SMALL_DATA_FILES_PROP;
pub use optimize::HEALTH_UNCLUSTERED_BYTES_PROP;
pub use optimize::OptimizeTrigger;
pub use optimize::SMALL_DATA_FILE_BYTES;
pub use optimize::TableHealth;
pub use optimize::evaluate_table_health;
pub use optimize::evaluate_table_health_json;
pub use optimize::optimize_idempotency_key;
pub use optimize::parse_ratio_to_bps;
pub use optimize::plan_auto_optimize;
pub use partition_diff::DEFAULT_MAX_AFFECTED_PARTITIONS;
pub use partition_diff::PartitionAlignment;
pub use partition_diff::PartitionDeltaReport;
pub use partition_diff::PartitionKeyValue;
pub use partition_diff::PartitionScope;
pub use partition_diff::analyze_partition_alignment;
pub use partition_diff::build_partition_scoped_recompute_sql;
pub use rest_catalog::RestCatalogAuth;
pub use rest_catalog::RestCatalogConfig;
pub use rest_catalog::RestWarehouse;
pub use s3_cas::LINEAGE_SNAPSHOT_ID_PROP;
pub use s3_cas::S3CasCatalogConfig;
pub use s3_cas::S3CasWarehouse;
pub use s3_cas::ViewPublishOutcome;
pub use s3_cas::parse_s3_cas_table_ident;
pub use sql_ast::INTERNAL_WEIGHT_COL;
pub use sql_ast::pin_relation_at_version;
pub use sql_ast::quote_sql_ident;
pub use sql_ast::quote_sql_relation;
pub use sql_model::DynamicTableModel;
pub use sql_model::FailurePolicy;
pub use sql_model::FlowTableModel;
pub use sql_model::FreshnessSpec;
pub use sql_model::IvmCapability;
pub use sql_model::ModelDecl;
pub use sql_model::PriorityTier;
pub use sql_model::QualityCheck;
pub use sql_model::QueryKind;
pub use sql_model::SourceReference;
pub use sql_model::TargetLagSpec;
pub use sql_model::ViewModel;
pub use sql_model::parse_dynamic_table;
pub use sql_model::parse_flow_table;
pub use sql_model::parse_model_decls;
pub use sql_model::parse_models_sql;
pub use sql_model::parse_view;
pub use sql_model::resolve_transitive_sources;
pub use sql_model::topological_order_models;
pub use sql_model::validate_model_dag;
