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

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use gooseflow_flock::Result;
use gooseflow_flock::loader::FlockConnectionRequest;
use gooseflow_flock::loader::GoosefileSpecExt;
use gooseflow_flock::loader::goosefile_compute_connection;
use gooseflow_flock::loader::goosefile_has_host_bound_resources;
use gooseflow_flock::loader::goosefile_warehouse_read_only;
use gooseflow_flock::loader::load_client_config;
use gooseflow_flock::loader::load_goosefile_spec;
use gooseflow_flock::loader::load_warehouse_store_from_goosefile;
use gooseflow_flock::loader::parse_client_config;
use gooseflow_flock::loader::parse_goosefile_spec;
use gooseflow_flock::loader::resolve_client_config_path_with_env;
use gooseflow_flock::loader::resolve_flock_connection_with_env;
use gooseflow_flock::loader::resolve_goosefile_s3_config_with_env;
use gooseflow_flock::loader::try_load_warehouse_store_from_goosefile;
use serde_json::json;

fn env_map(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
    let map: BTreeMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    move |key: &str| map.get(key).cloned()
}

fn write_local_iceberg_table(table_dir: &Path, snapshot_id: i64) {
    let meta_dir = table_dir.join("metadata");
    std::fs::create_dir_all(&meta_dir).unwrap();
    std::fs::write(
        meta_dir.join("v1.metadata.json"),
        serde_json::to_vec(&json!({
            "format-version": 2,
            "current-snapshot-id": snapshot_id,
            "snapshots": [{
                "snapshot-id": snapshot_id,
                "timestamp-ms": 1_700_000_000_000i64,
                "summary": { "operation": "append" }
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(meta_dir.join("version-hint.text"), "1\n").unwrap();
}

#[test]
fn goosefile_iceberg_s3_and_auth_resolution() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let secret_file = dir.path().join("s3_secret.txt");
    std::fs::write(&secret_file, "file-secret-value\n").unwrap();

    let toml_text = r#"
[defaults]
catalog = "lake.public"

[auth.s3_lake]
type = "s3"
endpoint = "http://127.0.0.1:9000"
region = "us-west-2"
url_style = "path"
access_key_id = { env = "TEST_S3_KEY" }
secret_access_key = { file = "s3_secret.txt" }
session_token = { literal = "tok-123" }

[catalogs.lake]
type = "iceberg-s3"
uri = "s3://warehouse/postberg"
auth = "s3_lake"
read_only = false

[catalogs.coord]
type = "remote"
endpoint = "https://analytics.goose.internal:8443/"
"#;

    let spec = parse_goosefile_spec(toml_text)?;
    assert!(goosefile_has_host_bound_resources(&spec));
    assert_eq!(
        goosefile_compute_connection(&spec).as_deref(),
        Some("https://analytics.goose.internal:8443")
    );

    let env = env_map(&[("TEST_S3_KEY", "ak-from-env")]);
    let (cfg, creds) = resolve_goosefile_s3_config_with_env(&spec, dir.path(), &env)?
        .expect("should resolve iceberg-s3 catalog");
    assert_eq!(cfg.warehouse, "s3://warehouse/postberg");
    assert_eq!(cfg.namespace, "public");
    assert_eq!(cfg.catalog_alias.as_deref(), Some("lake"));
    assert_eq!(cfg.endpoint.as_deref(), Some("http://127.0.0.1:9000"));
    assert_eq!(cfg.region.as_deref(), Some("us-west-2"));
    assert_eq!(cfg.path_style, Some(true));

    let creds = creds.expect("static credentials should be resolved");
    assert_eq!(creds.access_key_id.as_deref(), Some("ak-from-env"));
    assert_eq!(
        creds.secret_access_key.as_deref(),
        Some("file-secret-value")
    );
    assert_eq!(creds.session_token.as_deref(), Some("tok-123"));
    // Debug must redact credentials.
    let dbg = format!("{creds:?}");
    assert!(!dbg.contains("ak-from-env"));
    assert!(!dbg.contains("file-secret-value"));
    assert!(!dbg.contains("tok-123"));

    // Verify vhost url_style and aws_chain auth variant.
    let vhost_spec = parse_goosefile_spec(
        r#"
[auth.chain]
type = "aws_chain"
region = "eu-central-1"

[catalogs.prod]
type = "iceberg-s3"
uri = "s3://prod-bucket/iceberg"
auth = "chain"
"#,
    )?;
    assert!(goosefile_has_host_bound_resources(&vhost_spec));
    let (chain_cfg, chain_creds) =
        resolve_goosefile_s3_config_with_env(&vhost_spec, dir.path(), &env_map(&[]))?
            .expect("should resolve aws_chain catalog");
    assert_eq!(chain_cfg.namespace, "default");
    assert_eq!(chain_cfg.catalog_alias.as_deref(), Some("prod"));
    assert_eq!(chain_cfg.region.as_deref(), Some("eu-central-1"));
    assert_eq!(chain_cfg.path_style, None);
    assert!(chain_creds.is_none());

    let literal_spec = parse_goosefile_spec(
        r#"
[auth.lit]
type = "s3"
region = "us-east-1"
url_style = "vhost"
access_key_id = { literal = "ak" }
secret_access_key = { literal = "sk" }

[catalogs.c]
type = "iceberg-s3"
uri = "s3://bucket/wh"
auth = "lit"
"#,
    )?;
    assert!(!goosefile_has_host_bound_resources(&literal_spec));
    let (lit_cfg, lit_creds) =
        resolve_goosefile_s3_config_with_env(&literal_spec, dir.path(), &env_map(&[]))?
            .expect("should resolve literal catalog");
    assert_eq!(lit_cfg.path_style, Some(false));
    assert_eq!(
        lit_creds.as_ref().and_then(|c| c.access_key_id.as_deref()),
        Some("ak")
    );
    Ok(())
}

#[test]
fn goosefile_local_iceberg_catalog_and_defaults_selection() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    write_local_iceberg_table(&dir.path().join("wh_a").join("orders"), 77);
    write_local_iceberg_table(&dir.path().join("wh_b").join("orders"), 88);

    // Multiple catalogs may be addressed explicitly without defaults.
    let multi_no_default = dir.path().join("Goosefile.ambiguous.toml");
    std::fs::write(
        &multi_no_default,
        r#"
[catalogs.a]
type = "iceberg"
uri = "./wh_a"

[catalogs.b]
type = "iceberg"
uri = "./wh_b"
"#,
    )
    .unwrap();
    let store = load_warehouse_store_from_goosefile(&multi_no_default)?;
    assert!(store.load_table_metadata("orders").is_err());

    // Selecting via [defaults].catalog opens the chosen local warehouse.
    let selected = dir.path().join("Goosefile.toml");
    std::fs::write(
        &selected,
        r#"
[defaults]
catalog = "b"

[catalogs.a]
type = "iceberg"
uri = "./wh_a"

[catalogs.b]
type = "iceberg"
uri = "./wh_b"
read_only = false
"#,
    )
    .unwrap();
    let store = load_warehouse_store_from_goosefile(&selected)?;
    assert_eq!(
        load_goosefile_spec(&selected)?.qualify("b.org.sales.orders", true)?,
        "b.org.sales.orders"
    );
    assert!(
        store
            .load_table_metadata("missing.org.sales.orders")
            .is_err()
    );
    assert!(store.load_table_metadata("b.org.sales.orders")?.is_none());
    assert!(store.load_table_metadata("b.main.orders")?.is_none());
    assert!(store.load_table_metadata("a.main.orders")?.is_none());
    assert!(store.load_table_metadata("missing.main.orders").is_err());
    Ok(())
}

#[test]
fn goosefile_errors_on_missing_or_invalid_config() {
    let dir = tempfile::tempdir().unwrap();

    // Missing file
    let missing = dir.path().join("nonexistent.toml");
    let err = load_warehouse_store_from_goosefile(&missing).unwrap_err();
    assert!(err.to_string().contains("nonexistent.toml"));

    // Unknown auth reference
    let spec = parse_goosefile_spec(
        r#"
[catalogs.lake]
type = "iceberg-s3"
uri = "s3://bucket/wh"
auth = "does_not_exist"
"#,
    )
    .unwrap();
    let err = resolve_goosefile_s3_config_with_env(&spec, dir.path(), &env_map(&[])).unwrap_err();
    assert!(err.to_string().contains("does_not_exist"));

    // Invalid url_style
    let bad_style = parse_goosefile_spec(
        r#"
[auth.s3_lake]
type = "s3"
region = "us-east-1"
url_style = "invalid_style"
access_key_id = { literal = "ak" }
secret_access_key = { literal = "sk" }

[catalogs.lake]
type = "iceberg-s3"
uri = "s3://bucket/wh"
auth = "s3_lake"
"#,
    )
    .unwrap();
    let err =
        resolve_goosefile_s3_config_with_env(&bad_style, dir.path(), &env_map(&[])).unwrap_err();
    assert!(err.to_string().contains("url_style"));

    // Wrong auth type for iceberg-s3
    let wrong_auth = parse_goosefile_spec(
        r#"
[auth.gcs_auth]
type = "gcs"

[catalogs.lake]
type = "iceberg-s3"
uri = "s3://bucket/wh"
auth = "gcs_auth"
"#,
    )
    .unwrap();
    let err =
        resolve_goosefile_s3_config_with_env(&wrong_auth, dir.path(), &env_map(&[])).unwrap_err();
    assert!(err.to_string().contains("s3"));

    // Missing env var in auth secret
    let missing_env = parse_goosefile_spec(
        r#"
[auth.s3_lake]
type = "s3"
region = "us-east-1"
access_key_id = { env = "MISSING_ACCESS_KEY_VAR" }
secret_access_key = { literal = "sk" }

[catalogs.lake]
type = "iceberg-s3"
uri = "s3://bucket/wh"
auth = "s3_lake"
"#,
    )
    .unwrap();
    let err =
        resolve_goosefile_s3_config_with_env(&missing_env, dir.path(), &env_map(&[])).unwrap_err();
    assert!(err.to_string().contains("MISSING_ACCESS_KEY_VAR"));

    // Defaults-only Goosefile: try_load returns Ok(None), strict load returns clear error
    let defaults_only = dir.path().join("defaults_only.toml");
    std::fs::write(&defaults_only, "[defaults]\ncatalog = \"main\"\n").unwrap();
    assert!(
        try_load_warehouse_store_from_goosefile(&defaults_only)
            .unwrap()
            .is_none()
    );
    let err = load_warehouse_store_from_goosefile(&defaults_only).unwrap_err();
    assert!(err.to_string().contains("no supported warehouse catalog"));

    // REST-only Goosefile opens cleanly via CatalogRegistry (RestWarehouse).
    let rest_only = dir.path().join("rest_only.toml");
    std::fs::write(
        &rest_only,
        r#"
[catalogs.rest]
type = "iceberg_rest"
uri = "http://127.0.0.1:8181"
"#,
    )
    .unwrap();
    let rest_store = load_warehouse_store_from_goosefile(&rest_only)
        .expect("iceberg_rest Goosefile should open cleanly");
    assert!(matches!(
        rest_store,
        gooseflow_flock::WarehouseStore::Registry(_)
    ));
}

#[test]
fn examples_iceberg_s3_goosefile_and_client_toml_are_valid_and_warehouse_json_retired() -> Result<()>
{
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let ex_dir = root.join("examples/iceberg-s3");

    // Legacy warehouse.json and duplicate extensionless Goosefile must be retired across examples/.
    assert!(
        !root.join("examples/warehouse.json").exists(),
        "examples/warehouse.json should be deleted"
    );
    assert!(
        !root.join("examples/Goosefile").exists(),
        "legacy extensionless examples/Goosefile should be deleted in favor of examples/Goosefile.toml"
    );
    assert!(
        !ex_dir.join("warehouse.json").exists(),
        "examples/iceberg-s3/warehouse.json should be deleted"
    );
    let local_gf_path = root.join("examples/Goosefile.toml");
    let local_spec = load_goosefile_spec(&local_gf_path)?;
    assert_eq!(
        goosefile_warehouse_read_only(&local_spec)?,
        Some(("lake".to_owned(), false))
    );

    let gf_path = ex_dir.join("Goosefile.toml");
    let spec = load_goosefile_spec(&gf_path)?;
    let env = env_map(&[
        ("AWS_ACCESS_KEY_ID", "minioadmin"),
        ("AWS_SECRET_ACCESS_KEY", "minioadmin"),
    ]);
    let (cfg, creds) = resolve_goosefile_s3_config_with_env(&spec, &ex_dir, &env)?
        .expect("examples/iceberg-s3/Goosefile.toml should resolve iceberg-s3");
    assert_eq!(cfg.warehouse, "s3://warehouse/postberg");
    assert_eq!(cfg.namespace, "public");
    assert_eq!(cfg.catalog_alias.as_deref(), Some("lake"));
    assert_eq!(cfg.endpoint.as_deref(), Some("http://127.0.0.1:9000"));
    assert_eq!(cfg.region.as_deref(), Some("us-east-1"));
    assert_eq!(cfg.path_style, Some(true));
    assert_eq!(
        creds.as_ref().and_then(|c| c.access_key_id.as_deref()),
        Some("minioadmin")
    );

    // config.toml example must load and select the default local connection.
    let client_path = ex_dir.join("config.toml");
    let client_cfg = load_client_config(&client_path)?;
    assert_eq!(client_cfg.default_connect(), Some("local"));
    let resolved = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_client_config: Some(&client_path),
            allow_default_connection: true,
            ..Default::default()
        },
        &env_map(&[("GOOSE_TOKEN", "fixture")]),
    )?
    .expect("default local connection should resolve");
    assert_eq!(resolved.endpoint, "http://127.0.0.1:8080");
    assert_eq!(resolved.timeout_ms, Some(30_000));
    assert_eq!(resolved.connection_name.as_deref(), Some("local"));
    Ok(())
}

#[test]
fn client_toml_discovery_selection_and_flag_precedence() -> Result<()> {
    // Path discovery precedence: explicit > GOOSE_CONFIG > XDG_CONFIG_HOME > HOME.
    assert_eq!(
        resolve_client_config_path_with_env(
            Some(Path::new("/explicit/config.toml")),
            Some("/goose_dir/config.toml"),
            Some("/xdg"),
            Some("/home/u"),
        ),
        Some(PathBuf::from("/explicit/config.toml"))
    );
    assert_eq!(
        resolve_client_config_path_with_env(
            None,
            Some("/goose_dir/config.toml"),
            Some("/xdg"),
            Some("/home/u")
        ),
        Some(PathBuf::from("/goose_dir/config.toml"))
    );
    assert_eq!(
        resolve_client_config_path_with_env(None, None, Some("/xdg"), Some("/home/u")),
        Some(PathBuf::from("/xdg/goose/goose.toml"))
    );
    assert_eq!(
        resolve_client_config_path_with_env(None, None, None, Some("/home/u")),
        Some(PathBuf::from("/home/u/.config/goose/goose.toml"))
    );

    let dir = tempfile::tempdir().unwrap();
    let xdg_goose = dir.path().join("xdg").join("goose");
    std::fs::create_dir_all(&xdg_goose).unwrap();
    std::fs::write(xdg_goose.join("prod.token"), "token-from-file\n").unwrap();
    let client_toml = xdg_goose.join("config.toml");
    std::fs::write(
        &client_toml,
        r#"
[client]
connection = "default_conn"

[connection.default_conn]
url = "http://default.local:8080"
bearer_token = "inline-default-tok"
timeout_ms = 12000

[connection.staging]
url = "http://staging.local:8080"
token_env = "STAGING_TOK"
timeout_ms = 25000

[connection.prod]
endpoint = "http://prod.local:8080"
token_file = "prod.token"
"#,
    )
    .unwrap();

    let xdg_str = dir.path().join("xdg").to_string_lossy().into_owned();
    let env = env_map(&[
        ("XDG_CONFIG_HOME", &xdg_str),
        ("STAGING_TOK", "tok-staging-env"),
        ("OVERRIDE_TOK", "tok-cli-override"),
    ]);

    // 1. Default connection from $XDG_CONFIG_HOME/goose/config.toml when allowed.
    let def = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            allow_default_connection: true,
            ..Default::default()
        },
        &env,
    )?
    .expect("default connection should resolve");
    assert_eq!(def.endpoint, "http://default.local:8080");
    assert_eq!(def.bearer_token.as_deref(), Some("inline-default-tok"));
    assert_eq!(def.timeout_ms, Some(12_000));
    assert_eq!(def.connection_name.as_deref(), Some("default_conn"));

    // Default connection is skipped when allow_default_connection = false (e.g. offline validate).
    let none = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            allow_default_connection: false,
            ..Default::default()
        },
        &env,
    )?;
    assert!(none.is_none());

    // 2. Goosefile [catalogs.<alias>].compute overrides config.toml default.
    let via_compute = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            goosefile_compute: Some("staging"),
            allow_default_connection: true,
            ..Default::default()
        },
        &env,
    )?
    .expect("compute connection should resolve");
    assert_eq!(via_compute.endpoint, "http://staging.local:8080");
    assert_eq!(via_compute.bearer_token.as_deref(), Some("tok-staging-env"));
    assert_eq!(via_compute.timeout_ms, Some(25_000));
    assert_eq!(via_compute.connection_name.as_deref(), Some("staging"));

    // 3. Explicit --connection overrides Goosefile compute and supports GooseDB [connection.*] +
    //    token_file.
    let via_flag = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_connection: Some("prod"),
            goosefile_compute: Some("staging"),
            allow_default_connection: true,
            ..Default::default()
        },
        &env,
    )?
    .expect("explicit connection should resolve");
    assert_eq!(via_flag.endpoint, "http://prod.local:8080");
    assert_eq!(via_flag.bearer_token.as_deref(), Some("token-from-file"));
    assert_eq!(via_flag.connection_name.as_deref(), Some("prod"));

    // 4. Explicit --token-env and --timeout-ms override connection settings.
    let overridden_auth = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_connection: Some("staging"),
            explicit_token_env: Some("OVERRIDE_TOK"),
            explicit_timeout_ms: Some(9_000),
            allow_default_connection: true,
            ..Default::default()
        },
        &env,
    )?
    .expect("connection with flag overrides should resolve");
    assert_eq!(overridden_auth.endpoint, "http://staging.local:8080");
    assert_eq!(
        overridden_auth.bearer_token.as_deref(),
        Some("tok-cli-override")
    );
    assert_eq!(overridden_auth.timeout_ms, Some(9_000));

    // 5. Explicit --endpoint overrides --connection, Goosefile compute, and config.toml defaults,
    //    and never leaks a named connection's token.
    let explicit_ep = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_endpoint: Some("http://override.local:9999"),
            explicit_connection: Some("staging"),
            goosefile_compute: Some("prod"),
            allow_default_connection: true,
            ..Default::default()
        },
        &env,
    )?
    .expect("explicit endpoint should resolve");
    assert_eq!(explicit_ep.endpoint, "http://override.local:9999");
    assert_eq!(explicit_ep.bearer_token, None);
    assert_eq!(explicit_ep.connection_name, None);
    Ok(())
}

#[test]
fn client_toml_errors_for_missing_or_invalid_config() {
    let dir = tempfile::tempdir().unwrap();

    // Missing explicit config file fails clearly even if --endpoint is provided.
    let missing_path = dir.path().join("missing_config.toml");
    let err = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_endpoint: Some("http://127.0.0.1:8080"),
            explicit_client_config: Some(&missing_path),
            ..Default::default()
        },
        &env_map(&[]),
    )
    .unwrap_err();
    assert!(err.to_string().contains("missing_config.toml"));

    // Named connection requested when default config.toml does not exist.
    let absent_xdg = dir.path().join("no_xdg");
    let absent_xdg_str = absent_xdg.to_string_lossy().into_owned();
    let err = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_connection: Some("prod"),
            ..Default::default()
        },
        &env_map(&[("XDG_CONFIG_HOME", &absent_xdg_str)]),
    )
    .unwrap_err();
    assert!(err.to_string().contains("prod"));
    assert!(err.to_string().contains("goose.toml"));

    // Unknown connection name lists available connections.
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(
        &cfg_path,
        "[connection.alpha]\nurl = \"http://a:8080\"\n[connection.beta]\nurl = \"http://b:8080\"\n",
    )
    .unwrap();
    let err = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_client_config: Some(&cfg_path),
            explicit_connection: Some("gamma"),
            ..Default::default()
        },
        &env_map(&[]),
    )
    .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("gamma"));
    assert!(msg.contains("alpha"));
    assert!(msg.contains("beta"));

    // Conflicting credential fields in a single connection.
    let err = parse_client_config(
        r#"
[connection.bad]
url = "http://127.0.0.1:8080"
bearer_token = "a"
token_env = "B"
"#,
    )
    .unwrap_err();
    assert!(err.to_string().contains("multiple credential sources"));

    // Duplicate connection across [connection.*] and [connection.*].
    let err = parse_client_config(
        r#"
[connections.dup]
url = "http://127.0.0.1:8080"
[connection.dup]
endpoint = "http://127.0.0.1:8081"
"#,
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .to_ascii_lowercase()
            .contains("duplicate connection")
    );

    // Missing token_env variable fails clearly.
    let env_cfg = dir.path().join("env_config.toml");
    std::fs::write(
        &env_cfg,
        "[connection.secure]\nurl = \"http://127.0.0.1:8080\"\ntoken_env = \"MISSING_FLOCK_TOK\"\n",
    )
    .unwrap();
    let err = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_client_config: Some(&env_cfg),
            explicit_connection: Some("secure"),
            ..Default::default()
        },
        &env_map(&[]),
    )
    .unwrap_err();
    assert!(err.to_string().contains("MISSING_FLOCK_TOK"));
}

#[test]
fn config_parse_errors_do_not_leak_secret_values() {
    // Misspelled key on a config.toml line holding an inline token.
    let cases = [
        "[connection.prod]\nurl = \"http://127.0.0.1:8080\"\nbearer_tokn = \"SUPERSECRET123\"\n",
        "[connection.prod]\nurl = \"http://127.0.0.1:8080\"\nbearer_token = \"SUPERSECRET123\n",
    ];
    for text in cases {
        let err = parse_client_config(text).unwrap_err();
        for rendered in [err.to_string(), format!("{err:?}")] {
            assert!(
                !rendered.contains("SUPERSECRET123"),
                "config.toml parse error leaked secret: {rendered}"
            );
        }
    }

    // Plain-string auth secret in Goosefile.toml is rejected without echoing the value.
    let err = parse_goosefile_spec(
        "[auth.s3]\ntype = \"s3\"\naccess_key_id = \"AKIASECRETVALUE\"\nsecret_access_key = { literal = \"sk\" }\n",
    )
    .unwrap_err();
    for rendered in [err.to_string(), format!("{err:?}")] {
        assert!(
            !rendered.contains("AKIASECRETVALUE"),
            "Goosefile parse error leaked secret: {rendered}"
        );
    }

    // Unknown auth kind must not echo the value either.
    let err = parse_goosefile_spec("[auth.s3]\ntype = \"AKIASECRETVALUE\"\n").unwrap_err();
    for rendered in [err.to_string(), format!("{err:?}")] {
        assert!(
            !rendered.contains("AKIASECRETVALUE"),
            "Goosefile schema error leaked value: {rendered}"
        );
    }
}

#[test]
fn goosefile_warehouse_read_only_resolves_catalog_and_defaults() {
    let default_spec =
        parse_goosefile_spec("[catalogs.lake]\ntype = \"iceberg\"\nuri = \"./wh\"\n").unwrap();
    assert_eq!(
        goosefile_warehouse_read_only(&default_spec).unwrap(),
        Some(("lake".to_owned(), true))
    );

    let writable_spec = parse_goosefile_spec(
        "[catalogs.lake]\ntype = \"iceberg\"\nuri = \"./wh\"\nread_only = false\n",
    )
    .unwrap();
    assert_eq!(
        goosefile_warehouse_read_only(&writable_spec).unwrap(),
        Some(("lake".to_owned(), false))
    );

    // `[defaults].read_only = true` acts as a global kill-switch overriding writable catalogs,
    // while `[defaults].read_only = false` does NOT unlock a catalog that omitted `read_only`
    // (matching GooseDB fail-closed `goose-iceberg-workspace` semantics).
    let defaults_kill_switch = parse_goosefile_spec(
        "[defaults]\nread_only = true\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"./wh\"\nread_only = false\n",
    )
    .unwrap();
    assert_eq!(
        goosefile_warehouse_read_only(&defaults_kill_switch).unwrap(),
        Some(("lake".to_owned(), true))
    );

    let defaults_cannot_unlock = parse_goosefile_spec(
        "[defaults]\nread_only = false\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"./wh\"\n",
    )
    .unwrap();
    assert_eq!(
        goosefile_warehouse_read_only(&defaults_cannot_unlock).unwrap(),
        Some(("lake".to_owned(), true))
    );
}

#[test]
fn config_and_environment_credentials_stay_with_their_endpoint() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("config.toml");
    std::fs::write(
        &file,
        r#"[client]
connection="prod"
[connection.prod]
endpoint="http://prod:80"
bearer_token="from-config"
"#,
    )
    .unwrap();
    let env = env_map(&[
        ("GOOSE_CONFIG", file.to_str().unwrap()),
        ("GOOSE_ENDPOINT", "http://dev:80"),
        ("GOOSE_TOKEN", "from-env"),
    ]);
    let mut req = FlockConnectionRequest {
        allow_default_connection: true,
        ..Default::default()
    };
    let dev = resolve_flock_connection_with_env(&req, &env)?.unwrap();
    assert_eq!(dev.bearer_token.as_deref(), Some("from-env"));
    req.explicit_connection = Some("prod");
    let prod = resolve_flock_connection_with_env(&req, &env)?.unwrap();
    assert_eq!(prod.endpoint, "http://prod:80");
    assert_eq!(prod.bearer_token.as_deref(), Some("from-config"));
    req.explicit_endpoint = Some("http://other:80");
    assert!(
        resolve_flock_connection_with_env(&req, &env)?
            .unwrap()
            .bearer_token
            .is_none()
    );
    Ok(())
}

#[test]
fn goosefile_defaults_uses_canonical_catalog_key_and_rejects_private_drift_keys() {
    let spec = parse_goosefile_spec(
        "[defaults]\ncatalog = \"lake.analytics\"\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"./wh\"\nread_only = false\n",
    )
    .unwrap();
    assert_eq!(spec.defaults.catalog.as_deref(), Some("lake.analytics"));
    assert_eq!(
        spec.qualify("orders", true).unwrap(),
        "lake.analytics.orders"
    );

    for bad_key in ["use", "database"] {
        let err = parse_goosefile_spec(&format!(
            "[defaults]\n{bad_key} = \"lake.analytics\"\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"./wh\"\n"
        ))
        .unwrap_err();
        assert!(
            err.to_string().contains("unknown field"),
            "legacy `[defaults].{bad_key}` must be rejected for GooseDB SSOT parity: {err}"
        );
    }

    let role_err = parse_goosefile_spec(
        "[catalogs.lake]\ntype = \"iceberg\"\nuri = \"./wh\"\nallow_roles = [\"analyst\"]\n",
    )
    .unwrap_err();
    assert!(
        role_err.to_string().contains("goose.toml"),
        "allow_roles rejection should point to goose.toml: {role_err}"
    );
}

#[test]
fn directory_catalog_enforces_read_only_and_local_watermark_keeps_snapshots_immutable() {
    let ro_spec = parse_goosefile_spec(
        r#"
[catalogs.local_dir]
type = "directory"
uri = "./wh"
"#,
    )
    .unwrap();
    assert!(ro_spec.qualify("local_dir.orders", false).is_ok());
    let ro_err = ro_spec.qualify("local_dir.orders", true).unwrap_err();
    assert!(ro_err.to_string().contains("read_only"), "{ro_err}");

    let rw_spec = parse_goosefile_spec(
        r#"
[catalogs.local_dir]
type = "directory"
uri = "./wh"
read_only = false
"#,
    )
    .unwrap();
    assert!(rw_spec.qualify("local_dir.orders", true).is_ok());

    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("t_local");
    let meta_dir = table_dir.join("metadata");
    std::fs::create_dir_all(&meta_dir).unwrap();
    let orig_snap = json!({
        "snapshot-id": 77,
        "timestamp-ms": 1_700_000_000_000i64,
        "summary": { "operation": "append" }
    });
    std::fs::write(
        meta_dir.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&json!({
            "format-version": 2,
            "current-snapshot-id": 77,
            "last-updated-ms": 1_700_000_000_000i64,
            "properties": { "write.metadata.previous-versions-max": "1" },
            "snapshots": [orig_snap.clone()],
            "metadata-log": []
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(meta_dir.join("version-hint.text"), "1\n").unwrap();

    for i in 1..=3i64 {
        let wms = BTreeMap::from([("orders".to_owned(), i * 10)]);
        gooseflow_flock::advance_iceberg_watermark_metadata(&table_dir, 77, &wms, &wms, "abcdef01")
            .unwrap();
    }
    let doc = gooseflow_flock::loader::load_local_iceberg_metadata(&table_dir)
        .unwrap()
        .unwrap();
    assert_eq!(
        doc["snapshots"][0], orig_snap,
        "local watermark advance must never mutate committed snapshot summary in place"
    );
    assert_eq!(doc["properties"]["gooseflow.lineage_snapshot_id"], "77");
    assert_eq!(
        doc["properties"]["gooseflow.upstream_watermarks"],
        "orders=30"
    );
    assert_eq!(doc["metadata-log"].as_array().unwrap().len(), 1);
    let state = gooseflow_flock::loader::catalog_state_from_iceberg_metadata(&doc);
    assert_eq!(state.upstream_watermarks.get("orders"), Some(&30));
}
