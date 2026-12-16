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

//! JSON CLI for GooseFlow Flock Flow Table cascades and offline capacity simulation.
mod flock_cmd;

use gooseflow_flock::FlockError;
use gooseflow_flock::Result;
use gooseflow_flock::error::ResultExt;
use gooseflow_flock::error::bail;
use gooseflow_plan::sim::SimulationConfig;
use gooseflow_plan::sim::SimulationScenario;
use gooseflow_plan::sim::simulate;
use serde::Deserialize;
use serde_json::Value;
use serde_json::to_value;

const HELP: &str = "Usage:
  gooseflow flock <validate|plan|up|control|status|pause|resume|recompute> MODELS_PATH [OPTIONS...]
  gooseflow simulate SCENARIO.json
  gooseflow --version

Subcommands:
  flock     Validate, plan, execute, or continuously reconcile SQL Flow Table cascades over Flock (`goose serve`)
  simulate  Run offline discrete-event capacity and freshness simulation from a JSON scenario file";

const SIMULATE_HELP: &str = "Usage:
  gooseflow simulate SCENARIO.json

Run offline discrete-event capacity and freshness simulation from a JSON scenario file.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SimulationInput {
    config: SimulationConfig,
    scenario: SimulationScenario,
}

fn main() -> std::process::ExitCode {
    match run_main() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn run_main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if matches!(args.as_slice(), [flag] if flag == "--help" || flag == "-h") {
        println!("{HELP}");
        return Ok(());
    }
    if matches!(args.as_slice(), [flag] if flag == "--version" || flag == "-V") {
        println!("gooseflow {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let [cmd, arg, extra @ ..] = args.as_slice() else {
        bail!(FlockError::new(HELP));
    };
    if cmd == "simulate" && (arg == "--help" || arg == "-h") {
        println!("{SIMULATE_HELP}");
        return Ok(());
    }
    if cmd == "flock"
        && let Some(help_text) = flock_cmd::help_for_args(arg, extra)
    {
        println!("{help_text}");
        return Ok(());
    }
    let output = run_cli(cmd, arg, extra)?;
    let rendered = serde_json::to_string_pretty(&output)
        .or_raise(|| FlockError::new("formatting JSON CLI output"))?;
    println!("{rendered}");
    Ok(())
}

fn run_cli(cmd: &str, arg: &str, extra: &[String]) -> Result<Value> {
    match cmd {
        "flock" => flock_cmd::run_flock_cli(arg, extra),
        "simulate" => {
            if !extra.is_empty() {
                bail!(FlockError::new(format!(
                    "unexpected extra arguments for `simulate`\n{SIMULATE_HELP}"
                )));
            }
            let raw = std::fs::read(arg)
                .or_raise(|| FlockError::new(format!("reading simulation scenario {arg}")))?;
            let input: SimulationInput = serde_json::from_slice(&raw)
                .or_raise(|| FlockError::new("invalid simulation scenario JSON"))?;
            let report = simulate(&input.config, &input.scenario)
                .map_err(|e| FlockError::new(format!("simulation failed: {e}")))?;
            to_value(report).or_raise(|| FlockError::new("serializing simulation report JSON"))
        }
        other => bail!(FlockError::new(format!(
            "unknown subcommand `{other}`\n{HELP}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_simulate_runs_offline_scenario() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| FlockError::new("creating tempdir"))?;
        let path = dir.path().join("scenario.json");
        let payload = serde_json::json!({
            "config": {
                "horizon_ms": 30_000u64,
                "seed": 1u64,
                "workers": 2usize,
                "memory_credit_bytes": 1_073_741_824u64,
                "poll_ms": 1_000u64,
                "max_observation_age_ms": 10_000u64,
                "shed_at": null
            },
            "scenario": {
                "sources": [],
                "tables": [],
                "costs": {},
                "scale": {}
            }
        });
        std::fs::write(&path, serde_json::to_vec_pretty(&payload).unwrap())
            .or_raise(|| FlockError::new("writing scenario"))?;
        let out = run_cli("simulate", path.to_str().unwrap(), &[])?;
        assert!(out.is_object());
        Ok(())
    }

    #[test]
    fn cli_examples_are_valid_and_runnable() -> Result<()> {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let models = root.join("examples/models.sql");
        let goosefile = root.join("examples/Goosefile");
        let scenario = root.join("examples/scenario.json");

        let val = run_cli(
            "flock",
            "validate",
            &[
                models.to_string_lossy().into_owned(),
                "--goosefile".to_owned(),
                goosefile.to_string_lossy().into_owned(),
            ],
        )?;
        assert_eq!(val["valid"].as_bool(), Some(true));
        assert_eq!(val["models"].as_u64(), Some(3));

        let sim = run_cli("simulate", &scenario.to_string_lossy(), &[])?;
        assert!(sim.is_object());
        Ok(())
    }
}
