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

//! JSON CLI library for GooseFlow Flock Flow Table cascades and offline capacity simulation.

pub mod flock_cmd;
pub mod lambda;
pub mod optimize_cmd;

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

pub const HELP: &str = flock_cmd::FLOCK_HELP;
pub const SIMULATE_HELP: &str = "Usage:
  gooseflow simulate SCENARIO.json

Run offline discrete-event capacity and freshness simulation from a JSON scenario file.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SimulationInput {
    config: SimulationConfig,
    scenario: SimulationScenario,
}

/// Format an `exn::Exn` error tree cleanly for CLI stderr output, preserving
/// the full cause chain without noisy source-location backtraces.
pub fn format_error_chain(err: &gooseflow_flock::error::Exn<FlockError>) -> String {
    fn collect_causes(frame: &gooseflow_flock::error::Frame, out: &mut Vec<String>) {
        let msg = frame.error().to_string();
        if !msg.is_empty() && out.last().is_none_or(|prev| prev != &msg) {
            out.push(msg);
        }
        for child in frame.children() {
            collect_causes(child, out);
        }
    }

    let mut parts = Vec::new();
    collect_causes(err.frame(), &mut parts);
    match parts.as_slice() {
        [] => err.to_string(),
        [only] => only.clone(),
        [head, rest @ ..] => {
            let mut rendered = head.clone();
            for cause in rest {
                rendered.push_str("\n  caused by: ");
                rendered.push_str(cause);
            }
            rendered
        }
    }
}

pub fn run_main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.is_empty()
        && let Ok(api) = std::env::var("AWS_LAMBDA_RUNTIME_API")
        && !api.trim().is_empty()
    {
        return lambda::run_lambda_runtime(&api, None);
    }
    if matches!(args.as_slice(), [flag] if flag == "--help" || flag == "-h") {
        println!("{HELP}");
        return Ok(());
    }
    if matches!(args.as_slice(), [flag] if flag == "--version" || flag == "-V") {
        println!("gooseflow {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if matches!(args.as_slice(), [cmd] if cmd == "optimize") {
        let output = optimize_cmd::run_optimize_cli(&[])?;
        let rendered = serde_json::to_string_pretty(&output)
            .or_raise(|| FlockError::new("formatting JSON CLI output"))?;
        println!("{rendered}");
        return Ok(());
    }
    if matches!(args.as_slice(), [cmd] if cmd == "simulate") {
        bail!(FlockError::new(format!(
            "missing scenario JSON path\n{SIMULATE_HELP}"
        )));
    }
    let [cmd, arg, extra @ ..] = args.as_slice() else {
        bail!(FlockError::new(HELP));
    };
    if cmd == "simulate" && (arg == "--help" || arg == "-h") {
        println!("{SIMULATE_HELP}");
        return Ok(());
    }
    if cmd == "optimize"
        && (arg == "--help" || arg == "-h" || extra.iter().any(|a| a == "--help" || a == "-h"))
    {
        println!("{}", optimize_cmd::OPTIMIZE_HELP);
        return Ok(());
    }
    if arg == "--help" || arg == "-h" || extra.iter().any(|a| a == "--help" || a == "-h") {
        println!("{HELP}");
        return Ok(());
    }
    let output = run_cli(cmd, arg, extra)?;
    let rendered = serde_json::to_string_pretty(&output)
        .or_raise(|| FlockError::new("formatting JSON CLI output"))?;
    println!("{rendered}");
    Ok(())
}

pub fn run_cli(cmd: &str, arg: &str, extra: &[String]) -> Result<Value> {
    match cmd {
        "up" | "validate" | "plan" | "status" | "pause" | "resume" | "recompute" => {
            flock_cmd::run_flock_cli(cmd, &[&[arg.to_owned()][..], extra].concat())
        }
        "optimize" => optimize_cmd::run_optimize_cli(&[&[arg.to_owned()][..], extra].concat()),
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
