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

use gooseflow_flock::*;
#[test]
fn randomized_source_changes_propagate_once_through_diamond() -> Result<()> {
    let models = parse_models_sql(
        "CREATE FLOW TABLE a FRESHNESS=DOWNSTREAM AS SELECT id FROM src; CREATE FLOW TABLE b FRESHNESS=DOWNSTREAM AS SELECT id FROM src; CREATE FLOW TABLE c FRESHNESS='1s' AS SELECT a.id FROM a JOIN b ON a.id=b.id;",
    )?;
    let controller = FlockController::new(CascadeOrchestrator {
        executor: InMemoryFlockExecutor::default(),
        workspace_dsl: None,
        tenant_map: TenantPriorityMap::default(),
    });
    let mut catalog = BTreeMap::new();
    let mut seed = 1234567u64;
    let mut previous = None;
    for i in 1..=128 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let changed = i == 1 || seed >> 62 != 0;
        if changed {
            catalog.insert(
                "src".into(),
                TableCatalogState {
                    current_snapshot_id: Some(i as i64),
                    ..Default::default()
                },
            );
        }
        let report = controller.run_tick(
            i,
            &["src"],
            &models,
            &mut catalog,
            i as i64 * 2000,
            &Default::default(),
        )?;
        let current = catalog["c"].current_snapshot_id;
        assert_eq!(current != previous, changed, "tick {i}");
        if !changed {
            assert_eq!(report.wake_tier, WakeTier::L0Idle);
        }
        previous = current;
    }
    Ok(())
}
