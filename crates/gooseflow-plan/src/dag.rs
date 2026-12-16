// Copyright 2026 GooseFlow Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::DynamicTableSpec;
use crate::PlanError;

/// A validated schedule borrowing the original definitions. Base tables are external roots.
#[derive(Debug)]
pub struct TableDag<'a> {
    order: Vec<&'a DynamicTableSpec>,
}

impl<'a> TableDag<'a> {
    /// Resolve all names first so definitions can appear in any order.
    pub fn new(base_tables: &[&str], tables: &'a [DynamicTableSpec]) -> Result<Self, PlanError> {
        let mut bases = BTreeSet::new();
        for &base in base_tables {
            if !bases.insert(base) {
                return Err(PlanError::DuplicateTable(base.to_owned()));
            }
        }
        let mut specs = BTreeMap::new();
        for table in tables {
            let name = table.name.as_str();
            if bases.contains(name) || specs.insert(name, table).is_some() {
                return Err(PlanError::DuplicateTable(name.to_owned()));
            }
        }

        let mut incoming = BTreeMap::<_, BTreeSet<_>>::new();
        let mut outgoing = BTreeMap::<_, Vec<_>>::new();
        let mut ready = BTreeSet::new();
        for (&name, table) in &specs {
            table.inspect()?;
            let parents = incoming.entry(name).or_default();
            for source in &table.sources {
                let source = source.as_str();
                if specs.contains_key(source) {
                    parents.insert(source);
                    outgoing.entry(source).or_default().push(name);
                } else if !bases.contains(source) {
                    return Err(table.missing(source));
                }
            }
            if parents.is_empty() {
                ready.insert(name);
            }
        }

        let mut order = Vec::with_capacity(tables.len());
        while let Some(name) = ready.pop_first() {
            order.push(specs[name]);
            incoming.remove(name);
            if let Some(children) = outgoing.get(name) {
                for child in children {
                    let parents = incoming
                        .get_mut(child)
                        .expect("edge has an unscheduled child");
                    parents.remove(name);
                    if parents.is_empty() {
                        ready.insert(*child);
                    }
                }
            }
        }

        // Every remaining node has a remaining parent. Follow dependencies until a name repeats,
        // then omit the acyclic prefix (a consumer blocked by the cycle).
        if let Some(&start) = incoming.keys().next() {
            let mut path = Vec::new();
            let mut seen = BTreeMap::new();
            let mut node = start;
            loop {
                if let Some(offset) = seen.insert(node, path.len()) {
                    path.push(node.to_owned());
                    return Err(PlanError::Cycle(path.split_off(offset)));
                }
                path.push(node.to_owned());
                node = incoming[node].first().expect("remaining node has a parent");
            }
        }
        Ok(Self { order })
    }

    /// Kahn order with lexicographic tie-breaking among all currently ready tables.
    pub fn topological_order(&self) -> &[&'a DynamicTableSpec] {
        &self.order
    }
}
