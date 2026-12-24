// Copyright 2026 PingCAP, Inc.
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

//! Actual cardinality for Go's EXPLAIN ANALYZE FORMAT='true_card_cost'.

use super::{PhysicalPlan, Ver2Coster};
use crate::flat_plan::{FlatOrigin, FlatPhysicalPlan};
use tidb_planner_costusage::{
    COST_FLAG_RECALCULATE, COST_FLAG_TRACE, COST_FLAG_USE_TRUE_CARDINALITY, PlanCostOption,
};
use tidb_sessionctx::StmtContext;

#[derive(Clone, Copy, Default)]
pub(super) struct ActualRows {
    pub(super) total: f64,
    pub(super) per_probe: f64,
}

impl ActualRows {
    fn new(rows: i64, probes: f64) -> Self {
        let total = rows.max(0) as f64;
        Self {
            total,
            per_probe: if probes > 0.0 { total / probes } else { 0.0 },
        }
    }
}

impl Ver2Coster {
    /// Go getCardinality and getActualProbeCntFromProbeParents. Snapshot
    /// runtime rows before pricing any parent, including the reader subtrees
    /// which aren't in PhysicalPlan::children(). Keep display estimates intact.
    #[must_use]
    pub fn with_actual_rows(mut self, ctx: &StmtContext, flat: &FlatPhysicalPlan<'_>) -> Self {
        let source = ctx.executor_runtime_stats_source();
        let mut actual = hashbrown::HashMap::new();
        for tree in std::iter::once(&flat.main).chain(&flat.ctes).chain(&flat.scalar_sub_queries) {
            let mut probes = vec![1.0; tree.len()];
            for (index, node) in tree.iter().enumerate() {
                let FlatOrigin::Plan(plan) = node.origin else {
                    continue;
                };
                let n = probes[index];
                let id = i64::from(plan.id());
                let rows = source.and_then(|s| {
                    s.plan_act_rows(id).or_else(|| s.cop_runtime_info(id).map(|info| info.act_rows))
                });
                actual.insert(std::ptr::from_ref(plan) as usize, ActualRows::new(rows.unwrap_or(0), n));
                for &child in &node.children_idx {
                    probes[child] = n;
                }
                // Only the inner child of an index join or Apply has this
                // probe parent. Go counts one probe for missing outer stats,
                // and no probes when the outer child actually returned zero.
                if matches!(plan, PhysicalPlan::Apply(_) | PhysicalPlan::IndexJoin(_) | PhysicalPlan::IndexHashJoin(_))
                {
                    let [left, right] = node.children_idx.as_slice() else { continue };
                    let (inner, outer) = if tree[*left].label == crate::flat_plan::FlatOperatorLabel::ProbeSide {
                        (*left, *right)
                    } else {
                        (*right, *left)
                    };
                    let id = i64::from(tree[outer].origin.id());
                    let count = source.and_then(|s| {
                        s.cop_runtime_info(id).map(|info| info.act_rows).or_else(|| s.plan_act_rows(id))
                    });
                    probes[inner] *= count.unwrap_or(1) as f64;
                }
            }
        }
        self.actual_rows = Some(std::rc::Rc::new(actual));
        let mut option = PlanCostOption::new();
        option.with_cost_flag(COST_FLAG_RECALCULATE | COST_FLAG_TRACE | COST_FLAG_USE_TRUE_CARDINALITY);
        self.with_explain_cache().with_cost_option(option)
    }

    pub(super) fn actual(&self, plan: &PhysicalPlan) -> Option<ActualRows> {
        self.actual_rows.as_ref().map(|rows| {
            rows.get(&(std::ptr::from_ref(plan) as usize)).copied().unwrap_or_default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::ActualRows;

    #[test]
    fn actual_cardinality_is_per_probe_without_an_estimate_floor() {
        let rows = ActualRows::new(6, 4.0);
        assert_eq!(rows.per_probe, 1.5);
        assert_eq!(rows.total, 6.0);
        assert_eq!(ActualRows::new(0, 1.0).per_probe, 0.0);
        assert_eq!(ActualRows::new(1, 0.0).per_probe, 0.0);
        assert_eq!(ActualRows::new(-1, 1.0).per_probe, 0.0);
    }
}
