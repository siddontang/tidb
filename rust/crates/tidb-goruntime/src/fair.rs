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

//! The heavy-tenant rule on one worker (not in Go, whose process serves one
//! keyspace).
//!
//! Each worker keeps every tenant's use of it over the last ~100 ms
//! ([`WorkerShare`], a decayed average over 10 ms ticks, decided again
//! every tick). While another tenant has work on the worker, a tenant
//! that took more than its share of the worker over that window is over:
//! its goroutines wait in a back queue ([`BackQueue`]) behind every other
//! tenant's ready goroutines, whatever their priority (the tenant is picked
//! first, then the priority within it, so a high-priority queue cannot pass
//! the rule). The back queue as a whole still gets at least one pick in
//! [`FLOOR`] while both queues have work, rotating among its tenants, so an
//! over tenant is slowed and never starved, also when there are many.
//!
//! A tenant's share of a worker is its weight over the weights of the
//! tenants using the worker in the window or waiting on it (the weight is
//! the tenant's RU limit when every one of them has one, else they are
//! equal), of the time those tenants used the worker (at least half the
//! window, so light use of an idle worker is never over).
//! [`crate::tenant::UNTAGGED`] work (the runtime's own goroutines,
//! background loops, every goroutine of a single-keyspace node) is never
//! over, so a node serving one keyspace schedules exactly as before.

use std::collections::VecDeque;
use std::sync::LazyLock;

/// Whether the rule is on: `TIDB_TENANT_BACK_QUEUE`, on unless `off` (for
/// A/B measurement).
pub(crate) static BACK_QUEUE_ON: LazyLock<bool> =
    LazyLock::new(|| std::env::var("TIDB_TENANT_BACK_QUEUE").map_or(true, |value| value.trim() != "off"));

/// A worker's use is averaged over ticks of this length: each tick the
/// average keeps 9/10 of itself and adds the tick's use, so it spans about
/// the last 100 ms, and the over set is decided again every tick.
pub(crate) const TICK_NS: u64 = 10_000_000;

/// The back queue gets at least one pick in this many while the front has
/// work too.
pub(crate) const FLOOR: u32 = 8;

/// Every this many back-queue picks scan a tenant's classes from the lowest,
/// as the front queues do ([`crate::proc`]'s `STARVATION_PICK`).
const BACK_STARVATION_PICK: u32 = 16;

/// Each tenant's use of one worker over the last ~100 ms, and the tenants
/// over their share of it.
pub(crate) struct WorkerShare {
    /// Use in the current tick, and the decayed use before it, by tenant
    /// slot index (nanoseconds).
    cur: Vec<u64>,
    avg: Vec<u64>,
    /// The slots with use in either.
    touched: Vec<usize>,
    /// Slots with no use that have a goroutine waiting on the worker (they
    /// count for the share until the tick ends).
    arrived: Vec<usize>,
    tick_start: u64,
    /// The worker's wall time, decayed as the use is.
    capacity: u64,
    over: Vec<bool>,
    over_count: usize,
    /// The slots whose over flag the last evaluation changed, and how.
    changes: Vec<(usize, bool)>,
}

impl WorkerShare {
    pub(crate) fn new(now: u64) -> Self {
        Self {
            cur: Vec::new(),
            avg: Vec::new(),
            touched: Vec::new(),
            arrived: Vec::new(),
            tick_start: now,
            capacity: 0,
            over: Vec::new(),
            over_count: 0,
            changes: Vec::new(),
        }
    }

    fn grow(&mut self, slot: usize) {
        if self.cur.len() <= slot {
            self.cur.resize(slot + 1, 0);
            self.avg.resize(slot + 1, 0);
            self.over.resize(slot + 1, false);
        }
    }

    /// Whether any tenant is over its share.
    #[inline]
    pub(crate) fn any_over(&self) -> bool {
        self.over_count != 0
    }

    /// Whether tenant `slot` is over its share.
    #[inline]
    pub(crate) fn is_over(&self, slot: usize) -> bool {
        self.over.get(slot).copied().unwrap_or(false)
    }

    /// Whether tenant `slot` already counts for the share (used the worker
    /// lately, or arrived this tick).
    #[inline]
    pub(crate) fn knows(&self, slot: usize) -> bool {
        self.in_window(slot) || self.arrived.contains(&slot)
    }

    fn in_window(&self, slot: usize) -> bool {
        self.cur.get(slot).is_some_and(|cur| *cur != 0) || self.avg.get(slot).is_some_and(|avg| *avg != 0)
    }

    /// The slots whose over flag the last call that answered `true` changed.
    pub(crate) fn changes(&self) -> &[(usize, bool)] {
        &self.changes
    }

    /// A poll of tenant `slot` that used `ns` ended at `now`. Answers
    /// whether the over set changed ([`Self::changes`]).
    pub(crate) fn account(&mut self, slot: usize, ns: u64, now: u64, weight: impl Fn(usize) -> u32) -> bool {
        if slot == 0 {
            return false;
        }
        let ticked = self.tick(now);
        self.grow(slot);
        if !self.in_window(slot) {
            self.touched.push(slot);
        }
        self.cur[slot] = self.cur[slot].saturating_add(ns.max(1));
        ticked && self.evaluate(now, weight)
    }

    /// A goroutine of tenant `slot` became runnable at `now`: a tenant new
    /// to the window joins the share, and the over set is evaluated again.
    /// Answers whether it changed ([`Self::changes`]).
    pub(crate) fn arrive(&mut self, slot: usize, now: u64, weight: impl Fn(usize) -> u32) -> bool {
        if slot == 0 || self.knows(slot) {
            return false;
        }
        self.tick(now);
        self.grow(slot);
        self.arrived.push(slot);
        self.evaluate(now, weight)
    }

    /// Folds the ticks that ended into the averages; answers whether any
    /// did.
    fn tick(&mut self, now: u64) -> bool {
        let elapsed = now.saturating_sub(self.tick_start);
        if elapsed < TICK_NS {
            return false;
        }
        let ticks = elapsed / TICK_NS;
        let (cur, avg) = (&mut self.cur, &mut self.avg);
        self.touched.retain(|slot| {
            let mut decayed = avg[*slot];
            for _ in 0..ticks.min(64) {
                decayed -= decayed / 10;
            }
            avg[*slot] = if ticks >= 64 { 0 } else { decayed + cur[*slot] };
            cur[*slot] = 0;
            avg[*slot] != 0
        });
        let mut capacity = self.capacity;
        for _ in 0..ticks.min(64) {
            capacity = capacity - capacity / 10 + TICK_NS;
        }
        self.capacity = capacity;
        self.arrived.clear();
        self.tick_start = now;
        true
    }

    /// Marks the tenants over their share as of `now`; answers whether the
    /// set changed ([`Self::changes`]).
    pub(crate) fn evaluate(&mut self, now: u64, weight: impl Fn(usize) -> u32) -> bool {
        self.changes.clear();
        // At least five ticks, so a tenant that just started is not over.
        let window = u128::from((self.capacity + now.saturating_sub(self.tick_start)).max(5 * TICK_NS));
        let active = self.touched.len() + self.arrived.len();
        let members = || self.touched.iter().chain(&self.arrived).copied();
        let weights_known = members().all(|slot| weight(slot) != 0);
        let weight_of = |slot: usize| if weights_known { u128::from(weight(slot)) } else { 1 };
        let total_weight: u128 = members().map(weight_of).sum();
        let used_by = |slot: usize| u128::from(self.cur[slot]) + u128::from(self.avg[slot]);
        // The tenants' share is of the time they used: work the worker does
        // outside goroutine polls (its I/O driver and tokio tasks) or for no
        // tenant does not dilute it. On a worker idle for more than half the
        // window the base is half the window, so light use is never over.
        let base = members().map(used_by).sum::<u128>().max(window / 2);
        let mut next = Vec::new();
        if active >= 2 {
            for slot in members() {
                // Over when used > base x weight / total weight, with a
                // 1/16 margin so even shares measured at a poll's end do not
                // flap.
                if used_by(slot) * total_weight * 16 > base * weight_of(slot) * 17 {
                    next.push(slot);
                }
            }
        }
        for (slot, over) in self.over.iter_mut().enumerate() {
            let now_over = next.contains(&slot);
            if *over != now_over {
                *over = now_over;
                self.changes.push((slot, now_over));
            }
        }
        self.over_count = next.len();
        !self.changes.is_empty()
    }
}

/// The over tenants' runnable goroutines on one worker: a queue per
/// priority class for each tenant, picked in turn.
pub(crate) struct BackQueue<T, const CLASSES: usize> {
    tenants: Vec<(usize, [VecDeque<T>; CLASSES])>,
    len: usize,
    /// The tenant whose turn is next.
    next: usize,
    /// Front picks since the back queue's last pick.
    front_picks: u32,
    picks: u32,
}

impl<T, const CLASSES: usize> Default for BackQueue<T, CLASSES> {
    fn default() -> Self {
        Self { tenants: Vec::new(), len: 0, next: 0, front_picks: 0, picks: 0 }
    }
}

impl<T, const CLASSES: usize> BackQueue<T, CLASSES> {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(crate) fn push(&mut self, slot: usize, class: usize, item: T) {
        let class = class.min(CLASSES - 1);
        let queues = match self.tenants.iter().position(|(tenant, _)| *tenant == slot) {
            Some(at) => &mut self.tenants[at].1,
            None => {
                self.tenants.push((slot, std::array::from_fn(|_| VecDeque::new())));
                &mut self.tenants.last_mut().expect("just pushed").1
            }
        };
        queues[class].push_back(item);
        self.len += 1;
    }

    /// Whether this pick goes to the back queue: when the front has no
    /// work, or at least once in [`FLOOR`] picks while it has.
    pub(crate) fn takes_turn(&mut self, front_has_work: bool) -> bool {
        if self.len == 0 {
            self.front_picks = 0;
            return false;
        }
        if !front_has_work || self.front_picks + 1 >= FLOOR {
            self.front_picks = 0;
            return true;
        }
        self.front_picks += 1;
        false
    }

    /// The next tenant's (in turn) next goroutine: its highest class first,
    /// every [`BACK_STARVATION_PICK`]th pick its lowest.
    pub(crate) fn pop(&mut self) -> Option<T> {
        if self.len == 0 {
            return None;
        }
        self.picks = self.picks.wrapping_add(1);
        let lowest_first = self.picks.is_multiple_of(BACK_STARVATION_PICK);
        let count = self.tenants.len();
        for offset in 0..count {
            let at = (self.next + offset) % count;
            let queues = &mut self.tenants[at].1;
            let item = if lowest_first {
                queues.iter_mut().rev().find_map(VecDeque::pop_front)
            } else {
                queues.iter_mut().find_map(VecDeque::pop_front)
            };
            if let Some(item) = item {
                self.len -= 1;
                self.next = (at + 1) % count;
                return Some(item);
            }
        }
        None
    }

    /// Removes tenant `slot`'s queues (it is no longer over).
    pub(crate) fn take(&mut self, slot: usize) -> Option<[VecDeque<T>; CLASSES]> {
        let at = self.tenants.iter().position(|(tenant, _)| *tenant == slot)?;
        let (_, queues) = self.tenants.remove(at);
        self.len -= queues.iter().map(VecDeque::len).sum::<usize>();
        if self.next > at {
            self.next -= 1;
        }
        if self.next >= self.tenants.len() {
            self.next = 0;
        }
        Some(queues)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    fn equal(_: usize) -> u32 {
        0
    }

    #[test]
    fn a_tenant_alone_is_never_over() {
        let mut share = WorkerShare::new(0);
        for at in 1..=200 {
            share.account(1, MS, at * MS, equal);
        }
        assert!(!share.any_over());
        // Untagged work never counts.
        assert!(!share.arrive(0, 201 * MS, equal));
        assert!(!share.any_over());
    }

    #[test]
    fn a_tenant_over_its_share_is_over_once_another_waits() {
        let mut share = WorkerShare::new(0);
        // Tenant 1 used the whole worker for 120 ms.
        for at in 1..=120 {
            share.account(1, MS, at * MS, equal);
        }
        assert!(!share.any_over());
        // Tenant 2 has a goroutine waiting: 1 used more than half.
        assert!(share.arrive(2, 121 * MS, equal));
        assert_eq!(share.changes(), &[(1, true)]);
        assert!(share.is_over(1) && !share.is_over(2));
        // Both use half of the worker for a while: nobody is over.
        let mut changed = Vec::new();
        for at in 122..=500 {
            if share.account(if at % 2 == 0 { 1 } else { 2 }, MS, at * MS, equal) {
                changed.extend_from_slice(share.changes());
            }
        }
        assert!(!share.any_over(), "{changed:?}");
        assert!(changed.contains(&(1, false)));
    }

    #[test]
    fn the_share_follows_ru_limits_when_every_tenant_has_one() {
        let mut share = WorkerShare::new(0);
        // 1 used 70%, 2 used 30% of the window.
        for at in 1..=100 {
            share.account(if at % 10 < 7 { 1 } else { 2 }, MS, at * MS, equal);
        }
        // Equal shares: 1 is over.
        share.evaluate(100 * MS, equal);
        assert!(share.is_over(1));
        // Limits 3:1: 1's share is 75%, 2's 25%: 2 is over.
        share.evaluate(100 * MS, |slot| if slot == 1 { 3000 } else { 1000 });
        assert!(!share.is_over(1) && share.is_over(2));
        // One tenant without a limit: equal again.
        share.evaluate(100 * MS, |slot| if slot == 1 { 3000 } else { 0 });
        assert!(share.is_over(1) && !share.is_over(2));
    }

    #[test]
    fn an_idle_worker_forgets_old_use() {
        let mut share = WorkerShare::new(0);
        for at in 1..=100 {
            share.account(1, MS, at * MS, equal);
        }
        // A second later: 1's old use is gone, so 2's arrival makes no one over.
        share.account(1, MS, 1_100 * MS, equal);
        assert!(!share.arrive(2, 1_101 * MS, equal));
        assert!(!share.any_over());
    }

    #[test]
    fn the_back_queue_gets_one_pick_in_eight_while_both_have_work() {
        let mut back: BackQueue<u32, 3> = BackQueue::default();
        assert!(!back.takes_turn(true));
        back.push(1, 1, 10);
        back.push(1, 1, 11);
        let turns: Vec<bool> = (0..16).map(|_| back.takes_turn(true)).collect();
        assert_eq!(turns.iter().filter(|turn| **turn).count(), 2);
        assert_eq!(turns.iter().position(|turn| *turn), Some(7));
        // With the front empty, every pick is the back queue's.
        assert!(back.takes_turn(false));
        assert!(back.takes_turn(false));
    }

    #[test]
    fn the_back_queue_rotates_among_its_tenants() {
        let mut back: BackQueue<(usize, u32), 3> = BackQueue::default();
        // Tenant 1 has many goroutines (sessions), 2 and 3 one each.
        for n in 0..6 {
            back.push(1, 1, (1, n));
        }
        back.push(2, 1, (2, 0));
        back.push(3, 1, (3, 0));
        let order: Vec<usize> = std::iter::from_fn(|| back.pop()).map(|(tenant, _)| tenant).collect();
        assert_eq!(&order[..3], &[1, 2, 3], "one pick per tenant in turn, not per goroutine");
        assert_eq!(order.len(), 8);
        assert!(back.is_empty());
    }

    #[test]
    fn priority_applies_within_a_back_tenant_only() {
        let mut back: BackQueue<&str, 3> = BackQueue::default();
        back.push(1, 2, "1-low");
        back.push(1, 0, "1-high");
        back.push(2, 2, "2-low");
        // Tenant 1's turn: its high goroutine; then 2's turn, though 1 still
        // has a goroutine and 2's is low.
        assert_eq!(back.pop(), Some("1-high"));
        assert_eq!(back.pop(), Some("2-low"));
        assert_eq!(back.pop(), Some("1-low"));
    }

    #[test]
    fn a_tenant_leaving_the_back_queue_takes_its_goroutines() {
        let mut back: BackQueue<u32, 3> = BackQueue::default();
        back.push(1, 0, 1);
        back.push(2, 1, 2);
        back.push(2, 2, 3);
        let taken = back.take(2).unwrap();
        assert_eq!(taken.iter().map(VecDeque::len).sum::<usize>(), 2);
        assert_eq!(back.pop(), Some(1));
        assert!(back.is_empty() && back.take(2).is_none());
    }
}
