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

use super::{BUSY_PERMILLE, PACKED_GOROUTINES};
use std::sync::atomic::{AtomicU64, Ordering};

// All workers forget recent placements together, even if an idle worker
// has not published another sample. Store the window and count in one
// word so concurrent acceptors cannot reset a newer window.
#[derive(Default)]
pub(super) struct Arrivals(AtomicU64);

const COUNT_BITS: u32 = 24;
const COUNT_MASK: u64 = (1 << COUNT_BITS) - 1;

fn window(now: u64) -> u64 {
    (now / 20) << COUNT_BITS
}

impl Arrivals {
    pub(super) fn rank(&self, now: u64, load: u32, placed: usize) -> (u64, usize, u32) {
        let state = self.0.load(Ordering::Relaxed);
        let recent = if state & !COUNT_MASK == window(now) {
            state & COUNT_MASK
        } else {
            0
        };
        // Estimate work in units of one connection. Small fluctuations
        // in a sample should not override the number already placed.
        let slots = PACKED_GOROUTINES as u64;
        let used = if load >= BUSY_PERMILLE {
            slots
        } else {
            u64::from(load) * slots / 1000
        };
        (used + recent, placed, load)
    }

    pub(super) fn add(&self, now: u64) {
        let current = window(now);
        let _ = self
            .0
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |state| {
                let previous = state & !COUNT_MASK;
                if current == previous {
                    (state & COUNT_MASK < COUNT_MASK).then(|| state + 1)
                } else if current.wrapping_sub(previous) < 1 << 63 {
                    Some(current | 1)
                } else {
                    None
                }
            });
    }
}

#[test]
fn an_idle_worker_forgets_placements_without_a_new_load_sample() {
    let recent = Arrivals::default();
    recent.add(40);
    recent.add(45);
    assert_eq!(recent.rank(59, 0, 30), (2, 30, 0));
    assert_eq!(recent.rank(60, 0, 30), (0, 30, 0));
    recent.add(65);
    recent.add(59);
    assert_eq!(recent.rank(66, 0, 30), (1, 30, 0));
}
