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

use super::*;

fn workers_with_load(loads: &[u32]) -> Workers {
    let shared = loads
        .iter()
        .map(|&load| {
            let (jobs, _) = tokio::sync::mpsc::unbounded_channel();
            Arc::new(Shared {
                jobs,
                arrivals: arrivals::Arrivals::default(),
                placed: AtomicUsize::new(PACKED_GOROUTINES),
                busy_permille: std::sync::atomic::AtomicU32::new(load),
                measured_at: std::sync::atomic::AtomicU64::new(0),
            })
        })
        .collect();
    Workers { shared }
}

#[test]
fn a_burst_between_load_samples_uses_all_workers_with_room() {
    let pool = workers_with_load(&[5, 8, 4, 6]);
    for _ in 0..48 {
        place(&pool, 0).placed.fetch_add(1, Ordering::Relaxed);
    }
    let counts: Vec<_> = pool
        .shared
        .iter()
        .map(|w| w.placed.load(Ordering::Relaxed))
        .collect();
    assert_eq!(counts, [16, 16, 16, 16]);
}

#[test]
fn a_busy_worker_with_fewer_connections_is_skipped() {
    let pool = workers_with_load(&[BUSY_PERMILLE, 100, 50]);
    pool.shared[0].placed.store(1, Ordering::Relaxed);
    assert!(Arc::ptr_eq(place(&pool, 0), &pool.shared[2]));
}

#[test]
fn a_burst_spreads_when_all_workers_are_saturated() {
    let pool = workers_with_load(&[700, 950, 999, 1000]);
    for _ in 0..48 {
        place(&pool, 0).placed.fetch_add(1, Ordering::Relaxed);
    }
    let counts: Vec<_> = pool
        .shared
        .iter()
        .map(|w| w.placed.load(Ordering::Relaxed))
        .collect();
    assert_eq!(counts, [16; 4]);
}

#[test]
fn fresh_samples_favor_the_idle_workers_on_a_slow_arrival() {
    let pool = workers_with_load(&[650, 0, 0, 0]);
    for (worker, count) in pool.shared.iter().zip([16, 20, 20, 20]) {
        worker.placed.store(count, Ordering::Relaxed);
    }
    assert!(!Arc::ptr_eq(place(&pool, 0), &pool.shared[0]));
}

#[test]
fn unequal_loads_across_a_window_boundary_do_not_concentrate_a_burst() {
    for before in 1..48 {
        let pool = workers_with_load(&[0, 300, 300, 300]);
        // The samples were recorded at 0. At 20 they are still fresh
        // but the placement window has rolled over. At 21 all loads read 0.
        for i in 0..48 {
            let now = if i < before { 19 } else { 20 };
            place(&pool, now).placed.fetch_add(1, Ordering::Relaxed);
        }
        // A one-slot advantage can put one more session on the first
        // worker across this boundary, regardless of where the burst splits.
        for worker in &pool.shared {
            let count = worker.placed.load(Ordering::Relaxed);
            assert!((15..=17).contains(&count), "split at {before}, got {count}");
        }
    }
}
