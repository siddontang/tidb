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

//! The cost of one goroutine poll (a measurement, not a check): a goroutine
//! yields in a loop, so every turn is one `run_g` and one resume and
//! suspend. Run it on two builds to see what a change to the poll path
//! costs:
//!
//! `GOMAXPROCS=1 cargo test --release -p tidb-goruntime --test poll_cost -- --ignored --nocapture`

use std::time::{Duration, Instant};

use tidb_goruntime::proc;

const STACK: usize = 256 * 1024;
const POLLS: u32 = 2_000_000;

#[test]
#[ignore = "a measurement: run with --ignored --nocapture"]
fn nanoseconds_per_poll() {
    measure("poll_cost", None);
}

/// As [`nanoseconds_per_poll`], the goroutine tagged with a tenant, as on a
/// multi-keyspace node with one active keyspace.
#[test]
#[ignore = "a measurement: run with --ignored --nocapture"]
fn nanoseconds_per_tagged_poll() {
    measure("poll_cost_tagged", Some(tidb_goruntime::tenant::register("poll-cost", None)));
}

/// The cost of a [`proc::preempt_point`] that does not yield (the check an
/// operator makes per chunk).
#[test]
#[ignore = "a measurement: run with --ignored --nocapture"]
fn nanoseconds_per_preempt_check() {
    let rounds: Vec<Duration> = (0..7)
        .map(|_| {
            proc::spawn(STACK, || {
                let started = Instant::now();
                for _ in 0..POLLS {
                    proc::preempt_point();
                    std::hint::black_box(());
                }
                started.elapsed()
            })
            .unwrap()
            .join()
            .unwrap()
        })
        .collect();
    report("preempt_check", &rounds);
}

fn measure(name: &str, tenant: Option<tidb_goruntime::tenant::TenantSlot>) {
    let rounds: Vec<Duration> = (0..7)
        .map(|_| {
            proc::spawn(STACK, move || {
                if let Some(tenant) = tenant {
                    proc::set_tenant(tenant);
                }
                for _ in 0..POLLS / 10 {
                    proc::yield_now();
                }
                let started = Instant::now();
                for _ in 0..POLLS {
                    proc::yield_now();
                }
                started.elapsed()
            })
            .unwrap()
            .join()
            .unwrap()
        })
        .collect();
    report(name, &rounds);
}

fn report(name: &str, rounds: &[Duration]) {
    let mut per_poll: Vec<f64> = rounds.iter().map(|round| round.as_nanos() as f64 / f64::from(POLLS)).collect();
    per_poll.sort_by(f64::total_cmp);
    println!(
        "{name}: ns per call min {:.2} median {:.2} max {:.2} (rounds {per_poll:.2?})",
        per_poll[0],
        per_poll[per_poll.len() / 2],
        per_poll[per_poll.len() - 1]
    );
}
