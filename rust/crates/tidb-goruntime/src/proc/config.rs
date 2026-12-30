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

//! What a program sets for the workers ([`WorkerConfig`]), and the worker
//! loop's tunables in one place. The tunables' defaults are the values
//! measured for the SQL node. A program with other needs sets its own, and
//! the `TIDB_GOROUTINE_*` variables, which win over both, exist to measure
//! another value without a build. Read once.

use std::panic::Location;
use std::sync::OnceLock;
use std::time::Duration;

/// How a program wants its workers. `None` keeps the default.
#[derive(Default)]
pub struct WorkerConfig {
    /// The workers' stack in bytes (default: `std::thread`'s). Transport
    /// tasks run on it; a goroutine has its own.
    pub stack_size: Option<usize>,
    /// The workers' threads are called `{thread_name}-{index}` (default:
    /// `goroutine-worker`). Linux keeps the first 15 bytes.
    pub thread_name: Option<String>,
    /// Each worker's thread runs this before anything else.
    pub on_thread_start: Option<Box<dyn Fn() + Send + Sync>>,
    /// Runs on the worker before each run of a goroutine, from its start or a
    /// wake to its next wait. The goroutine's locals ([`GoroutineLocal`]) are
    /// in place, so CPU time can be charged to it.
    ///
    /// [`GoroutineLocal`]: super::GoroutineLocal
    pub before_run: Option<fn()>,
    /// Runs on the worker after each run, as [`Self::before_run`] before it.
    pub after_run: Option<fn()>,
    /// Runs on a goroutine that is about to wait or yield, so that a check
    /// (say, for a lock it still holds) can panic there and name the place.
    pub on_suspend: Option<fn()>,
    /// Gets each report of a blocked worker, instead of standard error.
    pub on_blocked: Option<fn(&BlockedWorker)>,
    /// How long a goroutine blocks its worker in the OS, with others waiting
    /// to run, until it is reported (default: 1 s). Checked every 10 ms.
    pub blocked_after: Option<Duration>,
    /// How long a worker with nothing to run spins before it parks; zero
    /// parks at once. `TIDB_GOROUTINE_IDLE_SPIN_US`.
    pub idle_spin: Option<Duration>,
    /// How long a worker must have been out of work before it serves
    /// another worker's transport. `TIDB_GOROUTINE_IDLE_SERVE_US`.
    pub idle_before_serving: Option<Duration>,
    /// How long a goroutine that has not started waits for its own worker
    /// before an idle worker may take it. `TIDB_GOROUTINE_STEAL_US`.
    pub steal_after: Option<Duration>,
    /// How long a ready transport task waits for its own worker before a
    /// serving worker may take it. `TIDB_GOROUTINE_IO_STEAL_US`.
    pub io_steal_after: Option<Duration>,
    /// How long a busy worker's sockets may go unpolled before a serving
    /// worker polls them; zero: never. `TIDB_GOROUTINE_THIEF_POLL_US`.
    pub thief_poll_after: Option<Duration>,
    /// How often a worker that is running goroutines polls its own sockets.
    /// `TIDB_GOROUTINE_NET_SLICE_US`.
    pub net_slice: Option<Duration>,
}

/// A goroutine that blocks its worker's thread instead of suspending.
#[derive(Debug)]
#[non_exhaustive]
pub struct BlockedWorker {
    /// The worker's index.
    pub worker: usize,
    /// How long it has been blocked so far.
    pub blocked: Duration,
    /// Where the goroutine was started.
    pub started_at: Option<&'static Location<'static>>,
}

static CONFIG: OnceLock<WorkerConfig> = OnceLock::new();

/// The workers have started, or a program configured them before.
#[derive(Debug)]
pub struct AlreadyConfigured;

impl std::fmt::Display for AlreadyConfigured {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the goroutine workers have started or are configured already")
    }
}

impl std::error::Error for AlreadyConfigured {}

/// Sets how the workers run. Call it once, before the first goroutine or
/// transport task: the workers read it when they start.
pub fn configure_workers(config: WorkerConfig) -> Result<(), AlreadyConfigured> {
    CONFIG.set(config).map_err(|_| AlreadyConfigured)
}

/// The configuration in force, fixed by this first read.
pub(super) fn worker_config() -> &'static WorkerConfig {
    CONFIG.get_or_init(WorkerConfig::default)
}

/// The tunables as the worker loop reads them (nanoseconds).
pub(super) struct Tunables {
    /// [`WorkerConfig::idle_spin`].
    pub(super) idle_spin_ns: u64,
    /// [`WorkerConfig::idle_before_serving`].
    pub(super) idle_before_serving_ns: u64,
    /// [`WorkerConfig::steal_after`].
    pub(super) steal_after_ns: u64,
    /// [`WorkerConfig::io_steal_after`].
    pub(super) io_steal_after_ns: u64,
    /// [`WorkerConfig::thief_poll_after`].
    pub(super) thief_poll_after_ns: u64,
    /// [`WorkerConfig::net_slice`].
    pub(super) net_slice_ns: u64,
    /// From how many goroutines left waiting behind each pick, on average
    /// (in thousandths), the workers count as saturated; they stop at half
    /// of it. `TIDB_GOROUTINE_SATURATED_FROM`.
    pub(super) saturated_from: u64,
}

impl Tunables {
    fn new(config: &WorkerConfig, var: impl Fn(&str) -> Option<String>) -> Self {
        let number = |name: &str| var(name).and_then(|value| value.trim().parse::<u64>().ok());
        let nanos = |name: &str, set: Option<Duration>, default_ns: u64| match (number(name), set) {
            (Some(us), _) => us.saturating_mul(1000),
            (None, Some(set)) => u64::try_from(set.as_nanos()).unwrap_or(u64::MAX),
            (None, None) => default_ns,
        };
        Self {
            idle_spin_ns: nanos("TIDB_GOROUTINE_IDLE_SPIN_US", config.idle_spin, super::IDLE_SPIN_NS),
            idle_before_serving_ns: nanos("TIDB_GOROUTINE_IDLE_SERVE_US", config.idle_before_serving, super::IDLE_BEFORE_SERVING_NS),
            steal_after_ns: nanos("TIDB_GOROUTINE_STEAL_US", config.steal_after, super::STEAL_AFTER_NS),
            io_steal_after_ns: nanos("TIDB_GOROUTINE_IO_STEAL_US", config.io_steal_after, super::IO_STEAL_AFTER_NS),
            thief_poll_after_ns: nanos("TIDB_GOROUTINE_THIEF_POLL_US", config.thief_poll_after, super::THIEF_POLL_AFTER_NS),
            net_slice_ns: nanos("TIDB_GOROUTINE_NET_SLICE_US", config.net_slice, super::RUN_SLICE_NS),
            saturated_from: number("TIDB_GOROUTINE_SATURATED_FROM").unwrap_or(super::SATURATED_FROM),
        }
    }
}

/// The tunables in force, fixed by this first read.
pub(super) fn tunables() -> &'static Tunables {
    static TUNABLES: OnceLock<Tunables> = OnceLock::new();
    TUNABLES.get_or_init(|| Tunables::new(worker_config(), |name| std::env::var(name).ok()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn variables_override_the_defaults() {
        let unset = WorkerConfig::default();
        let default = Tunables::new(&unset, |_| None);
        assert_eq!(default.idle_spin_ns, crate::proc::IDLE_SPIN_NS);
        assert!(default.idle_before_serving_ns < default.idle_spin_ns, "a worker serves before it parks");

        let set = Tunables::new(&unset, |name| match name {
            "TIDB_GOROUTINE_IDLE_SPIN_US" => Some("50".to_owned()),
            "TIDB_GOROUTINE_IDLE_SERVE_US" => Some(" 5 ".to_owned()),
            "TIDB_GOROUTINE_NET_SLICE_US" => Some("not a number".to_owned()),
            _ => None,
        });
        assert_eq!((set.idle_spin_ns, set.idle_before_serving_ns), (50_000, 5_000));
        assert_eq!(set.net_slice_ns, default.net_slice_ns, "an unparsable value is ignored");
        assert_eq!(set.steal_after_ns, crate::proc::STEAL_AFTER_NS);
    }

    #[test]
    fn a_program_sets_defaults_that_variables_override() {
        let config = WorkerConfig {
            idle_spin: Some(Duration::ZERO),
            net_slice: Some(Duration::from_millis(5)),
            steal_after: Some(Duration::from_micros(10)),
            ..WorkerConfig::default()
        };
        let set = Tunables::new(&config, |name| (name == "TIDB_GOROUTINE_NET_SLICE_US").then(|| "300".to_owned()));
        assert_eq!((set.idle_spin_ns, set.net_slice_ns, set.steal_after_ns), (0, 300_000, 10_000));
        assert_eq!(set.io_steal_after_ns, crate::proc::IO_STEAL_AFTER_NS);
    }
}
