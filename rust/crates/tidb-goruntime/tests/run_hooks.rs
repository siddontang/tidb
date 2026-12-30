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

//! The workers start once for a process, so this test has one of its own.

use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use tidb_goruntime::goroutine_local;
use tidb_goruntime::proc::{configure_workers, set_gomaxprocs, sleep, spawn, spawn_local, yield_now, WorkerConfig};

const STACK: usize = 256 << 10;
const BLOCKED_AFTER: Duration = Duration::from_millis(50);

goroutine_local! {
    static RUNS: Cell<(u32, u32)> = const { Cell::new((0, 0)) };
}

thread_local! {
    static LOCKS_HELD: Cell<u32> = const { Cell::new(0) };
}

static BLOCKED: AtomicUsize = AtomicUsize::new(0);
static BLOCKED_LINE: AtomicUsize = AtomicUsize::new(0);

#[test]
fn a_program_sees_runs_suspends_and_blocked_workers() {
    set_gomaxprocs(1);
    let config = WorkerConfig {
        before_run: Some(|| RUNS.with(|runs| runs.set((runs.get().0 + 1, runs.get().1)))),
        after_run: Some(|| RUNS.with(|runs| runs.set((runs.get().0, runs.get().1 + 1)))),
        on_suspend: Some(|| assert_eq!(LOCKS_HELD.get(), 0, "waits with a lock held")),
        on_blocked: Some(|report| {
            assert_eq!(report.worker, 0);
            assert!(report.blocked >= BLOCKED_AFTER);
            BLOCKED_LINE.store(report.started_at.unwrap().line() as usize, Ordering::SeqCst);
            BLOCKED.fetch_add(1, Ordering::SeqCst);
        }),
        blocked_after: Some(BLOCKED_AFTER),
        ..WorkerConfig::default()
    };
    configure_workers(config).unwrap();

    let runs = spawn(STACK, || {
        yield_now();
        sleep(Duration::from_millis(1));
        RUNS.with(Cell::get)
    });
    assert_eq!(runs.unwrap().join().unwrap(), (3, 2), "it is in its third run");

    let panic = spawn(STACK, || {
        LOCKS_HELD.set(1);
        let waited = std::panic::catch_unwind(|| sleep(Duration::from_millis(1)));
        LOCKS_HELD.set(0);
        waited.unwrap_err().downcast_ref::<String>().cloned()
    });
    assert!(panic.unwrap().join().unwrap().unwrap().contains("waits with a lock held"));

    let line = line!() as usize + 1;
    let blocks = spawn(STACK, || {
        let (wake, woken) = tidb_goruntime::chan::bounded::<()>(1);
        let sibling = spawn_local(STACK, move || woken.recv().unwrap()).unwrap();
        yield_now();
        let waker = std::thread::spawn(move || wake.send(()).unwrap());
        let (_never, wait) = mpsc::channel::<()>();
        // Blocks the thread, as no goroutine should.
        assert!(wait.recv_timeout(BLOCKED_AFTER * 6).is_err());
        waker.join().unwrap();
        sibling.join().unwrap();
    });
    blocks.unwrap().join().unwrap();
    assert_eq!(BLOCKED.load(Ordering::SeqCst), 1, "reported once");
    assert_eq!(BLOCKED_LINE.load(Ordering::SeqCst), line);
}
