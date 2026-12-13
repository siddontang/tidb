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

//! Signal the waiting goroutines before either one gets to resume.
use std::rc::Rc;
use std::time::Duration;

use tidb_goruntime::sync::{Condvar, Mutex};
use tidb_goruntime::{chan, proc};

const STACK: usize = 256 * 1024;

fn notified(signals: usize) -> usize {
    proc::spawn(STACK, move || {
        let pair = Rc::new((Mutex::new(()), Condvar::new()));
        let (ready, started) = chan::bounded(2);
        let mut waiters = Vec::new();
        for _ in 0..2 {
            let pair = Rc::clone(&pair);
            let ready = ready.clone();
            waiters.push(
                proc::spawn_local(STACK, move || {
                    let guard = pair.0.lock().unwrap();
                    ready.send(()).unwrap();
                    let (_guard, timeout) = pair
                        .1
                        .wait_timeout(guard, Duration::from_millis(500))
                        .unwrap();
                    !timeout.timed_out()
                })
                .unwrap(),
            );
        }
        started.recv().unwrap();
        started.recv().unwrap();
        // Both listeners are installed before the lock is released. Staying
        // on this worker keeps the first listener from consuming its signal
        // between calls, as when a producer queues two tasks in a burst.
        let guard = pair.0.lock().unwrap();
        for _ in 0..signals {
            pair.1.notify_one();
        }
        drop(guard);
        waiters
            .into_iter()
            .map(|waiter| usize::from(waiter.join().unwrap()))
            .sum()
    })
    .unwrap()
    .join()
    .unwrap()
}

#[test]
fn two_signals_wake_two_waiters() {
    assert_eq!(notified(2), 2);
}

#[test]
fn one_signal_wakes_only_one_waiter() {
    assert_eq!(notified(1), 1);
}

#[test]
fn a_signal_before_wait_is_not_saved() {
    let lock = Mutex::new(());
    let cond = Condvar::new();
    cond.notify_one();
    let (_guard, timeout) = cond
        .wait_timeout(lock.lock().unwrap(), Duration::from_millis(10))
        .unwrap();
    assert!(timeout.timed_out());
}
