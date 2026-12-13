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

use super::map;
use crate::{chan, proc};
use std::sync::mpsc;
use std::time::Duration;

const STACK: usize = 512 * 1024;

#[test]
fn map_progress_on_the_same_sql_worker() {
    let results = proc::spawn(STACK, || {
        let (start, ready) = chan::bounded(1);
        let (ack, progress) = mpsc::sync_channel(1);
        let sibling = proc::spawn_local(STACK, move || {
            ready.recv().unwrap();
            let _ = ack.send(());
        })
        .unwrap();
        // The sibling becomes runnable only after a pool task starts. It
        // cannot acknowledge if map blocks the OS thread they both need.
        let wait = move || {
            start.send(()).unwrap();
            progress.recv_timeout(Duration::from_secs(3)).is_ok()
        };
        let tasks: [Box<dyn FnOnce() -> bool + Send>; 2] = [Box::new(wait), Box::new(|| false)];
        let results = map(tasks, 2);
        sibling.join().unwrap();
        results
    })
    .unwrap()
    .join()
    .unwrap();
    assert_eq!(results, [true, false], "map held the SQL worker");
}

#[test]
fn map_progress_drains_other_work_before_resuming_a_panic() {
    let (tx, rx) = mpsc::channel();
    proc::spawn(STACK, move || {
        let (pass, wait) = mpsc::sync_channel(1);
        let tasks: [Box<dyn FnOnce() + Send>; 2] = [
            Box::new(move || {
                pass.send(()).unwrap();
                panic!("first task");
            }),
            Box::new(move || {
                wait.recv().unwrap();
                tx.send(42).unwrap();
            }),
        ];
        let error = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| map(tasks, 2)))
            .expect_err("map must propagate the task panic");
        assert_eq!(error.downcast_ref::<&str>(), Some(&"first task"));
        assert_eq!(rx.try_recv(), Ok(42));
    })
    .unwrap()
    .join()
    .unwrap();
}
