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
use std::sync::mpsc;
use std::time::Duration;

use tidb_goruntime::proc::{configure_workers, set_gomaxprocs, spawn_io, WorkerConfig};

thread_local! {
    static STARTED: Cell<bool> = const { Cell::new(false) };
}

/// Uses more stack than a thread has by default (2 MiB).
#[inline(never)]
fn use_stack(depth: usize) -> usize {
    let frame = std::hint::black_box([depth as u8; 64 << 10]);
    if depth == 0 { 0 } else { use_stack(depth - 1) + usize::from(frame[depth] == depth as u8) }
}

#[test]
fn a_program_configures_its_workers() {
    set_gomaxprocs(2);
    let config = WorkerConfig {
        stack_size: Some(16 << 20),
        thread_name: Some("store".to_owned()),
        on_thread_start: Some(Box::new(|| STARTED.set(true))),
        ..WorkerConfig::default()
    };
    configure_workers(config).unwrap();

    let (done, result) = mpsc::channel();
    spawn_io(async move {
        let name = std::thread::current().name().map(str::to_owned);
        done.send((name, STARTED.get(), use_stack(100))).unwrap();
    });
    let (name, started, frames) = result.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(matches!(name.as_deref(), Some("store-0" | "store-1")), "{name:?}");
    assert!(started, "the start hook ran on the worker");
    assert_eq!(frames, 100);

    assert!(configure_workers(WorkerConfig::default()).is_err(), "the workers have started");
}
