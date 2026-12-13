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

use super::{AfFinalResult, Columns, HashAggFinalWorker, HashAggRuntimeStats};
use std::sync::Arc;
use std::time::Instant;
use tidb_goruntime::chan::Sender;

// Go has separate waiters for recording final wall time and closing the
// channel. Order them here so EOF cannot race the stats update.
struct FinalTiming {
    stats: Arc<HashAggRuntimeStats>,
    start: Instant,
    _output: Sender<AfFinalResult>,
}

impl Drop for FinalTiming {
    fn drop(&mut self) {
        self.stats.add_final_wall_time(self.start);
    }
}

/// Run on the coordinator after every partial worker has finished. The
/// channels each hold one map per partial worker, so no final consumer
/// needs to run before this point. Start the other finals before running
/// one here, since each can block waiting for a result chunk to come back.
pub(super) fn run<C: Columns + Send + Sync + 'static>(
    mut workers: Vec<HashAggFinalWorker<C>>,
    stats: Option<Arc<HashAggRuntimeStats>>,
    start: Instant,
) {
    let last = workers.pop().expect("positive final concurrency");
    let timing = stats.map(|stats| {
        Arc::new(FinalTiming {
            stats,
            start,
            _output: last.output_ch.clone(),
        })
    });
    for worker in workers {
        let timing = timing.clone();
        tidb_goruntime::worker_pool::spawn_lane_detached("hashagg-final", move || {
            worker.run();
            drop(timing);
        });
    }
    last.run();
    drop(timing);
}
