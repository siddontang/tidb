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

#[test]
fn hash_agg_close_and_reopen_during_final_handoff() {
    use std::sync::mpsc;
    use std::time::Duration;

    use tidb_execdetails::RuntimeStats;
    use tidb_execdetails::runtime_stats::RuntimeStatsColl;

    fn assert_wall_time(summary: &str) {
        let time = summary.split_once("final_worker:{wall_time:").unwrap().1;
        assert_ne!(time.split(',').next(), Some("0s"), "{summary}");
    }

    let (done, result) = mpsc::channel();
    std::thread::spawn(move || {
        for (partial, finals) in [(5, 1), (1, 5), (3, 3)] {
            let memory =
                tidb_variable::mem_quota::StatementMemory::new(-1, tidb_vardef::OomAction::Log, 0);
            let mut exec = build_hash_agg_executor(KeyValueRows::generate(4096, 4096, 64), memory);
            exec.partial_concurrency = partial;
            exec.final_concurrency = finals;
            let stats = Arc::new(RuntimeStatsColl::new(None));
            exec.set_runtime_stats(Some(Arc::clone(&stats) as _), 7);
            exec.open().unwrap();
            exec.prepare_4_parallel_exec();
            exec.close().unwrap();
            assert_wall_time(&stats.root_group_runtime_info(7).unwrap());

            // Return the first chunk but leave the rest unread. In
            // particular a single final must not strand the coordinator.
            exec.set_runtime_stats(None, 8);
            exec.open().unwrap();
            let mut chunk = exec.new_chunk();
            exec.next(&mut chunk).unwrap();
            assert!(chunk.num_rows() > 0);
            exec.close().unwrap();

            exec.set_runtime_stats(Some(Arc::clone(&stats) as _), 9);
            exec.open().unwrap();
            let mut count = 0;
            loop {
                let mut chunk = exec.new_chunk();
                exec.next(&mut chunk).unwrap();
                if chunk.num_rows() == 0 {
                    break;
                }
                for i in 0..chunk.num_rows() {
                    count += chunk.get_row(i).get_int64(1);
                }
            }
            // EOF itself must observe the update, before Close registers it.
            assert_wall_time(&exec.stats.as_ref().unwrap().snapshot().string());
            exec.close().unwrap();
            assert_wall_time(&stats.root_group_runtime_info(9).unwrap());
            assert_eq!(count, 4096);
        }
        done.send(()).unwrap();
    });
    result.recv_timeout(Duration::from_secs(30)).unwrap();
}
