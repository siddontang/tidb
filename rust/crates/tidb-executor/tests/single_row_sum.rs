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

use tidb_session::testkit::TestKit;

#[test]
fn single_row_sum_uses_serial_final_only_for_one_decimal_sum() {
    let mut tk = TestKit::new();
    tk.must_exec("create table sums (id int primary key, k int, d decimal(38,3), f double)");
    tk.must_exec("insert into sums values (1,-42,-0.005,1.5),(2,7,12.150,2.0),(1001,null,null,null),(2001,0,99999999999999999999999999999999999.999,0)");
    for (expr, range, parallel, expected) in [
        ("sum(k)", "1 and 1000", false, "-35"),
        ("sum(d)", "1 and 1000", false, "12.145"),
        (
            "sum(d)",
            "1001 and 3000",
            false,
            "99999999999999999999999999999999999.999",
        ),
        ("sum(d)", "1001 and 2000", false, "<nil>"),
        ("sum(k)", "3001 and 4000", false, "<nil>"),
        ("sum(f)", "1 and 1000", true, "3.5"),
        ("sum(k), count(*)", "1 and 1000", true, "-35|2"),
    ] {
        let sql = format!("select /*+ HASH_AGG() */ {expr} from sums where id between {range}");
        tk.must_exec("set tidb_hashagg_partial_concurrency=1, tidb_hashagg_final_concurrency=1");
        let serial = tk.must_query(&sql);
        assert_eq!(serial.rows().len(), 1);
        assert_eq!(serial.rows()[0].join("|"), expected, "{sql}");
        tk.must_exec("set tidb_hashagg_partial_concurrency=5, tidb_hashagg_final_concurrency=5");
        let plan = tk.must_query(&format!("explain analyze {sql}"));
        let rows = plan.rows();
        let root = rows
            .iter()
            .find(|r| r[0].contains("HashAgg_") && r[3] == "root")
            .unwrap_or_else(|| panic!("{sql} {rows:?}"));
        assert!(
            rows.iter()
                .any(|r| r[0].contains("HashAgg_") && r[3] == "cop[tikv]"),
            "{sql} {rows:?}"
        );
        assert_eq!(tk.must_query(&sql).rows(), serial.rows(), "{sql}");
        assert_eq!(
            root[5].contains("partial_worker:"),
            parallel,
            "{sql} {rows:?}"
        );
    }
}
