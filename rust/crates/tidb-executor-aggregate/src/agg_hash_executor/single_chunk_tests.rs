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

use super::{HashAggExec, HashAggExecBuild};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::{column::Column, expression::Expression, schema::Schema};
use tidb_exprctx::NoColumns;
use tidb_variable::mem_quota::StatementMemory;

type Batches = Vec<Vec<Option<i64>>>;

struct Input {
    meta: ExecutorMeta,
    rounds: VecDeque<Batches>,
    batches: VecDeque<Vec<Option<i64>>>,
    reads: Arc<AtomicUsize>,
    eof: bool,
    fail_once: Option<usize>,
}

impl Executor for Input {
    fn open(&mut self) -> Result<(), ExecError> {
        self.batches = self.rounds.pop_front().unwrap().into();
        self.reads.store(0, Ordering::SeqCst);
        self.eof = false;
        Ok(())
    }
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        assert!(!self.eof, "read past EOF");
        req.reset();
        let n = self.reads.fetch_add(1, Ordering::SeqCst);
        if self.fail_once == Some(n) {
            self.fail_once = None;
            return Err(ExecError::internal("child read error"));
        }
        if let Some(batch) = self.batches.pop_front() {
            for key in batch {
                if let Some(value) = key
                    .filter(|_| self.meta.ret_field_types()[0].code() == FieldTypeCode::NewDecimal)
                {
                    req.append_my_decimal(0, &tidb_datatype::MyDecimal::from_int(value));
                } else {
                    req.append_datum(0, &key.map_or(Datum::Null, Datum::Int));
                }
            }
        } else {
            self.eof = true;
        }
        Ok(())
    }
    fn close(&mut self) -> Result<(), ExecError> {
        Ok(())
    }
    fn schema(&self) -> &Schema {
        self.meta.schema()
    }
    fn ret_field_types(&self) -> &[FieldType] {
        self.meta.ret_field_types()
    }
    fn init_cap(&self) -> usize {
        self.meta.init_cap()
    }
    fn max_chunk_size(&self) -> usize {
        self.meta.max_chunk_size()
    }
    fn new_chunk(&self) -> Chunk {
        self.meta.new_chunk()
    }
}

fn grouped(
    rounds: Vec<Batches>,
    fail_once: Option<usize>,
) -> (HashAggExec<NoColumns>, Arc<AtomicUsize>) {
    with_input(rounds, fail_once, false)
}

fn with_input(
    rounds: Vec<Batches>,
    fail_once: Option<usize>,
    scalar: bool,
) -> (HashAggExec<NoColumns>, Arc<AtomicUsize>) {
    let ty = if scalar {
        FieldTypeCode::NewDecimal
    } else {
        FieldTypeCode::LongLong
    };
    let mut column = Column::new(1, FieldType::new(ty));
    column.index = 0;
    let meta = || ExecutorMeta::new(Schema::new(vec![column.clone()]), 0, 2, 4);
    let key = Expression::Column(column.clone());
    let mut desc = tidb_expression_aggregation::AggFuncDesc::new(
        &NoColumns,
        if scalar { "sum" } else { "firstrow" },
        vec![key.clone()],
        false,
    )
    .unwrap();
    let default_val = scalar.then(|| {
        desc.mode = tidb_expression_aggregation::AggFunctionMode::Final;
        let mut chunk = meta().new_chunk();
        chunk.append_datum(0, &Datum::Null);
        chunk
    });
    let (partial, final_desc) = desc.split(&[0]);
    let reads = Arc::new(AtomicUsize::new(0));
    let child = Input {
        meta: meta(),
        rounds: rounds.into(),
        batches: VecDeque::new(),
        reads: Arc::clone(&reads),
        eof: false,
        fail_once,
    };
    let build = HashAggExecBuild {
        partial_agg_funcs: vec![tidb_executor_aggfuncs::agg_builder::build(
            &NoColumns, &partial, 0,
        )
        .unwrap()],
        final_agg_funcs: vec![tidb_executor_aggfuncs::agg_builder::build(
            &NoColumns,
            &final_desc,
            0,
        )
        .unwrap()],
        group_by_items: if scalar { vec![] } else { vec![key] },
        default_val,
        is_unparallel_exec: false,
        has_distinct: false,
        partial_concurrency: 2,
        final_concurrency: 2,
        track_aggregate_memory_usage: true,
        enable_parallel_hashagg_spill: false,
    };
    let mut exec = HashAggExec::new(
        meta(),
        Box::new(child),
        NoColumns,
        StatementMemory::default(),
        build,
    );
    if scalar {
        exec.enable_single_row_sum();
    } else {
        exec.enable_single_chunk_first_row();
    }
    (exec, reads)
}

fn drain(exec: &mut HashAggExec<NoColumns>) -> Vec<Option<i64>> {
    let mut output = exec.new_chunk();
    let mut keys = Vec::new();
    loop {
        exec.next(&mut output).unwrap();
        if output.num_rows() == 0 {
            break;
        }
        for i in 0..output.num_rows() {
            keys.push(output.get_row(i).get_nullable_int64(0));
        }
    }
    keys.sort();
    keys
}

#[test]
fn single_chunk_selects_per_open_and_replays_short_batches() {
    let rounds = vec![
        vec![],
        vec![vec![Some(2), None, Some(2)]],
        vec![vec![Some(2)], vec![Some(1), None], vec![Some(2), Some(3)]],
        vec![vec![Some(1), Some(2), Some(3), Some(4)], vec![None]],
        vec![vec![Some(5)]],
    ];
    let (mut exec, reads) = grouped(rounds.clone(), None);
    for batches in rounds {
        exec.open().unwrap();
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        let mut expected: Vec<_> = batches.iter().flatten().copied().collect();
        expected.sort();
        expected.dedup();
        assert_eq!(drain(&mut exec), expected);
        assert_eq!(reads.load(Ordering::SeqCst), batches.len() + 1);
        assert_eq!(exec.is_unparallel_exec, batches.len() <= 1);
        assert_eq!(exec.parallel.is_some(), batches.len() > 1);
        exec.close().unwrap();
        assert_eq!(exec.mem_tracker.bytes_consumed(), 0);
    }
}

#[test]
fn single_chunk_reopens_after_error_or_early_close() {
    for failure in [0, 1, 2] {
        let input = vec![vec![Some(9)], vec![Some(3)], vec![None]];
        let (mut exec, reads) = grouped(
            vec![
                input.clone(),
                input,
                vec![vec![Some(4), Some(2)]],
                vec![vec![Some(8)]],
            ],
            Some(failure),
        );
        exec.open().unwrap();
        exec.close().unwrap();
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        exec.open().unwrap();
        let mut output = exec.new_chunk();
        let error = exec.next(&mut output).unwrap_err();
        assert!(
            matches!(&error, ExecError::Internal(message) if message == "child read error"),
            "{error:?}"
        );
        exec.close().unwrap();
        assert_eq!(exec.mem_tracker.bytes_consumed(), 0);
        exec.open().unwrap();
        exec.next(&mut output).unwrap();
        assert_eq!(output.num_rows(), 2);
        exec.close().unwrap();
        exec.open().unwrap();
        assert_eq!(drain(&mut exec), vec![Some(8)]);
        exec.close().unwrap();
        assert_eq!(exec.mem_tracker.bytes_consumed(), 0);
    }
}

#[test]
fn single_row_sum_requires_eof_and_replays_every_subtotal() {
    let cases = [
        (vec![vec![Some(9)]], true, Some(9)),
        (vec![vec![Some(7), Some(-2)]], false, Some(5)),
        (vec![], true, None),
        (
            vec![vec![Some(8)], vec![Some(-4)], vec![Some(2)]],
            false,
            Some(6),
        ),
        (vec![vec![None]], true, None),
    ];
    let mut rounds = vec![vec![vec![Some(9)]]];
    rounds.extend(cases.iter().map(|(rows, _, _)| rows.clone()));
    let (mut exec, reads) = with_input(rounds, Some(1), true);
    let mut out = exec.new_chunk();
    exec.open().unwrap();
    let err = exec.next(&mut out).unwrap_err();
    assert!(matches!(err, ExecError::Internal(message) if message == "child read error"));
    assert_eq!(out.num_rows(), 0);
    exec.close().unwrap();
    assert_eq!(exec.mem_tracker.bytes_consumed(), 0);
    for (rows, serial, expected) in cases {
        exec.open().unwrap();
        exec.next(&mut out).unwrap();
        assert_eq!(out.num_rows(), 1);
        let row = out.get_row(0);
        assert_eq!(row.is_null(0), expected.is_none());
        if let Some(value) = expected {
            let decimal = tidb_datatype::MyDecimal::from_int(value);
            assert!(row.get_my_decimal(0).compare(&decimal).is_eq());
        }
        assert_eq!(exec.is_unparallel_exec, serial);
        assert_eq!(exec.parallel.is_some(), !serial);
        exec.next(&mut out).unwrap();
        assert_eq!(out.num_rows(), 0);
        assert_eq!(reads.load(Ordering::SeqCst), rows.len() + 1);
        exec.close().unwrap();
        assert_eq!(exec.mem_tracker.bytes_consumed(), 0);
    }
}
