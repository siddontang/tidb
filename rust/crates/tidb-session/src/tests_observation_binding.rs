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

use crate::{tests_support, Session};
use tidb_bindinfo::binding::normalize_stmt_for_binding;
use tidb_executor::exec_stmt_observation::SummaryBinding;

#[test]
fn prepared_binding_tracks_the_actual_tree_and_execution_database() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE prep_binding_db (id INT PRIMARY KEY)")
        .unwrap();
    let sql = "SELECT id FROM prep_binding_db WHERE id = ?";
    let handle = tests_support::prepare_binary(&mut session, sql);
    let ast = handle.prepared_ast().unwrap();
    let stmt = ast.statement();
    session.reset_context_with_template(sql, stmt, Some(ast));
    let observed = session.statement_observation.as_ref().unwrap();
    assert!(matches!(observed.binding, SummaryBinding::Retained(..)));
    let db = session.vars.current_db.clone();
    let original = normalize_stmt_for_binding(stmt, &db);
    assert_eq!(observed.binding.sql_and_digest(), original);

    let other = "next_database";
    let expected = normalize_stmt_for_binding(stmt, other);
    // PREPARE already qualified this table. Changing the current database
    // must preserve that qualifier, even when observing the template again.
    assert_eq!(expected, original);
    session.vars.current_db = other.into();
    session.observe_statement_node_with_template(stmt, true, Some(ast));
    let observed = session.statement_observation.as_ref().unwrap();
    let saved = observed.binding.clone();
    assert!(matches!(&saved, SummaryBinding::Retained(_, db) if db == other));

    let replacement =
        tidb_parser::parse("SELECT /*+ HASH_AGG() */ COUNT(*) FROM prep_binding_db").unwrap();
    session.observe_statement_node_with_template(&replacement, true, Some(ast));
    let observed = session.statement_observation.as_ref().unwrap();
    assert!(matches!(observed.binding, SummaryBinding::Normalized(..)));
    assert_eq!(
        observed.binding.sql_and_digest(),
        normalize_stmt_for_binding(&replacement, other)
    );
    drop(handle);
    drop(session);
    assert_eq!(saved.sql_and_digest(), expected);
}

#[test]
fn unqualified_binding_uses_the_database_at_observation() {
    // Exercise restoration before preprocessing supplies a table schema.
    let sql = "SELECT id FROM unqualified_binding";
    let ast = crate::PreparedAst::from_parsed(
        1,
        sql.into(),
        tidb_parser::parse(sql).unwrap(),
        0,
        vec![],
        None,
        None,
        false,
        None,
    );
    let stmt = ast.statement();
    let mut db = String::from("first_db");
    let saved = SummaryBinding::capture(stmt, &db, Some(&ast));
    let expected = normalize_stmt_for_binding(stmt, &db);
    db.clear();
    db.push_str("second_db");
    let later = SummaryBinding::capture(stmt, &db, Some(&ast));
    assert_ne!(expected, later.sql_and_digest());
    assert_eq!(
        later.sql_and_digest(),
        normalize_stmt_for_binding(stmt, &db)
    );
    assert_eq!(saved.sql_and_digest(), expected);
}

#[test]
fn repeated_binary_queries_publish_the_binding_and_count() {
    let mut session = Session::new();
    session.set_user("root@%".into(), "root@localhost".into());
    session
        .run("CREATE TABLE prep_binding_count (id INT PRIMARY KEY)")
        .unwrap();
    let sql = "SELECT id FROM prep_binding_count WHERE id = ?";
    let prepared = tests_support::prepare_binary(&mut session, sql);
    let (text, digest) =
        normalize_stmt_for_binding(prepared.template().unwrap(), &session.vars.current_db);
    for key in [1, 2] {
        tests_support::execute_binary(&mut session, &prepared, &[key]);
    }
    let (_, rows) = tests_support::query_text(
        &mut session,
        "SELECT BINDING_DIGEST_TEXT, BINDING_DIGEST, EXEC_COUNT FROM information_schema.statements_summary",
    );
    let counts: Vec<_> = rows
        .iter()
        .filter(|row| row[0] == text && row[1] == digest)
        .map(|row| row[2].parse::<u64>().unwrap())
        .collect();
    assert_eq!(counts.iter().sum::<u64>(), 2, "{counts:?}");
}
