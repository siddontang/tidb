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

use crate::Session;
use tidb_ast::Stmt;

/// The binding SQL and digest observed at the start of one binary EXECUTE.
/// Borrow the immutable tree until the first cached open so its identity
/// cannot be recycled. Never retain a tree in a session or a plan cache.
pub(crate) struct PreparedBinding<'a> {
    template: &'a Stmt,
    db: String,
    binding: (String, String),
}

impl Session {
    pub(crate) fn reset_and_capture_binding<'a>(
        &mut self,
        sql: &str,
        template: &'a Stmt,
    ) -> Option<PreparedBinding<'a>> {
        // Routed execution and retries can inherit an earlier observation.
        let fresh = self.routed_statement_observation_depth == 0 && !self.retrying_statement;
        self.reset_context_of_prepared_stmt(sql, template);
        if !fresh || !self.context_of_stmt_reset || !matches!(template, Stmt::Query(_)) {
            return None;
        }
        let observed = self.statement_observation.as_ref()?;
        // A fresh observation starts with empty fields. Summaries may be
        // disabled at reset and enabled by the time we reach cached open.
        if observed.binding_digest.is_empty() {
            return None;
        }
        Some(PreparedBinding {
            template,
            db: self.vars.current_db.clone(),
            binding: (
                observed.binding_sql.clone(),
                observed.binding_digest.clone(),
            ),
        })
    }
}

impl PreparedBinding<'_> {
    pub(crate) fn into_matching(self, stmt: &Stmt, db: &str) -> Option<(String, String)> {
        (std::ptr::eq(self.template, stmt) && self.db == db).then_some(self.binding)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests_support;
    use tidb_bindinfo::binding::normalize_stmt_for_binding;

    #[test]
    fn reset_result_requires_same_tree_and_database() {
        let mut session = Session::new();
        let sql = "SELECT id FROM binding_db WHERE id = ?";
        let stmt = tidb_parser::parse(sql).unwrap();
        session.vars.current_db = "original".into();
        let first = normalize_stmt_for_binding(&stmt, "original");
        let saved = session.reset_and_capture_binding(sql, &stmt).unwrap();
        assert_eq!(saved.into_matching(&stmt, "original"), Some(first.clone()));
        let saved = session.reset_and_capture_binding(sql, &stmt).unwrap();
        assert!(saved.into_matching(&stmt.clone(), "original").is_none());

        let saved = session.reset_and_capture_binding(sql, &stmt);
        session.vars.current_db = "other".into();
        session.observe_with_prepared_binding(&stmt, true, saved);
        let observed = session.statement_observation.as_ref().unwrap();
        let other = normalize_stmt_for_binding(&stmt, "other");
        assert_ne!(first, other);
        assert_eq!(
            (
                observed.binding_sql.clone(),
                observed.binding_digest.clone()
            ),
            other
        );

        let saved = session.reset_and_capture_binding(sql, &stmt);
        let replacement = tidb_parser::parse("SELECT count(*) FROM changed").unwrap();
        session.observe_with_prepared_binding(&replacement, true, saved);
        let observed = session.statement_observation.as_ref().unwrap();
        assert_eq!(
            (
                observed.binding_sql.clone(),
                observed.binding_digest.clone()
            ),
            normalize_stmt_for_binding(&replacement, "other")
        );
    }

    #[test]
    fn inherited_observations_cannot_seed_a_new_execution() {
        let mut session = Session::new();
        let sql = "SELECT 1";
        let stmt = tidb_parser::parse(sql).unwrap();
        assert!(session.reset_and_capture_binding(sql, &stmt).is_some());
        session.retrying_statement = true;
        assert!(session.reset_and_capture_binding(sql, &stmt).is_none());
        session.routed_statement_observation_depth = 1;
        assert!(session.reset_and_capture_binding(sql, &stmt).is_none());
        session.routed_statement_observation_depth = 0;
        let update = "UPDATE t SET a = 1";
        assert!(
            session
                .reset_and_capture_binding(update, &tidb_parser::parse(update).unwrap())
                .is_none()
        );
    }

    #[test]
    fn retained_template_reuses_binding_on_cached_observation() {
        let mut session = Session::new();
        session
            .run("CREATE TABLE reuse_prepared (id INT PRIMARY KEY)")
            .unwrap();
        let sql = "SELECT id FROM reuse_prepared WHERE id = ?";
        let handle = tests_support::prepare_binary(&mut session, sql);
        let prepared = handle.prepared_ast().unwrap().clone();
        let template = handle.template().unwrap();
        let mut saved = session.reset_and_capture_binding(sql, template).unwrap();
        // A sentinel distinguishes reuse from a second normalization.
        saved.binding.1 = "captured".into();
        session.begin_statement_execution(sql).unwrap();
        session.observe_with_prepared_binding(prepared.statement(), true, Some(saved));
        assert_eq!(
            session
                .statement_observation
                .as_ref()
                .unwrap()
                .binding_digest,
            "captured"
        );
        session.observe_with_prepared_binding(prepared.statement(), true, None);
        assert_eq!(
            session
                .statement_observation
                .as_ref()
                .unwrap()
                .binding_digest,
            normalize_stmt_for_binding(template, &session.vars.current_db).1
        );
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
}
