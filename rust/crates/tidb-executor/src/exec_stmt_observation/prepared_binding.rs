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

//! Go ExecStmt.GetBindingSQLAndDigest, requested on summary creation.

use std::sync::Arc;

use crate::compiler::prepared_ast::PreparedAst;
use tidb_ast::Stmt;
use tidb_bindinfo::binding::normalize_stmt_for_binding;

/// Inputs for the binding columns of a single statement summary.
#[derive(Clone, Default)]
pub enum SummaryBinding {
    /// No node was observed with summaries enabled.
    #[default]
    Empty,
    /// Normalized text and digest for a transient statement.
    Normalized(String, String),
    /// Immutable prepared query and database at observation time.
    Retained(Arc<Stmt>, String),
}

impl SummaryBinding {
    /// Preserve the observed node or its binding values until publication.
    pub fn capture(stmt: &Stmt, db: &str, retained: Option<&PreparedAst>) -> Self {
        // A plan binding may replace the template with a hinted copy.
        // Only the exact PREPARE tree can outlive this borrow without
        // cloning the AST. Capture the database at each observation.
        if let Some(ast) = retained
            .filter(|ast| matches!(stmt, Stmt::Query(_)) && std::ptr::eq(stmt, ast.statement()))
        {
            return Self::Retained(ast.shared_statement(), db.to_owned());
        }
        let (sql, digest) = normalize_stmt_for_binding(stmt, db);
        Self::Normalized(sql, digest)
    }

    /// Return the normalized binding SQL and its digest for a new record.
    pub fn sql_and_digest(&self) -> (String, String) {
        match self {
            Self::Empty => Default::default(),
            Self::Normalized(sql, digest) => (sql.clone(), digest.clone()),
            Self::Retained(stmt, db) => normalize_stmt_for_binding(stmt, db),
        }
    }
}
