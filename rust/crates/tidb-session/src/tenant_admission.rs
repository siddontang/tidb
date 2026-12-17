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

//! Not in Go (a multi-keyspace node): a tenant over its share of a busy
//! node waits before its next statement starts
//! ([`tidb_goruntime::tenant::admission_held`], off unless
//! `TIDB_TENANT_ADMISSION=on`), where it holds no worker: the session's
//! goroutine sleeps. Statements that end or cancel work (`COMMIT`,
//! `ROLLBACK`, `KILL`) and internal SQL are never held. And the tenant's
//! weight for its share, refreshed from its `default` resource group's RU
//! limit.

use std::time::{Duration, Instant};

use tidb_ast::{AdminStmt, SessionStmt, Stmt};

use crate::Session;

/// A held statement re-checks admission this often.
const ADMISSION_STEP: Duration = Duration::from_millis(2);

/// The longest a statement waits for admission
/// (`TIDB_TENANT_ADMISSION_MAX_WAIT_MS`, default 1 s): past it the
/// statement starts anyway, so a held tenant is slowed, never stopped.
static ADMISSION_MAX_WAIT: std::sync::LazyLock<Duration> = std::sync::LazyLock::new(|| {
    Duration::from_millis(
        std::env::var("TIDB_TENANT_ADMISSION_MAX_WAIT_MS").ok().and_then(|value| value.trim().parse().ok()).unwrap_or(1000),
    )
});

/// After a hold, a tenant's statements start at most one per this long
/// (`TIDB_TENANT_ADMISSION_PACE_MS`, default 0: no pacing).
static ADMISSION_PACE_NS: std::sync::LazyLock<u64> = std::sync::LazyLock::new(|| {
    std::env::var("TIDB_TENANT_ADMISSION_PACE_MS").ok().and_then(|value| value.trim().parse::<u64>().ok()).unwrap_or(0) * 1_000_000
});

/// Statements admission never holds: they end or cancel work.
pub(crate) fn never_held(stmt: &Stmt) -> bool {
    match stmt {
        Stmt::Session(session) => matches!(&**session, SessionStmt::Commit(_) | SessionStmt::Rollback { .. }),
        Stmt::Admin(admin) => matches!(&**admin, AdminStmt::Kill(_)),
        _ => false,
    }
}

impl Session {
    /// Waits, at the start of `stmt`, while the session's tenant is held.
    pub(crate) fn wait_tenant_admission(&self, stmt: &Stmt) {
        use tidb_goruntime::tenant;
        if !*tenant::ADMISSION_ON || self.vars.restricted_sql || never_held(stmt) || !tidb_goruntime::proc::is_goroutine() {
            return;
        }
        let slot = tidb_goruntime::proc::tenant();
        let pace = *ADMISSION_PACE_NS;
        if tenant::admission_may_start(slot, pace) {
            return;
        }
        let started = Instant::now();
        while !tenant::admission_may_start(slot, pace) && started.elapsed() < *ADMISSION_MAX_WAIT {
            tidb_goruntime::proc::sleep(ADMISSION_STEP);
        }
        tenant::admission_wait(slot, u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
    }

    /// The session tenant's weight ([`tidb_goruntime::tenant::set_weight`]):
    /// its `default` resource group's RU limit, none when unlimited. Read
    /// at most once a second per tenant, from `catalog`.
    pub(crate) fn refresh_tenant_weight(catalog: &tidb_infoschema::SessionExtendedInfoSchema) {
        use tidb_goruntime::tenant;
        let slot = tidb_goruntime::proc::tenant();
        if slot == tenant::UNTAGGED || !tenant::weight_refresh_due(slot) {
            return;
        }
        let limit = catalog
            .resource_group(tidb_model::DEFAULT_RESOURCE_GROUP_NAME)
            .and_then(|info| info.settings.as_ref())
            .map_or(0, |settings| settings.ru_rate);
        // Go's `default` group is unlimited at `math.MaxInt32`.
        let weight = if limit >= u64::from(i32::MAX.unsigned_abs()) { 0 } else { u32::try_from(limit).unwrap_or(0) };
        tenant::set_weight(slot, weight);
    }
}

#[cfg(test)]
mod tests {
    use super::never_held;

    fn parse(sql: &str) -> tidb_ast::Stmt {
        tidb_parser::parse(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"))
    }

    #[test]
    fn commit_rollback_and_kill_are_never_held() {
        for sql in ["COMMIT", "ROLLBACK", "ROLLBACK TO SAVEPOINT s1", "KILL 7", "KILL QUERY 7", "KILL TIDB 7"] {
            assert!(never_held(&parse(sql)), "{sql}");
        }
        for sql in ["SELECT 1", "INSERT INTO t VALUES (1)", "BEGIN", "SET @a = 1", "UPDATE t SET a = 1"] {
            assert!(!never_held(&parse(sql)), "{sql}");
        }
    }
}
