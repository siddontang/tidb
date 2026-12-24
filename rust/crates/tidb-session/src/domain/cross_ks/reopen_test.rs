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

//! A keyspace's store after its cross-keyspace runtime closed. The store cache
//! is filled only by a real connection, so the test needs a cluster.

use super::*;

/// Go `tikvStore.Close` removes the store from the driver's cache, so the next
/// runtime for the same keyspace opens a new store.
#[test]
#[ignore = "requires O15_PD_ENDPOINT and O15_TARGET_KEYSPACE in an isolated cluster"]
fn a_closed_cross_ks_runtime_can_be_opened_again() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    let endpoint = std::env::var("O15_PD_ENDPOINT").expect("PD fixture endpoint");
    let target = std::env::var("O15_TARGET_KEYSPACE").expect("bootstrapped target keyspace");
    let config = tidb_domain_core::node_config::NodeConfig::with_defaults(
        |config| {
            config.store = tidb_config::store::StoreType("tikv".into());
            config.path = endpoint;
            config.keyspace_name = "SYSTEM".into();
        },
        tidb_domain_core::node_config::NodeOptions::default(),
    )
    .unwrap();
    let factory = StoreFactory {
        config,
        current_keyspace: "SYSTEM".into(),
        system: Mutex::new(None),
    };
    for round in 1..=2 {
        let manager = Arc::new(
            tidb_domain_crossks::Manager::<dyn tidb_dxf_storage::SessionContext>::new("SYSTEM".into()),
        );
        let handle = manager
            .acquire(&target, "reopen", |ctx, target| factory.create(ctx, target))
            .unwrap_or_else(|error| panic!("open {round}: {error}"));
        let pool = handle.sys_session_pool();
        let session = pool.get().unwrap();
        session
            .with_session_context(|context| -> tidb_syssession::Result<()> {
                let rows = tidb_domain_core::sys_session::exec_sql(
                    context,
                    "ddl",
                    "select variable_value from mysql.tidb where variable_name='tidb_server_version'",
                    &[],
                )
                .map_err(tidb_syssession::SysSessionError::new)?;
                assert_eq!(rows.len(), 1);
                Ok(())
            })
            .unwrap_or_else(|error| panic!("read {round}: {error}"));
        pool.put(&session);
        handle.release(false);
        manager.close();
    }
}
