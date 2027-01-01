// Copyright 2027 PingCAP, Inc. Licensed under Apache-2.0.

//! Resource control on two stores with the same group name. Unistore grants
//! no new tokens. To test a pending reservation we also drive the public
//! client limiter directly with each group's configured rate.

use super::{MockStoreDomain, ProcessModes, keyspace_codec, row_text};
use std::sync::Arc;
use std::time::Duration;
use tikv_client::ResourceControlRequestInfo as Request;
use tikv_client::pd_resource_group::controller::{ResourceGroupsController, new_test_response_info};
use tikv_client::proto::resource_manager::Consumption;

const GROUP: &str = "shared";

fn open(name: &str, rate: u64) -> Arc<MockStoreDomain> {
    let store = MockStoreDomain::create_for_keyspace(name).unwrap();
    store
        .new_session()
        .unwrap()
        .run(&format!(
            "create resource group shared ru_per_sec = {rate} burstable = off"
        ))
        .unwrap();
    store
}

fn bill(controller: &ResourceGroupsController) -> Consumption {
    controller.get_resource_group_consumption(GROUP).unwrap_or_default()
}

fn close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 1e-8,
        "charged {actual}, expected {expected}"
    );
}

// PD client/resource_group/controller/{model,config}.go, default RU v1.
// Compare with the accumulated bill, not with the controller's own deltas.
fn check(c: &Consumption, rru: f64, wru: f64, reads: u32, writes: u32, read_bytes: u64, written: u64) {
    close(c.r_r_u, rru);
    close(c.w_r_u, wru);
    assert_eq!(c.kv_read_rpc_count, f64::from(reads));
    assert_eq!(c.kv_write_rpc_count, f64::from(writes));
    assert_eq!(c.read_bytes, read_bytes as f64);
    assert_eq!(c.write_bytes, written as f64);
}

#[test]
fn reconcile_interleaved_tenant_ru_with_failed_writes_and_paging() {
    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), true);
    let stores = [open("ks_a", 100000), open("ks_b", 100000)];
    let [a, b] = stores.each_ref().map(|s| s.resource_groups_controller());
    let rt = tidb_kv::driver::tikv_store::store_runtime().unwrap();
    let mut read = Request::new(None, 7, 0, false);
    read.is_coprocessor = true;
    let write = Request::new(Some(1024), 7, 3, false);
    let mut expected_wru = 0.0;
    let mut successes = 0;
    // All six orderings that preserve request-before-response for both
    // tenants. The two outstanding RPCs have the same store ID too.
    for (index, schedule) in [b"aAbB", b"abAB", b"abBA", b"bBaA", b"baBA", b"baAB"]
        .iter()
        .enumerate()
    {
        read.predicted_read_bytes = [0, 4096, 131072][index % 3];
        let success = index % 2 == 0;
        let (mut reads, mut writes) = (index as u32, index as u32);
        let (mut pages, mut replies) = (index as u64, index as u64);
        for &step in schedule.iter() {
            match step {
                b'a' => {
                    rt.block_on(a.on_request_wait(GROUP, &read)).unwrap();
                    reads += 1;
                }
                b'A' => {
                    let response = new_test_response_info(65536, Duration::from_millis(3), true);
                    a.on_response(GROUP, &read, &response).unwrap();
                    pages += 1;
                }
                b'b' => {
                    rt.block_on(b.on_request_wait(GROUP, &write)).unwrap();
                    expected_wru += 8.1; // (1 base + 0.7 batch + 1 KiB) * 3 replicas
                    writes += 1;
                    successes += 1;
                }
                b'B' => {
                    let response = new_test_response_info(32768, Duration::ZERO, success);
                    b.on_response(GROUP, &write, &response).unwrap();
                    replies += 1;
                    if !success {
                        // Match Go payBackWriteCost: it refunds base + bytes
                        // once, leaving 6.1 RU on a failed three-replica write.
                        // This pins compatibility, not a pricing policy.
                        expected_wru -= 2.0;
                        successes -= 1;
                    }
                }
                _ => unreachable!(),
            }
            // Prediction reserves tokens but must never enter the bill.
            let charge = bill(&a);
            check(
                &charge,
                0.475 * f64::from(reads) + 2.0 * pages as f64,
                0.0,
                reads,
                0,
                pages * 65536,
                0,
            );
            close(
                charge.total_cpu_time_ms - charge.sql_layer_cpu_time_ms,
                3.0 * pages as f64,
            );
            check(
                &bill(&b),
                replies as f64 / 2.0,
                expected_wru,
                0,
                writes,
                replies * 32768,
                successes * 1024,
            );
        }
    }
}

#[test]
fn cancelling_a_wait_does_not_spend_either_tenants_budget() {
    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), true);
    let stores = [open("ks_a", 100), open("ks_b", 10000)];
    let [a, b] = stores.each_ref().map(|s| s.resource_groups_controller());
    let rt = tidb_kv::driver::tikv_store::store_runtime().unwrap();
    let big = Request::new(Some(1024 * 1024), 1, 1, false);
    let small = Request::new(Some(1024), 1, 1, false);
    let response = new_test_response_info(0, Duration::ZERO, true);
    rt.block_on(async {
        // Unistore never grants a refill rate, so the oversized request
        // waits for a retry without a reservation. Cache both groups first
        // to rule out a pending metadata lookup.
        for rc in [&a, &b] {
            rc.get_resource_group(GROUP).await.unwrap();
        }
        for i in 1..=3 {
            {
                let mut pending = std::pin::pin!(a.on_request_wait(GROUP, &big));
                assert!(futures::poll!(&mut pending).is_pending());
                check(&bill(&a), 0.0, 1025.7, 0, 1, 0, 1024 * 1024);
                // The very same request must fit B while A is blocked.
                let (_, _, waited, _) = b.on_request_wait(GROUP, &big).await.unwrap();
                assert!(waited.is_zero());
                b.on_response(GROUP, &big, &response).unwrap();
            }
            check(&bill(&a), 0.0, 0.0, 0, 0, 0, 0);
            check(
                &bill(&b),
                0.0,
                1025.7 * f64::from(i),
                0,
                i,
                0,
                u64::from(i) * 1024 * 1024,
            );
        }
        let (_, _, waited, _) = a.on_request_wait(GROUP, &small).await.unwrap();
        assert!(waited.is_zero());
        a.on_response(GROUP, &small, &response).unwrap();
        check(&bill(&a), 0.0, 2.7, 0, 1, 0, 1024);
        cancel_reserved_tokens(&a, &b).await;
    });
}

// The other cancellation path holds tokens while waiting. Model a refill
// at each SQL group's configured rate. Freeze the accounting instant so a
// leaked reservation cannot be hidden by wall-clock replenishment.
async fn cancel_reserved_tokens(a: &ResourceGroupsController, b: &ResourceGroupsController) {
    use std::time::Instant;
    use tikv_client::context::Context;
    use tikv_client::pd_resource_group::controller::{new_limiter, wait_reservations};

    async fn rate(rc: &ResourceGroupsController) -> f64 {
        let group = rc.get_resource_group(GROUP).await.unwrap();
        let bucket = group.r_u_settings.as_ref().unwrap().r_u.as_ref().unwrap();
        bucket.settings.as_ref().unwrap().fill_rate as f64
    }

    let (low, high) = (rate(a).await, rate(b).await);
    assert_eq!((low, high), (100.0, 10000.0));
    let now = Instant::now();
    let ctx = Context::background();
    let left = new_limiter(now, low, 0, low, None);
    let right = new_limiter(now, high, 0, high, None);
    let max_wait = a.get_config().ltb_max_wait_duration;
    for _ in 0..2 {
        let reservation = left.reserve(&ctx, max_wait, now, 125.0);
        assert!(reservation.reserved());
        assert_eq!(reservation.delay_from(now), Duration::from_millis(250));
        {
            let reservations = [Some(&reservation)];
            let mut pending = std::pin::pin!(wait_reservations(&ctx, now, &reservations));
            assert!(futures::poll!(&mut pending).is_pending());
            close(left.available_tokens(now), -25.0);
            let other = right.reserve(&ctx, b.get_config().ltb_max_wait_duration, now, 125.0);
            assert!(other.reserved() && other.delay_from(now).is_zero());
        }
        close(left.available_tokens(now), low);
    }
    close(right.available_tokens(now), high - 250.0);
}

// A fresh mock domain with the same name gets a new ID and store. This
// tests retirement and stale routing, not restoration of persisted data.
#[test]
fn tenant_ru_survives_neighbor_replacement_and_transaction_rollback() {
    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), true);
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            if !self.0 {
                tikv_client::disable_resource_control();
            }
        }
    }
    let _restore = Restore(tikv_client::resource_control_enabled());
    tikv_client::enable_resource_control();
    let b = open("ks_b", 1000000);
    let rc = b.resource_groups_controller();
    let mut session = b.new_session().unwrap();
    for sql in [
        "use test",
        "create table t(id int primary key, v int)",
        "insert into t values(1,42)",
        "set resource group shared",
    ] {
        session.run(sql).unwrap();
    }
    let mut old = None;
    for round in 0..3 {
        // Avoid charging a pessimistic lock heartbeat to B on slow runs.
        session.run("begin optimistic").unwrap();
        session.run("update t set v = 99 where id = 1").unwrap();
        let before = bill(&rc);
        let a = open("ks_a", 1000000);
        let ar = a.resource_groups_controller();
        let id = keyspace_codec(&a).keyspace_id();
        if let Some((previous, retired, final_bill)) = old.take() {
            assert_ne!(id, previous);
            assert!(!Arc::ptr_eq(&ar, &retired));
            assert_eq!(bill(&retired), final_bill);
        }
        assert_eq!(bill(&ar), Consumption::default());
        let mut other = a.new_session().unwrap();
        super::run_under_group(&mut other, GROUP, "t");
        assert_eq!(row_text(other.run("select v from t where id=1"))[0][0], "1");
        assert_eq!(bill(&rc), before, "round {round}");
        let last = bill(&ar);
        assert!(last.r_r_u > 0.0 && last.w_r_u > 0.0);
        drop(other);
        let retiring = Arc::downgrade(&a);
        drop(a);
        assert!(retiring.upgrade().is_none(), "round {round}: tenant A is still held");
        session.run("rollback").unwrap();
        assert_eq!(row_text(session.run("select v from t where id=1"))[0][0], "42");
        assert!(bill(&rc).r_r_u > before.r_r_u);
        assert_eq!(bill(&ar), last);
        old = Some((id, ar, last));
    }
}
