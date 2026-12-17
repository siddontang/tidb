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

//! Not in Go: the heavy-tenant rule's probes (multi-tenant plan step 2),
//! over the embedded store, with sessions on goroutines tagged as tenants
//! the way a multi-keyspace node tags its connections. Ignored: a driver
//! runs each in a process of its own, with `GOMAXPROCS`,
//! `TIDB_TENANT_BACK_QUEUE` and the probe's settings in its environment,
//! and reads the `probe:` lines it prints.
//!
//! - `tenant_isolation_probe`: tenant A runs heavy queries on
//!   `PROBE_A_SESSIONS` sessions (at `PROBE_A_PRIORITY` high or equal);
//!   tenant B runs point selects every `PROBE_B_PERIOD_MS`. `PROBE_PLACE`:
//!   `same` puts them all on one worker, `across` places each session on
//!   its own (`proc::spawn`), `solo` runs B alone (the baseline), and
//!   `solo-warm` runs B beside untagged low-priority goroutines that burn
//!   50 us and yield, one per worker, so the workers stay busy (macOS runs
//!   a thread busy in short bursts on an efficiency core at a low clock,
//!   which a lone reader's latency then measures).
//! - `nine_heavy_tenants_probe`: nine tenants run heavy queries, the first
//!   with `PROBE_MANY_SESSIONS` sessions and the others with two, beside a
//!   point-select reader, all placed as connections are
//!   (`proc::spawn_connection`). Prints each tenant's CPU share from the
//!   scheduler's ledger.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_goruntime::{proc, tenant};
use tidb_session::domain::mock_store::MockStoreDomain;
use tidb_session::Session;

const STACK: usize = 32 << 20;
const ROWS: i64 = 60_000;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

fn store() -> Arc<MockStoreDomain> {
    let store = MockStoreDomain::create().expect("a mock store");
    let mut session = store.new_session().expect("a session");
    for sql in [
        "use test",
        "create table t (a bigint primary key, b bigint, c varchar(64), key (b))",
        "create resource group rg_high ru_per_sec = 1000000 priority = high",
    ] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let mut at = 0;
    while at < ROWS {
        let values: Vec<String> = (at..(at + 1000).min(ROWS))
            .map(|a| format!("({a}, {}, 'row-{:08}-{}')", (a * 7919) % ROWS, (a * 104_729) % 1_000_003, a % 97))
            .collect();
        session.run(&format!("insert into t values {}", values.join(","))).expect("rows");
        at += 1000;
    }
    store
}

fn session(store: &Arc<MockStoreDomain>, high: bool) -> Session {
    let mut session = store.new_session().expect("a session");
    session.run("use test").expect("use");
    if high {
        session.run("set resource group rg_high").expect("high priority group");
    }
    // `PROBE_SERIAL=1`: operators run on the session's goroutine (no
    // helper threads), so the heavy work is all the scheduler's to share.
    if std::env::var("PROBE_SERIAL").is_ok_and(|value| value == "1") {
        session.run("set @@tidb_executor_concurrency = 1").expect("serial operators");
    }
    session
}

/// The heavy statements, in turn: a hash join, a hash aggregate over every
/// row, a sort, a distinct count (each mostly SQL-node CPU).
const HEAVY: [&str; 4] = [
    "select count(*) from t t1 join t t2 on t1.b = t2.a where t1.a < 40000",
    "select b % 5000 as g, count(*), sum(a), max(c) from t group by g order by g limit 3",
    "select a, c from t order by c desc, a limit 5 offset 20000",
    "select count(distinct c), count(distinct b % 1000) from t",
];

/// `PROBE_A_QUERY=helper`: a hash aggregate under a projection, whose
/// work runs on helper threads (the projection's fetcher and workers, the
/// aggregate's lanes) rather than on the session's goroutine.
const HELPER_HEAVY: &str = "select max(n), max(s) from (select c, count(*) + 1 as n, sum(a) + 1 as s from t group by c) x";

/// Statements in flight by heavy tenant (h1 is 0).
static IN_FLIGHT: [std::sync::atomic::AtomicUsize; 10] = [const { std::sync::atomic::AtomicUsize::new(0) }; 10];

/// Runs heavy statements until `until` (heavy tenant `n`); answers how many
/// ran.
fn heavy_loop(mut session: Session, until: Instant, n: usize) -> u64 {
    let helper = std::env::var("PROBE_A_QUERY").is_ok_and(|value| value == "helper");
    let mut ran = 0u64;
    while Instant::now() < until {
        let sql = if helper { HELPER_HEAVY } else { HEAVY[(ran % HEAVY.len() as u64) as usize] };
        IN_FLIGHT[n].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        IN_FLIGHT[n].fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        ran += 1;
    }
    ran
}

/// Prints the helper-heavy statement's plan once.
fn explain_helper_heavy(store: &Arc<MockStoreDomain>) {
    if std::env::var("PROBE_A_QUERY").is_ok_and(|value| value == "helper") {
        let mut session = session(store, false);
        let plan = session.run(&format!("explain {HELPER_HEAVY}")).expect("explain");
        println!("probe-plan: {plan:?}");
    }
}

/// CPU over a window three ways: the ledger's per-tenant totals, the
/// independent audit by (thread, tenant) ([`tidb_goruntime::cpu_audit`]),
/// and the process's (`getrusage`).
struct CpuWindow {
    ledger: Vec<u64>,
    helper: Vec<u64>,
    audit: std::collections::HashMap<Option<tenant::TenantSlot>, u64>,
    process: u64,
}

impl CpuWindow {
    fn now() -> Self {
        let rows = tenant::snapshot();
        Self {
            ledger: rows.iter().map(|row| row.cpu_ns).collect(),
            helper: rows.iter().map(|row| row.helper_cpu_ns).collect(),
            audit: tidb_goruntime::cpu_audit::by_tenant().into_iter().collect(),
            process: tenant::process_cpu_ns(),
        }
    }

    /// Per slot (index) over `since..self`: ledger, helper part, audit; and
    /// the ledger total, the audit's no-tenant time, the process CPU.
    fn since(&self, since: &Self) -> (Vec<(u64, u64, u64)>, u64, u64, u64) {
        let slots = self.ledger.len();
        let at = |values: &Vec<u64>, slot: usize| values.get(slot).copied().unwrap_or(0);
        let audit = |window: &Self, slot: Option<tenant::TenantSlot>| window.audit.get(&slot).copied().unwrap_or(0);
        let per: Vec<(u64, u64, u64)> = (0..slots)
            .map(|slot| {
                let key = Some(tenant::TenantSlot::try_from(slot).unwrap());
                (
                    at(&self.ledger, slot).saturating_sub(at(&since.ledger, slot)),
                    at(&self.helper, slot).saturating_sub(at(&since.helper, slot)),
                    audit(self, key).saturating_sub(audit(since, key)),
                )
            })
            .collect();
        let ledger_total = per.iter().map(|row| row.0).sum();
        (per, ledger_total, audit(self, None).saturating_sub(audit(since, None)), self.process - since.process)
    }
}

/// Point selects at a fixed rate: read `n` is due at `start + n x period`,
/// and its latency is measured from that deadline, so a read that starts
/// late because an earlier one ran long counts its wait (no coordinated
/// omission). Every read due before `until` runs.
fn reader_loop(mut session: Session, start: Instant, until: Instant, period: Duration) -> Vec<Duration> {
    let mut latencies = Vec::new();
    let mut key = 1i64;
    let mut n = 0u32;
    loop {
        let due = start + period * n;
        if due >= until {
            break;
        }
        let now = Instant::now();
        if due > now {
            // The worker's own timer (ns resolution, seen between polls),
            // not tokio's millisecond wheel.
            proc::block_on(proc::sleep_on_worker(due - now));
        }
        key = (key * 48_271) % ROWS;
        session.run(&format!("select c from t where a = {key}")).expect("point select");
        latencies.push(due.elapsed());
        n += 1;
    }
    latencies
}

fn percentile(sorted: &[Duration], p: usize) -> Duration {
    sorted.get((sorted.len() * p / 100).min(sorted.len().saturating_sub(1))).copied().unwrap_or_default()
}

fn us(duration: Duration) -> u128 {
    duration.as_micros()
}

#[test]
#[ignore = "a gate probe: run by its driver, in a process of its own"]
fn tenant_isolation_probe() {
    let place = std::env::var("PROBE_PLACE").unwrap_or_else(|_| "same".to_owned());
    let high = std::env::var("PROBE_A_PRIORITY").is_ok_and(|value| value == "high");
    let a_sessions: usize = env_or("PROBE_A_SESSIONS", 4);
    let period = Duration::from_millis(env_or("PROBE_B_PERIOD_MS", 10));
    let warmup = Duration::from_secs(env_or("PROBE_WARMUP_S", 3));
    let measured = Duration::from_secs(env_or("PROBE_SECONDS", 10));
    let store = store();
    explain_helper_heavy(&store);
    let (a, b) = (tenant::register("probe-a", None), tenant::register("probe-b", None));
    let solo = place.starts_with("solo");
    let warm = place == "solo-warm";
    let started = Instant::now();
    let measure_from = started + warmup;
    let until = measure_from + measured;
    let cpu_before = Arc::new(tidb_goruntime::sync::Mutex::new(None));
    let run = {
        let store = Arc::clone(&store);
        let place = place.clone();
        move || {
            let mut heavy = Vec::new();
            if !solo {
                proc::set_tenant(a);
                for _ in 0..a_sessions {
                    let store = Arc::clone(&store);
                    let job = move || heavy_loop(session(&store, high), until, 0);
                    heavy.push(if place == "same" { proc::spawn_local(STACK, job) } else { proc::spawn(STACK, job) }.unwrap());
                }
            }
            if warm {
                proc::set_tenant(tenant::UNTAGGED);
                for _ in 0..proc::gomaxprocs() {
                    heavy.push(
                        proc::spawn(STACK, move || {
                            proc::set_priority(proc::Priority::Low);
                            while Instant::now() < until {
                                let burst = Instant::now();
                                while burst.elapsed() < Duration::from_micros(50) {
                                    std::hint::spin_loop();
                                }
                                proc::yield_now();
                            }
                            0
                        })
                        .unwrap(),
                    );
                }
            }
            proc::set_tenant(b);
            let reader_store = Arc::clone(&store);
            let job = move || reader_loop(session(&reader_store, false), measure_from, until, period);
            let reader = if place == "same" { proc::spawn_local(STACK, job) } else { proc::spawn(STACK, job) }.unwrap();
            proc::set_tenant(tenant::UNTAGGED);
            let latencies = reader.join().unwrap();
            let ran: u64 = heavy.into_iter().map(|one| one.join().unwrap()).sum();
            (latencies, ran)
        }
    };
    let watcher = std::thread::spawn({
        let cpu_before = Arc::clone(&cpu_before);
        move || {
            std::thread::sleep(warmup);
            *cpu_before.lock().unwrap() = Some((tenant::cpu_ns(a), tenant::cpu_ns(b)));
        }
    });
    let (mut latencies, ran) = proc::spawn(STACK, run).unwrap().join().unwrap();
    watcher.join().unwrap();
    std::thread::sleep(Duration::from_millis(60));
    let (a_before, b_before) = cpu_before.lock().unwrap().unwrap_or((0, 0));
    let a_cpu = tenant::cpu_ns(a) - a_before;
    let b_cpu = tenant::cpu_ns(b) - b_before;
    latencies.sort();
    println!(
        "probe: place={place} a_query={} a_priority={} a_sessions={a_sessions} rule={} gomaxprocs={} b_period_ms={} b_count={} \
         b_p50_us={} b_p90_us={} b_p99_us={} b_max_us={} a_statements={ran} a_cpu_ms={} b_cpu_ms={} slots(a,b)=({a},{b})",
        std::env::var("PROBE_A_QUERY").unwrap_or_else(|_| "mixed".to_owned()),
        if high { "high" } else { "equal" },
        std::env::var("TIDB_TENANT_BACK_QUEUE").unwrap_or_else(|_| "on".to_owned()),
        proc::gomaxprocs(),
        period.as_millis(),
        latencies.len(),
        us(percentile(&latencies, 50)),
        us(percentile(&latencies, 90)),
        us(percentile(&latencies, 99)),
        us(latencies.last().copied().unwrap_or_default()),
        a_cpu / 1_000_000,
        b_cpu / 1_000_000,
    );
}

#[test]
#[ignore = "a gate probe: run by its driver, in a process of its own"]
fn nine_heavy_tenants_probe() {
    let many: usize = env_or("PROBE_MANY_SESSIONS", 12);
    let others: usize = env_or("PROBE_OTHER_SESSIONS", 2);
    let period = Duration::from_millis(env_or("PROBE_B_PERIOD_MS", 10));
    let warmup = Duration::from_secs(env_or("PROBE_WARMUP_S", 3));
    let measured = Duration::from_secs(env_or("PROBE_SECONDS", 10));
    if std::env::var("PROBE_AUDIT").map_or(true, |value| value != "0") {
        tidb_goruntime::cpu_audit::enable();
    }
    let store = store();
    let heavy: Vec<tenant::TenantSlot> = (1..=9).map(|n| tenant::register(&format!("probe-h{n}"), None)).collect();
    let reader = tenant::register("probe-reader", None);
    let started = Instant::now();
    let measure_from = started + warmup;
    let until = measure_from + measured;
    let mut sessions = Vec::new();
    for (n, slot) in heavy.iter().enumerate() {
        for _ in 0..if n == 0 { many } else { others } {
            let store = Arc::clone(&store);
            let slot = *slot;
            sessions.push(
                proc::spawn_connection(STACK, move || {
                    proc::set_tenant(slot);
                    heavy_loop(session(&store, false), until, n)
                })
                .unwrap(),
            );
        }
    }
    let reader_store = Arc::clone(&store);
    let reading = proc::spawn_connection(STACK, move || {
        proc::set_tenant(reader);
        reader_loop(session(&reader_store, false), measure_from, until, period)
    })
    .unwrap();
    std::thread::sleep(measure_from.saturating_duration_since(Instant::now()));
    let before = CpuWindow::now();
    let threads_before: std::collections::HashMap<String, u64> = tidb_goruntime::cpu_audit::all_threads_by_name().into_iter().collect();
    // h1's admission hold and statements in flight, sampled every 10 ms.
    let watch = {
        let h1 = heavy[0];
        std::thread::spawn(move || {
            let (mut samples, mut held, mut in_flight) = (0u64, 0u64, 0u64);
            while Instant::now() < until {
                samples += 1;
                held += u64::from(tenant::admission_held(h1));
                in_flight += IN_FLIGHT[0].load(std::sync::atomic::Ordering::Relaxed) as u64;
                std::thread::sleep(Duration::from_millis(10));
            }
            (held as f64 / samples.max(1) as f64, in_flight as f64 / samples.max(1) as f64)
        })
    };
    let mut latencies = reading.join().unwrap();
    let statements: Vec<u64> = sessions.into_iter().map(|one| one.join().unwrap()).collect();
    std::thread::sleep(Duration::from_millis(60));
    let (per_slot, ledger_total, audit_untagged, process) = CpuWindow::now().since(&before);
    let (h1_held, h1_in_flight) = watch.join().unwrap();
    let mut threads: Vec<(String, u64)> = tidb_goruntime::cpu_audit::all_threads_by_name()
        .into_iter()
        .map(|(name, cpu)| {
            let used = cpu.saturating_sub(threads_before.get(&name).copied().unwrap_or(0));
            (name, used)
        })
        .collect();
    threads.sort_by_key(|(_, used)| std::cmp::Reverse(*used));
    let threads_total: u64 = threads.iter().map(|(_, used)| used).sum();
    let top: Vec<String> = threads.iter().take(12).map(|(name, used)| format!("{name}={}", used / 1_000_000)).collect();
    println!("probe-threads: total_ms={} top_ms=[{}]", threads_total / 1_000_000, top.join(","));
    let tenants: Vec<usize> = heavy.iter().chain([&reader]).map(|slot| usize::from(*slot)).collect();
    let share_of = |pick: fn(&(u64, u64, u64)) -> u64| {
        let used: Vec<u64> = tenants.iter().map(|slot| pick(&per_slot[*slot])).collect();
        let total: u64 = used.iter().sum();
        used.iter().map(|used| format!("{:.3}", *used as f64 / total.max(1) as f64)).collect::<Vec<_>>().join(",")
    };
    let total: u64 = tenants.iter().map(|slot| per_slot[*slot].0).sum();
    let helper_total: u64 = tenants.iter().map(|slot| per_slot[*slot].1).sum();
    let audit_total: u64 = per_slot.iter().map(|row| row.2).sum::<u64>() + audit_untagged;
    latencies.sort();
    let mut per_tenant = Vec::new();
    let mut at = 0;
    for n in 0..9 {
        let count = if n == 0 { many } else { others };
        per_tenant.push(statements[at..at + count].iter().sum::<u64>());
        at += count;
    }
    println!(
        "probe: nine rule={} serial={} gomaxprocs={} many_sessions={many} other_sessions={others} \
         admission={} audit_shares(h1..h9,reader)=[{}] ledger_shares=[{}] statements(h1..h9)={per_tenant:?} reader_count={} \
         reader_p50_us={} reader_p99_us={} tenants_cpu_ms={} helper_cpu_ms={} ledger_all_ms={} process_cpu_ms={} \
         coverage(ledger/process)={:.3} audit_all_ms={} audit_untagged_ms={} coverage(audit/process)={:.3} \
         h1_held={h1_held:.2} h1_in_flight={h1_in_flight:.1} max_wait_ms={} pace_ms={}",
        std::env::var("TIDB_TENANT_BACK_QUEUE").unwrap_or_else(|_| "on".to_owned()),
        std::env::var("PROBE_SERIAL").unwrap_or_else(|_| "0".to_owned()),
        proc::gomaxprocs(),
        std::env::var("TIDB_TENANT_ADMISSION").unwrap_or_else(|_| "off".to_owned()),
        share_of(|row| row.2),
        share_of(|row| row.0),
        latencies.len(),
        us(percentile(&latencies, 50)),
        us(percentile(&latencies, 99)),
        total / 1_000_000,
        helper_total / 1_000_000,
        ledger_total / 1_000_000,
        process / 1_000_000,
        ledger_total as f64 / process.max(1) as f64,
        audit_total / 1_000_000,
        audit_untagged / 1_000_000,
        audit_total as f64 / process.max(1) as f64,
        std::env::var("TIDB_TENANT_ADMISSION_MAX_WAIT_MS").unwrap_or_else(|_| "1000".to_owned()),
        std::env::var("TIDB_TENANT_ADMISSION_PACE_MS").unwrap_or_else(|_| "0".to_owned()),
    );
    if let Ok(path) = std::env::var("PROBE_AUDIT_DUMP") {
        let mut text = String::new();
        for row in tidb_goruntime::cpu_audit::rows() {
            text.push_str(&format!("{}\t{}\t{:?}\t{}\t{}\n", row.thread, row.tid, row.tenant, row.intervals, row.cpu_ns));
        }
        std::fs::write(path, text).expect("audit dump");
    }
}
