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

/// Runs heavy statements until `until`; answers how many ran.
fn heavy_loop(mut session: Session, until: Instant) -> u64 {
    let mut ran = 0u64;
    while Instant::now() < until {
        let sql = HEAVY[(ran % HEAVY.len() as u64) as usize];
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        ran += 1;
    }
    ran
}

/// Point selects every `period` from `start` until `until`: each one's
/// latency from when it was due (or from when the previous one finished,
/// when that was later), so a late wake counts as a client would see it.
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
    let (a, b) = (tenant::register("probe-a", None), tenant::register("probe-b", None));
    let solo = place.starts_with("solo");
    let warm = place == "solo-warm";
    let started = Instant::now();
    let measure_from = started + warmup;
    let until = measure_from + measured;
    let cpu_before = Arc::new(std::sync::Mutex::new(None));
    let run = {
        let store = Arc::clone(&store);
        let place = place.clone();
        move || {
            let mut heavy = Vec::new();
            if !solo {
                proc::set_tenant(a);
                for _ in 0..a_sessions {
                    let store = Arc::clone(&store);
                    let job = move || heavy_loop(session(&store, high), until);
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
        "probe: place={place} a_priority={} a_sessions={a_sessions} rule={} gomaxprocs={} b_period_ms={} b_count={} \
         b_p50_us={} b_p90_us={} b_p99_us={} b_max_us={} a_statements={ran} a_cpu_ms={} b_cpu_ms={} slots(a,b)=({a},{b})",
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
                    heavy_loop(session(&store, false), until)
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
    let before: Vec<u64> = heavy.iter().chain([&reader]).map(|slot| tenant::cpu_ns(*slot)).collect();
    let mut latencies = reading.join().unwrap();
    let statements: Vec<u64> = sessions.into_iter().map(|one| one.join().unwrap()).collect();
    std::thread::sleep(Duration::from_millis(60));
    let used: Vec<u64> =
        heavy.iter().chain([&reader]).zip(&before).map(|(slot, before)| tenant::cpu_ns(*slot) - before).collect();
    let total: u64 = used.iter().sum();
    let shares: Vec<String> = used.iter().map(|used| format!("{:.3}", *used as f64 / total.max(1) as f64)).collect();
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
         shares(h1..h9,reader)=[{}] statements(h1..h9)={per_tenant:?} reader_count={} reader_p50_us={} reader_p99_us={} total_cpu_ms={}",
        std::env::var("TIDB_TENANT_BACK_QUEUE").unwrap_or_else(|_| "on".to_owned()),
        std::env::var("PROBE_SERIAL").unwrap_or_else(|_| "0".to_owned()),
        proc::gomaxprocs(),
        shares.join(","),
        latencies.len(),
        us(percentile(&latencies, 50)),
        us(percentile(&latencies, 99)),
        total / 1_000_000,
    );
}
