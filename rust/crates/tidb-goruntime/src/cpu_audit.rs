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

//! Not in Go: an audit of CPU by (thread, tenant), apart from the tenant
//! ledger, to check it (multi-tenant plan step 2). Off unless
//! `TIDB_TENANT_CPU_AUDIT` is set (or [`enable`]).
//!
//! Each audited thread reads its own CPU clock (`CLOCK_THREAD_CPUTIME_ID`)
//! at every tag set and clear: a worker at each poll's start and end and at
//! a tenant change inside a poll, a helper thread at each job's start and
//! end. The interval since the last read goes to the tag that was on (or to
//! no tenant: a worker's scheduler and tokio time between polls). So a
//! thread's rows add up to its CPU since its first tag, and a cached helper
//! thread that works for X and then Y reports each separately. The ledger
//! (`tenant::cpu_ns`) is computed apart, from sysmon's reads of the worker
//! thread clocks split by poll time and from the helper charges.
//!
//! Read it with [`rows`] or [`by_tenant`], or set
//! `TIDB_TENANT_CPU_AUDIT=<file>`: sysmon then writes the rows to `<file>`
//! as TSV (`thread`, `tid`, `tenant slot`, `keyspace`, `intervals`,
//! `cpu_ns`) every second, replacing it. Any other non-empty value turns
//! the audit on without the file.

// The scheduler's own bookkeeping: these leaf locks are taken while a
// worker accounts a poll (also inside `set_tenant`), where a goroutine must
// not park, so they are the OS's.
#![allow(clippy::disallowed_types)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use crate::tenant::TenantSlot;

/// The key of time with no tenant tag on.
const NONE: u32 = u32::MAX;

static ON: AtomicBool = AtomicBool::new(false);

/// `TIDB_TENANT_CPU_AUDIT`: on when set and not empty or `off`; the file
/// sysmon writes when the value is a path.
static SETTING: LazyLock<(bool, Option<std::path::PathBuf>)> = LazyLock::new(|| {
    let value = std::env::var("TIDB_TENANT_CPU_AUDIT").unwrap_or_default();
    let value = value.trim();
    let on = !value.is_empty() && value != "off" && value != "0";
    let file = (on && (value.contains('/') || value.contains('.'))).then(|| std::path::PathBuf::from(value));
    if on {
        ON.store(true, Ordering::Relaxed);
    }
    (on, file)
});

/// Reads `TIDB_TENANT_CPU_AUDIT` (once, when the scheduler starts).
pub(crate) fn init() {
    LazyLock::force(&SETTING);
}

/// Turns the audit on (tests and probes).
pub fn enable() {
    ON.store(true, Ordering::Relaxed);
}

/// Whether the audit is on.
#[inline]
pub(crate) fn on() -> bool {
    ON.load(Ordering::Relaxed)
}

/// One audited thread: CPU by tag, and the number of intervals.
struct Thread {
    name: Arc<str>,
    tid: u64,
    sums: Mutex<HashMap<u32, (u64, u64)>>,
}

static THREADS: Mutex<Vec<Arc<Thread>>> = Mutex::new(Vec::new());

/// The thread's last clock read and the tag on since.
struct Local {
    thread: Arc<Thread>,
    last: std::cell::Cell<u64>,
    tag: std::cell::Cell<u32>,
}

thread_local! {
    static LOCAL: Local = {
        static NEXT_TID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let thread = Arc::new(Thread {
            name: Arc::from(std::thread::current().name().unwrap_or("unnamed")),
            tid: NEXT_TID.fetch_add(1, Ordering::Relaxed),
            sums: Mutex::new(HashMap::new()),
        });
        THREADS.lock().unwrap_or_else(PoisonError::into_inner).push(Arc::clone(&thread));
        Local { thread, last: std::cell::Cell::new(clock()), tag: std::cell::Cell::new(NONE) }
    };
}

/// The calling thread's CPU clock, in nanoseconds.
#[allow(unsafe_code)]
fn clock() -> u64 {
    // SAFETY: plain-old-data out-parameter.
    let mut now: libc::timespec = unsafe { std::mem::zeroed() };
    // SAFETY: `now` is a valid out-parameter.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut now) } != 0 {
        return 0;
    }
    u64::try_from(now.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(now.tv_nsec).unwrap_or(0)
}

/// The calling thread's tag changes to `tenant` (`None`: no tenant): the
/// CPU since its last change goes to the tag that was on.
#[inline]
pub(crate) fn switch(tenant: Option<TenantSlot>) {
    if on() {
        switch_slow(tenant.map_or(NONE, u32::from));
    }
}

fn switch_slow(tag: u32) {
    let _ = LOCAL.try_with(|local| {
        let now = clock();
        let used = now.saturating_sub(local.last.get());
        let previous = local.tag.replace(tag);
        local.last.set(now);
        if used != 0 || previous != NONE {
            let mut sums = local.thread.sums.lock().unwrap_or_else(PoisonError::into_inner);
            let sum = sums.entry(previous).or_default();
            sum.0 += 1;
            sum.1 += used;
        }
    });
}

/// One audit row: a thread's CPU while tenant `tenant` was on (`None`: no
/// tenant).
#[derive(Clone, Debug)]
pub struct Row {
    /// The thread's name.
    pub thread: Arc<str>,
    /// A process-unique number for the thread.
    pub tid: u64,
    /// The tenant, `None` for time with no tag on.
    pub tenant: Option<TenantSlot>,
    /// Tag intervals counted.
    pub intervals: u64,
    /// CPU, in nanoseconds.
    pub cpu_ns: u64,
}

/// Every audited thread's CPU by tenant, as of each thread's last tag
/// change.
#[must_use]
pub fn rows() -> Vec<Row> {
    let threads = THREADS.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let mut rows = Vec::new();
    for thread in threads {
        let sums = thread.sums.lock().unwrap_or_else(PoisonError::into_inner);
        for (&tag, &(intervals, cpu_ns)) in sums.iter() {
            rows.push(Row {
                thread: Arc::clone(&thread.name),
                tid: thread.tid,
                tenant: (tag != NONE).then(|| TenantSlot::try_from(tag).unwrap_or(crate::tenant::UNTAGGED)),
                intervals,
                cpu_ns,
            });
        }
    }
    rows.sort_by_key(|row| (row.tid, row.tenant));
    rows
}

/// [`rows`] summed by tenant (`None`: no tenant).
#[must_use]
pub fn by_tenant() -> Vec<(Option<TenantSlot>, u64)> {
    let mut sums: HashMap<Option<TenantSlot>, u64> = HashMap::new();
    for row in rows() {
        *sums.entry(row.tenant).or_default() += row.cpu_ns;
    }
    let mut sums: Vec<_> = sums.into_iter().collect();
    sums.sort();
    sums
}

/// Sysmon: writes the rows to the audit file, at most once a second.
pub(crate) fn dump_due(now: u64, last: &mut u64) {
    let Some(path) = SETTING.1.as_ref() else { return };
    if now.saturating_sub(*last) < 1_000_000_000 {
        return;
    }
    *last = now;
    let names: HashMap<TenantSlot, Arc<str>> = crate::tenant::snapshot().into_iter().map(|row| (row.slot, row.name)).collect();
    let mut text = String::from("thread\ttid\ttenant\tkeyspace\tintervals\tcpu_ns\n");
    for row in rows() {
        let (slot, keyspace) = match row.tenant {
            Some(slot) => (slot.to_string(), names.get(&slot).map_or_else(String::new, ToString::to_string)),
            None => ("-".to_owned(), String::new()),
        };
        text.push_str(&format!("{}\t{}\t{slot}\t{keyspace}\t{}\t{}\n", row.thread, row.tid, row.intervals, row.cpu_ns));
    }
    let staged = path.with_extension("tmp");
    if std::fs::write(&staged, text).is_ok() {
        let _ = std::fs::rename(&staged, path);
    }
}

/// Every live thread of the process with its CPU so far (nanoseconds), by
/// thread name, summed: what the audit and the ledger are checked against
/// (threads that ended are not in it).
#[must_use]
pub fn all_threads_by_name() -> Vec<(String, u64)> {
    let mut sums: HashMap<String, u64> = HashMap::new();
    for (name, cpu) in all_threads() {
        *sums.entry(name).or_default() += cpu;
    }
    let mut sums: Vec<_> = sums.into_iter().collect();
    sums.sort_by_key(|(_, cpu)| std::cmp::Reverse(*cpu));
    sums
}

#[cfg(target_os = "linux")]
fn all_threads() -> Vec<(String, u64)> {
    // SAFETY: no preconditions.
    #[allow(unsafe_code)]
    let tick = u64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) }).unwrap_or(100).max(1);
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else { return Vec::new() };
    let mut threads = Vec::new();
    for task in tasks.flatten() {
        let dir = task.path();
        let name = std::fs::read_to_string(dir.join("comm")).unwrap_or_default().trim().to_owned();
        let Ok(stat) = std::fs::read_to_string(dir.join("stat")) else { continue };
        // Fields after the command's closing parenthesis: state is field 3,
        // utime and stime are fields 14 and 15.
        let Some(rest) = stat.rsplit_once(')').map(|(_, rest)| rest) else { continue };
        let fields: Vec<&str> = rest.split_whitespace().collect();
        let ticks = |at: usize| fields.get(at - 3).and_then(|value| value.parse::<u64>().ok()).unwrap_or(0);
        threads.push((name, (ticks(14) + ticks(15)) * 1_000_000_000 / tick));
    }
    threads
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code, deprecated)]
fn all_threads() -> Vec<(String, u64)> {
    unsafe extern "C" {
        fn mach_port_deallocate(task: libc::mach_port_t, name: libc::mach_port_t) -> libc::kern_return_t;
    }
    let mut list: libc::thread_act_array_t = std::ptr::null_mut();
    let mut count: libc::mach_msg_type_number_t = 0;
    // SAFETY: valid out-parameters for the calling task.
    if unsafe { libc::task_threads(libc::mach_task_self(), &mut list, &mut count) } != 0 {
        return Vec::new();
    }
    let mut threads = Vec::new();
    for at in 0..count as usize {
        // SAFETY: `list` holds `count` thread ports.
        let port = unsafe { *list.add(at) };
        // SAFETY: plain-old-data out-parameter of the documented layout.
        let mut info: libc::thread_extended_info = unsafe { std::mem::zeroed() };
        let mut info_count = libc::THREAD_EXTENDED_INFO_COUNT;
        // SAFETY: `info` holds `info_count` integers; the port is live.
        let status = unsafe {
            libc::thread_info(port, libc::THREAD_EXTENDED_INFO as libc::thread_flavor_t, std::ptr::from_mut(&mut info).cast(), &mut info_count)
        };
        if status == 0 {
            // SAFETY: the kernel writes a NUL-terminated name.
            let name = unsafe { std::ffi::CStr::from_ptr(info.pth_name.as_ptr()) }.to_string_lossy().into_owned();
            threads.push((name, info.pth_user_time + info.pth_system_time));
        }
        // SAFETY: the port is ours to release.
        unsafe { mach_port_deallocate(libc::mach_task_self(), port) };
    }
    // SAFETY: the array `task_threads` allocated, of `count` ports.
    unsafe {
        libc::vm_deallocate(
            libc::mach_task_self(),
            list as libc::vm_address_t,
            count as libc::vm_size_t * std::mem::size_of::<libc::thread_act_t>() as libc::vm_size_t,
        )
    };
    threads
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn all_threads() -> Vec<(String, u64)> {
    Vec::new()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::tenant;

    /// A cached helper thread that works for X and then Y reports each
    /// apart, from its own clock reads.
    #[test]
    fn the_audit_splits_a_reused_thread_by_tenant() {
        super::enable();
        let (x, y) = (tenant::register("audit-x", None), tenant::register("audit-y", None));
        let start = |slot, ms: u64| {
            let _scope = crate::proc::enter_tenant(slot);
            crate::goroutine::go(move || {
                let from = super::clock();
                while super::clock() - from < ms * 1_000_000 {
                    std::hint::black_box(0u64);
                }
            })
            .unwrap()
        };
        start(x, 30).join().unwrap();
        start(y, 60).join().unwrap();
        let sum = |slot| super::rows().iter().filter(|row| row.tenant == Some(slot)).map(|row| row.cpu_ns).sum::<u64>();
        let (x_ns, y_ns) = (sum(x), sum(y));
        assert!(Duration::from_nanos(x_ns) >= Duration::from_millis(30) && Duration::from_nanos(x_ns) < Duration::from_millis(40), "x {x_ns}");
        assert!(Duration::from_nanos(y_ns) >= Duration::from_millis(60) && Duration::from_nanos(y_ns) < Duration::from_millis(70), "y {y_ns}");
    }
}
