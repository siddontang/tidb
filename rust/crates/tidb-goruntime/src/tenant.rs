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

//! Tenants of the goroutine scheduler and the CPU each one used.
//!
//! A node serving several keyspaces runs every tenant's goroutines on the
//! same workers. Each goroutine carries a tenant slot ([`crate::proc::set_tenant`],
//! inherited by the goroutines it starts); this module is the process table
//! of slots (keyspace to slot, with a weight and counters) and the CPU
//! ledger.
//!
//! The ledger: a worker adds each poll's wall time ([`crate::proc::nanotime`]
//! before and after the resume) to its own per-tenant table. Sysmon already
//! reads every worker thread's CPU clock each period; it splits that
//! period's CPU over the tenants polled in it by their share of the polled
//! wall time, and what no poll covers (the scheduler itself, tokio's tasks
//! and I/O driver on the worker) is unattributed. A goroutine suspended on
//! a wait (a TiKV reply) is not polled, so it is charged nothing while it
//! waits. Threads shared by every tenant (the I/O runtime, the PD client's
//! thread) are counted on their own ([`track_shared_thread`]) and charged to
//! no tenant.
//!
//! A node serving one keyspace never sets a tenant: everything is slot
//! [`UNTAGGED`], and nothing is scheduled differently.

// The table's locks are std's, as the scheduler's own are: held briefly,
// never across a suspend, and taken by sysmon and thread exits too.
#![allow(clippy::disallowed_types)]

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

/// A tenant's slot in the process table.
pub type TenantSlot = u16;

/// Work for no tenant in particular: the process itself, a connection
/// before it knows its keyspace, and every goroutine of a node serving one
/// keyspace.
pub const UNTAGGED: TenantSlot = 0;

/// Slots in the table, [`UNTAGGED`] included. A keyspace registered past
/// this is counted as [`UNTAGGED`].
pub const MAX_TENANTS: usize = 1024;

/// One row of the process table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tenant {
    /// Its slot.
    pub slot: TenantSlot,
    /// The keyspace's name (empty for [`UNTAGGED`]).
    pub name: Arc<str>,
    /// The keyspace's ID, once a registration named it.
    pub keyspace_id: Option<u32>,
    /// Its weight for a share of the workers: its RU limit, 0 when it has
    /// none ([`set_weight`]).
    pub weight: u32,
    /// How long its statements waited for admission ([`admission_wait`]),
    /// in nanoseconds.
    pub admission_wait_ns: u64,
    /// CPU its goroutines used on the workers and its helper jobs used on
    /// their OS threads ([`helper_cpu_ns`](Self::helper_cpu_ns)), in
    /// nanoseconds.
    pub cpu_ns: u64,
    /// The part of `cpu_ns` its helper jobs used on OS threads (lanes,
    /// [`crate::goroutine::go`]), in nanoseconds.
    pub helper_cpu_ns: u64,
    /// SQL CPU request units its resource-group controller reported for it,
    /// in milli-RU ([`add_reported_ru`]).
    pub reported_milli_ru: u64,
}

/// Keyspace name to slot.
type SlotByName = std::collections::HashMap<Arc<str>, TenantSlot>;
/// Each slot's keyspace name and ID (index = slot).
type Keyspaces = Vec<(Arc<str>, Option<u32>)>;

struct Table {
    by_keyspace: Mutex<(SlotByName, Keyspaces)>,
    /// Slots in use, [`UNTAGGED`] included (read without the lock).
    len: AtomicUsize,
    weight: Box<[AtomicU32]>,
    /// Written by sysmon, and by helper jobs as they end
    /// ([`crate::helper_cpu`]).
    cpu_ns: Box<[AtomicU64]>,
    helper_cpu_ns: Box<[AtomicU64]>,
    reported_milli_ru: Box<[AtomicU64]>,
    /// Over its share of a busy node ([`Admission`]): its next statements
    /// wait before they start.
    held: Box<[AtomicBool]>,
    /// When it was last held, and when its next statement may start after
    /// a hold ([`admission_may_start`]), [`crate::proc::nanotime`].
    held_at: Box<[AtomicU64]>,
    next_start: Box<[AtomicU64]>,
    admission_wait_ns: Box<[AtomicU64]>,
    /// When [`weight_refresh_due`] last answered yes ([`crate::proc::nanotime`]).
    weight_refreshed_at: Box<[AtomicU64]>,
    /// A keyspace found the table full (logged once).
    full: AtomicBool,
}

fn atomics<T>(new: impl Fn() -> T) -> Box<[T]> {
    (0..MAX_TENANTS).map(|_| new()).collect()
}

static TABLE: LazyLock<Table> = LazyLock::new(|| Table {
    by_keyspace: Mutex::new((std::collections::HashMap::new(), vec![(Arc::from(""), None)])),
    len: AtomicUsize::new(1),
    weight: atomics(|| AtomicU32::new(0)),
    cpu_ns: atomics(|| AtomicU64::new(0)),
    helper_cpu_ns: atomics(|| AtomicU64::new(0)),
    reported_milli_ru: atomics(|| AtomicU64::new(0)),
    held: atomics(|| AtomicBool::new(false)),
    held_at: atomics(|| AtomicU64::new(0)),
    next_start: atomics(|| AtomicU64::new(0)),
    admission_wait_ns: atomics(|| AtomicU64::new(0)),
    weight_refreshed_at: atomics(|| AtomicU64::new(0)),
    full: AtomicBool::new(false),
});

/// Worker CPU no poll covered: the scheduler, and tokio's own tasks and I/O
/// driver on the worker threads.
static UNATTRIBUTED_NS: AtomicU64 = AtomicU64::new(0);

/// The slot of keyspace `name` (whose ID is `keyspace_id`, when the caller
/// knows it), registering it on first use. A keyspace keeps its slot for
/// the life of the process, so a reopened keyspace continues its counters.
/// The empty name is [`UNTAGGED`].
pub fn register(name: &str, keyspace_id: Option<u32>) -> TenantSlot {
    if name.is_empty() {
        return UNTAGGED;
    }
    let table = &*TABLE;
    let mut guard = table.by_keyspace.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let (by_keyspace, slots) = &mut *guard;
    if let Some(slot) = by_keyspace.get(name).copied() {
        let known = &mut slots[usize::from(slot)].1;
        if known.is_none() {
            *known = keyspace_id;
        }
        return slot;
    }
    if slots.len() >= MAX_TENANTS {
        if !table.full.swap(true, Ordering::Relaxed) {
            eprintln!("goroutine tenants: more than {MAX_TENANTS} keyspaces; keyspace {name} and later ones are counted as untagged");
        }
        return UNTAGGED;
    }
    let slot = TenantSlot::try_from(slots.len()).unwrap_or(UNTAGGED);
    let name: Arc<str> = Arc::from(name);
    slots.push((Arc::clone(&name), keyspace_id));
    by_keyspace.insert(name, slot);
    table.len.store(slots.len(), Ordering::Release);
    slot
}

/// The slot keyspace `name` was registered at, if it was.
#[must_use]
pub fn slot_of(name: &str) -> Option<TenantSlot> {
    TABLE.by_keyspace.lock().unwrap_or_else(std::sync::PoisonError::into_inner).0.get(name).copied()
}

/// Slots in use, [`UNTAGGED`] included.
pub(crate) fn len() -> usize {
    TABLE.len.load(Ordering::Acquire)
}

/// A slot as an index of the per-tenant tables (out of range: [`UNTAGGED`]).
pub(crate) fn index(slot: TenantSlot) -> usize {
    let index = usize::from(slot);
    if index < MAX_TENANTS {
        index
    } else {
        0
    }
}

/// Sets the weight of `slot` for its share of the workers: its RU limit, 0
/// for none. Shares follow the weights only while every tenant sharing
/// has one; otherwise they are equal.
pub fn set_weight(slot: TenantSlot, weight: u32) {
    TABLE.weight[index(slot)].store(weight, Ordering::Relaxed);
}

/// Whether `slot`'s weight is due a refresh (at most once a second, for
/// the caller that answers it).
#[must_use]
pub fn weight_refresh_due(slot: TenantSlot) -> bool {
    let at = &TABLE.weight_refreshed_at[index(slot)];
    let now = crate::proc::nanotime();
    let last = at.load(Ordering::Relaxed);
    (last == 0 || now.saturating_sub(last) >= 1_000_000_000)
        && at.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_ok()
}

/// The weight of slot index `slot` ([`set_weight`]).
pub(crate) fn weight(slot: usize) -> u32 {
    TABLE.weight.get(slot).map_or(0, |weight| weight.load(Ordering::Relaxed))
}

/// CPU the goroutines of `slot` used on the workers (as of sysmon's last
/// period) and its helper jobs used on OS threads, in nanoseconds.
#[must_use]
pub fn cpu_ns(slot: TenantSlot) -> u64 {
    TABLE.cpu_ns[index(slot)].load(Ordering::Relaxed)
}

/// The part of [`cpu_ns`] the helper jobs of `slot` used on OS threads
/// ([`crate::helper_cpu`]), in nanoseconds.
#[must_use]
pub fn helper_cpu_ns(slot: TenantSlot) -> u64 {
    TABLE.helper_cpu_ns[index(slot)].load(Ordering::Relaxed)
}

/// Charges `ns` of helper-thread CPU to `slot`.
pub(crate) fn add_helper_cpu(slot: TenantSlot, ns: u64) {
    let at = index(slot);
    TABLE.helper_cpu_ns[at].fetch_add(ns, Ordering::Relaxed);
    TABLE.cpu_ns[at].fetch_add(ns, Ordering::Relaxed);
}

/// Worker CPU charged to no tenant, in nanoseconds.
#[must_use]
pub fn unattributed_cpu_ns() -> u64 {
    UNATTRIBUTED_NS.load(Ordering::Relaxed)
}

/// Records SQL CPU request units a resource-group controller computed for
/// `slot` (reported, not charged).
pub fn add_reported_ru(slot: TenantSlot, ru: f64) {
    if ru.is_finite() && ru > 0.0 {
        // Milli-RU: one third of a request unit per CPU millisecond keeps
        // three digits.
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let milli = (ru * 1000.0).round() as u64;
        TABLE.reported_milli_ru[index(slot)].fetch_add(milli, Ordering::Relaxed);
    }
}

/// The process table.
#[must_use]
pub fn snapshot() -> Vec<Tenant> {
    let table = &*TABLE;
    let slots = table.by_keyspace.lock().unwrap_or_else(std::sync::PoisonError::into_inner).1.clone();
    slots
        .into_iter()
        .enumerate()
        .map(|(index, (name, keyspace_id))| Tenant {
            slot: TenantSlot::try_from(index).unwrap_or(UNTAGGED),
            name,
            keyspace_id,
            weight: table.weight[index].load(Ordering::Relaxed),
            cpu_ns: table.cpu_ns[index].load(Ordering::Relaxed),
            helper_cpu_ns: table.helper_cpu_ns[index].load(Ordering::Relaxed),
            reported_milli_ru: table.reported_milli_ru[index].load(Ordering::Relaxed),
            admission_wait_ns: table.admission_wait_ns[index].load(Ordering::Relaxed),
        })
        .collect()
}

/// The process's CPU so far (user and system), from `getrusage`.
#[allow(unsafe_code)]
pub fn process_cpu_ns() -> u64 {
    // SAFETY: plain-old-data out-parameter.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `usage` is a valid out-parameter.
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    let nanos = |time: libc::timeval| {
        u64::try_from(time.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(time.tv_usec).unwrap_or(0) * 1000
    };
    nanos(usage.ru_utime) + nanos(usage.ru_stime)
}

/// Whether statement admission is on: `TIDB_TENANT_ADMISSION=on` (off by
/// default).
pub static ADMISSION_ON: LazyLock<bool> =
    LazyLock::new(|| std::env::var("TIDB_TENANT_ADMISSION").is_ok_and(|value| value.trim() == "on"));

/// Whether tenant `slot`'s next statement waits before it starts: the node
/// (the process) is over [`ADMISSION_BUSY_PERMILLE`] of `GOMAXPROCS` cores
/// and the tenant
/// used more than its share over the last second ([`Admission`]). Always
/// false with admission off, and for [`UNTAGGED`].
#[must_use]
pub fn admission_held(slot: TenantSlot) -> bool {
    slot != UNTAGGED && TABLE.held[index(slot)].load(Ordering::Relaxed)
}

/// Whether a statement of `slot` may start now: it is not held and, within
/// a second after its last hold, no other of its statements started in the
/// last `pace_ns`, so a released tenant's waiting statements start one by
/// one rather than all at once (`pace_ns` 0: no pacing).
pub fn admission_may_start(slot: TenantSlot, pace_ns: u64) -> bool {
    if admission_held(slot) {
        return false;
    }
    if pace_ns == 0 || slot == UNTAGGED {
        return true;
    }
    let at = index(slot);
    let now = crate::proc::nanotime();
    if now.saturating_sub(TABLE.held_at[at].load(Ordering::Relaxed)) >= ADMISSION_WINDOW_NS {
        return true;
    }
    let next = TABLE.next_start[at].load(Ordering::Relaxed);
    now >= next && TABLE.next_start[at].compare_exchange(next, now + pace_ns, Ordering::Relaxed, Ordering::Relaxed).is_ok()
}

/// Records that a statement of `slot` waited `ns` for admission.
pub fn admission_wait(slot: TenantSlot, ns: u64) {
    TABLE.admission_wait_ns[index(slot)].fetch_add(ns, Ordering::Relaxed);
}

/// The node is busy past this share of `GOMAXPROCS` cores (thousandths).
pub const ADMISSION_BUSY_PERMILLE: u64 = 800;
/// The window admission measures over.
const ADMISSION_WINDOW_NS: u64 = 1_000_000_000;
/// How often sysmon decides admission.
const ADMISSION_EVERY_NS: u64 = 100_000_000;

/// The tenants among `used` (slot index, CPU in the window) that used more
/// than their share of what all of them used: by weight when each has one,
/// else equal; none unless two or more used any. A 1/16 margin keeps even
/// shares from flapping.
pub(crate) fn over_share(used: &[(usize, u64)], weight: impl Fn(usize) -> u32) -> Vec<usize> {
    let active: Vec<(usize, u64)> = used.iter().copied().filter(|(slot, ns)| *slot != 0 && *ns != 0).collect();
    if active.len() < 2 {
        return Vec::new();
    }
    let weights_known = active.iter().all(|(slot, _)| weight(*slot) != 0);
    let weight_of = |slot: usize| if weights_known { u128::from(weight(slot)) } else { 1 };
    let total_weight: u128 = active.iter().map(|(slot, _)| weight_of(*slot)).sum();
    let total: u128 = active.iter().map(|(_, ns)| u128::from(*ns)).sum();
    active
        .iter()
        .filter(|(slot, ns)| u128::from(*ns) * total_weight * 16 > total * weight_of(*slot) * 17)
        .map(|(slot, _)| *slot)
        .collect()
}

/// Sysmon's view for statement admission: the process's CPU and each
/// tenant's over the last second.
#[derive(Default)]
pub(crate) struct Admission {
    /// Snapshots: when, the process's cumulative CPU, each tenant's.
    ring: std::collections::VecDeque<(u64, u64, Vec<u64>)>,
    decided_at: u64,
    held: Vec<usize>,
}

impl Admission {
    /// One sysmon period at `now`, with `workers` workers (`GOMAXPROCS`).
    /// Every [`ADMISSION_EVERY_NS`] it decides which tenants are held.
    pub(crate) fn observe(&mut self, now: u64, workers: usize) {
        if now.saturating_sub(self.decided_at) < ADMISSION_EVERY_NS {
            return;
        }
        self.decided_at = now;
        let tenants = len();
        let snapshot: Vec<u64> = (0..tenants).map(|slot| TABLE.cpu_ns[slot].load(Ordering::Relaxed)).collect();
        self.ring.push_back((now, process_cpu_ns(), snapshot));
        while self.ring.len() > 2 && self.ring[1].0 + ADMISSION_WINDOW_NS <= now {
            self.ring.pop_front();
        }
        let held = self.decide(now, workers);
        for slot in &self.held {
            if !held.contains(slot) {
                TABLE.held[*slot].store(false, Ordering::Relaxed);
            }
        }
        for slot in &held {
            TABLE.held[*slot].store(true, Ordering::Relaxed);
            TABLE.held_at[*slot].store(now, Ordering::Relaxed);
        }
        self.held = held;
    }

    fn decide(&self, now: u64, workers: usize) -> Vec<usize> {
        let (Some((from, cpu_from, tenants_from)), Some((_, cpu_now, tenants_now))) = (self.ring.front(), self.ring.back()) else {
            return Vec::new();
        };
        let span = now.saturating_sub(*from);
        if span < ADMISSION_WINDOW_NS / 2 || workers == 0 {
            return Vec::new();
        }
        let busy = u128::from(cpu_now.saturating_sub(*cpu_from)) * 1000;
        if busy <= u128::from(span) * workers as u128 * u128::from(ADMISSION_BUSY_PERMILLE) {
            return Vec::new();
        }
        let used: Vec<(usize, u64)> = tenants_now
            .iter()
            .enumerate()
            .map(|(slot, now)| (slot, now.saturating_sub(tenants_from.get(slot).copied().unwrap_or(0))))
            .collect();
        over_share(&used, weight)
    }
}

/// The poll (or the part of one since a tenant change) running on a worker
/// as sysmon read its ledger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RunningPoll {
    /// The worker's `schedtick` (odd), which tells one poll part from the
    /// next.
    pub(crate) tick: u64,
    /// When it started (`proc::nanotime`).
    pub(crate) started: u64,
    /// Its tenant slot's index.
    pub(crate) tenant: usize,
}

/// One worker's view in sysmon: each tenant's ledger time as of the last
/// period, and the CPU credited so far to the poll running then.
#[derive(Default)]
pub(crate) struct WorkerCharge {
    seen: Vec<u64>,
    deltas: Vec<u64>,
    /// The running poll's tick and the CPU credited to it so far.
    running: Option<(u64, u64)>,
    /// When the last period was read.
    read_at: u64,
}

impl WorkerCharge {
    /// Charges a period of one worker: `ledger` is each tenant's ledger
    /// time on it so far (cumulative nanoseconds: polls' wall time, or
    /// their thread CPU for the long ones), `cpu` the worker thread's CPU
    /// used in the period (`None` when unknown: nothing is charged),
    /// `running` the poll running at `now` (not in the ledger yet).
    ///
    /// The running poll is credited the CPU the ended polls leave of the
    /// period, at most its wall time in the period: a poll blocked in the
    /// OS is credited none of the others' CPU, and when it ends the ledger
    /// takes its own CPU, less what it was credited.
    ///
    /// The ledger time is the CPU of the polls while the thread ran
    /// without being descheduled; the thread's CPU caps it when the OS took
    /// the thread away within a poll. The capped total is split by each
    /// tenant's share of the ledger time, and the rest is unattributed.
    pub(crate) fn charge(&mut self, ledger: &[u64], cpu: Option<u64>, running: Option<RunningPoll>, now: u64) {
        if self.seen.len() < ledger.len() {
            self.seen.resize(ledger.len(), 0);
        }
        let ended: u64 = self.seen.iter().zip(ledger).map(|(seen, now)| now.saturating_sub(*seen)).sum();
        let credited = running.map(|poll| {
            let from = poll.started.max(self.read_at);
            let credit = cpu.map_or(0, |cpu| cpu.saturating_sub(ended).min(now.saturating_sub(from)));
            match self.running {
                Some((tick, before)) if tick == poll.tick => (poll, before + credit),
                _ => (poll, credit),
            }
        });
        self.running = credited.map(|(poll, credit)| (poll.tick, credit));
        self.read_at = now;
        self.deltas.clear();
        let mut polled = 0u64;
        for (slot, (seen, now)) in self.seen.iter_mut().zip(ledger).enumerate() {
            let mut now = *now;
            if let Some((poll, credit)) = credited {
                if poll.tenant == slot {
                    now += credit;
                }
            }
            // A ledger that ends below what was credited (or read while a
            // poll was changing tenant) is not taken back: nothing is
            // charged twice.
            let delta = now.saturating_sub(*seen);
            *seen = (*seen).max(now);
            polled = polled.saturating_add(delta);
            self.deltas.push(delta);
        }
        let Some(cpu) = cpu else { return };
        let attributed = cpu.min(polled);
        let mut charged = 0u64;
        if attributed > 0 {
            for (slot, delta) in self.deltas.iter().enumerate() {
                if *delta == 0 {
                    continue;
                }
                let share = u64::try_from(u128::from(attributed) * u128::from(*delta) / u128::from(polled)).unwrap_or(0);
                TABLE.cpu_ns[slot].fetch_add(share, Ordering::Relaxed);
                charged += share;
            }
        }
        UNATTRIBUTED_NS.fetch_add(cpu - charged, Ordering::Relaxed);
    }
}

/// A thread shared by every tenant whose CPU is counted on its own.
struct SharedThread {
    name: Arc<str>,
    cpu: crate::proc::ThreadCpu,
    /// Its CPU clock when it was registered.
    from: u64,
    id: u64,
}

/// CPU by thread name, in nanoseconds.
pub type CpuByName = Vec<(Arc<str>, u64)>;

/// Live shared threads, and the CPU of the ended ones by name.
static SHARED: Mutex<(Vec<SharedThread>, CpuByName)> = Mutex::new((Vec::new(), Vec::new()));
static SHARED_IDS: AtomicU64 = AtomicU64::new(0);

/// Removes the thread's entry when it ends, keeping its CPU.
struct SharedThreadGuard(u64);

impl Drop for SharedThreadGuard {
    fn drop(&mut self) {
        let mut shared = SHARED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let (live, ended) = &mut *shared;
        let Some(position) = live.iter().position(|thread| thread.id == self.0) else { return };
        let thread = live.swap_remove(position);
        let used = thread.cpu.nanos().map_or(0, |now| now.saturating_sub(thread.from));
        match ended.iter_mut().find(|(name, _)| *name == thread.name) {
            Some((_, total)) => *total += used,
            None => ended.push((thread.name, used)),
        }
    }
}

thread_local! {
    static SHARED_THREAD: std::cell::RefCell<Option<SharedThreadGuard>> = const { std::cell::RefCell::new(None) };
}

/// Counts the calling thread's CPU under `name` from now until it ends, as
/// CPU shared by every tenant (the I/O runtime's threads, the PD client's
/// thread): [`shared_thread_cpu`] reports it and no tenant is charged.
pub fn track_shared_thread(name: &str) {
    let Some(from) = crate::proc::ThreadCpu::current().nanos() else { return };
    let id = SHARED_IDS.fetch_add(1, Ordering::Relaxed);
    SHARED.lock().unwrap_or_else(std::sync::PoisonError::into_inner).0.push(SharedThread {
        name: Arc::from(name),
        cpu: crate::proc::ThreadCpu::current(),
        from,
        id,
    });
    let previous = SHARED_THREAD.with(|guard| guard.borrow_mut().replace(SharedThreadGuard(id)));
    drop(previous);
}

/// CPU of the shared threads by name ([`track_shared_thread`]), in
/// nanoseconds.
#[must_use]
pub fn shared_thread_cpu() -> CpuByName {
    let shared = SHARED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let (live, ended) = &*shared;
    let mut totals = ended.clone();
    for thread in live {
        let used = thread.cpu.nanos().map_or(0, |now| now.saturating_sub(thread.from));
        match totals.iter_mut().find(|(name, _)| *name == thread.name) {
            Some((_, total)) => *total += used,
            None => totals.push((Arc::clone(&thread.name), used)),
        }
    }
    totals
}

/// The test build's reference: each poll's CPU read from the worker
/// thread's own clock (`CLOCK_THREAD_CPUTIME_ID`) before and after it, per
/// tenant.
#[cfg(test)]
pub(crate) static REFERENCE_NS: LazyLock<Box<[AtomicU64]>> = LazyLock::new(|| atomics(|| AtomicU64::new(0)));

#[cfg(test)]
#[allow(unsafe_code)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::proc;

    const STACK: usize = 256 * 1024;

    /// Spins for about `micros` of thread CPU.
    fn burn(micros: u64) {
        let until = thread_cpu_ns() + micros * 1000;
        let mut x = 1u64;
        while thread_cpu_ns() < until {
            for _ in 0..200 {
                x = std::hint::black_box(x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1));
            }
        }
        std::hint::black_box(x);
    }

    fn thread_cpu_ns() -> u64 {
        let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `time` is a valid out-parameter.
        unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
        u64::try_from(time.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(time.tv_nsec).unwrap_or(0)
    }

    fn reference(slot: TenantSlot) -> u64 {
        REFERENCE_NS[usize::from(slot)].load(Ordering::Relaxed)
    }

    #[test]
    fn a_keyspace_keeps_its_slot() {
        let first = register("ks-a", None);
        let second = register("ks-b", Some(9_000_002));
        assert_ne!(first, UNTAGGED);
        assert_ne!(first, second);
        assert_eq!(register("ks-a", Some(9_000_001)), first);
        assert_eq!(slot_of("ks-b"), Some(second));
        assert_eq!(register("", Some(1)), UNTAGGED);
        let rows = snapshot();
        assert_eq!(rows[usize::from(first)].name.as_ref(), "ks-a");
        assert_eq!(rows[usize::from(first)].keyspace_id, Some(9_000_001));
        assert_eq!(rows[0].slot, UNTAGGED);
    }

    /// The split: polled time capped by the thread's CPU, by share; the rest
    /// unattributed; a tenant not polled in the period is charged nothing.
    #[test]
    fn a_period_splits_by_polled_share() {
        let a = register("split-a", None);
        let b = register("split-b", None);
        let (a_index, b_index) = (usize::from(a), usize::from(b));
        let width = a_index.max(b_index) + 1;
        let mut charge = WorkerCharge::default();
        let mut wall = vec![0u64; width];
        charge.charge(&wall, None, None, MS);
        let (a0, b0, u0) = (cpu_ns(a), cpu_ns(b), unattributed_cpu_ns());
        // Idle worker: 3 ms of polls (2:1) and 0.5 ms of its own work.
        wall[a_index] += 2_000_000;
        wall[b_index] += 1_000_000;
        charge.charge(&wall, Some(3_500_000), None, 11 * MS);
        assert_eq!(cpu_ns(a) - a0, 2_000_000);
        assert_eq!(cpu_ns(b) - b0, 1_000_000);
        assert!(unattributed_cpu_ns() - u0 >= 500_000);
        // Descheduled within polls: 10 ms polled on 6 ms of CPU.
        wall[a_index] += 5_000_000;
        wall[b_index] += 5_000_000;
        charge.charge(&wall, Some(6_000_000), None, 21 * MS);
        assert_eq!(cpu_ns(a) - a0, 5_000_000);
        assert_eq!(cpu_ns(b) - b0, 4_000_000);
    }

    const MS: u64 = 1_000_000;

    /// A poll running across sysmon's looks is credited only the CPU the
    /// ended polls leave: blocked in the OS, none of the other tenant's.
    #[test]
    fn a_running_poll_is_credited_only_the_cpu_left() {
        let a = register("running-a", None);
        let b = register("running-b", None);
        let (a_index, b_index) = (usize::from(a), usize::from(b));
        let width = a_index.max(b_index) + 1;
        let mut charge = WorkerCharge::default();
        let mut ledger = vec![0u64; width];
        charge.charge(&ledger, None, None, 100 * MS);
        let (a0, b0) = (cpu_ns(a), cpu_ns(b));
        // A ran 2 ms, then B's poll started at 103 ms and blocks: the
        // period's 2 ms of CPU are A's.
        ledger[a_index] += 2 * MS;
        let blocked = RunningPoll { tick: 7, started: 103 * MS, tenant: b_index };
        charge.charge(&ledger, Some(2 * MS), Some(blocked), 110 * MS);
        assert_eq!((cpu_ns(a) - a0, cpu_ns(b) - b0), (2 * MS, 0));
        // Still blocked a whole period, using 0.1 ms.
        charge.charge(&ledger, Some(MS / 10), Some(blocked), 120 * MS);
        assert_eq!((cpu_ns(a) - a0, cpu_ns(b) - b0), (2 * MS, MS / 10));
        // It ended at 121 ms having used 0.3 ms (the poll's measured CPU),
        // and A's next poll burns 4 ms and is running.
        ledger[b_index] += 3 * MS / 10;
        let burning = RunningPoll { tick: 9, started: 121 * MS, tenant: a_index };
        charge.charge(&ledger, Some(4 * MS + MS / 5), Some(burning), 125 * MS);
        assert_eq!((cpu_ns(a) - a0, cpu_ns(b) - b0), (6 * MS, 3 * MS / 10));
        // Still running a whole period on 9 ms of CPU, then it ends at 13 ms
        // measured while nothing else runs.
        charge.charge(&ledger, Some(9 * MS), Some(burning), 135 * MS);
        assert_eq!(cpu_ns(a) - a0, 15 * MS);
        ledger[a_index] += 13 * MS;
        charge.charge(&ledger, Some(0), None, 145 * MS);
        assert_eq!((cpu_ns(a) - a0, cpu_ns(b) - b0), (15 * MS, 3 * MS / 10));
        // A poll that turns out to have used less than credited is not
        // taken back, and the tenant's next polls are charged only past it.
        let over = RunningPoll { tick: 11, started: 145 * MS, tenant: b_index };
        charge.charge(&ledger, Some(5 * MS), Some(over), 150 * MS);
        assert_eq!(cpu_ns(b) - b0, 3 * MS / 10 + 5 * MS);
        ledger[b_index] += 4 * MS;
        charge.charge(&ledger, Some(0), None, 160 * MS);
        ledger[b_index] += 2 * MS;
        charge.charge(&ledger, Some(2 * MS), None, 170 * MS);
        assert_eq!(cpu_ns(b) - b0, 3 * MS / 10 + 5 * MS + MS);
    }

    /// The accuracy gate (plan step 2), in a process of its own so its
    /// process CPU is this test's: two tenants with known CPU loads on two
    /// workers. Tenant CPU plus unattributed is within 3% of the process
    /// CPU, each tenant within 5% of the per-poll thread clock, a goroutine
    /// that suspends across the other tenants' polls is charged only its own
    /// time, and helpers started with `go`, `spawn_local` and `spawn` count
    /// for their starter's tenant. Then a tenant whose polls block the
    /// worker in the OS beside one that burns CPU: each within its own CPU.
    #[test]
    fn two_tenants_are_charged_their_own_cpu() {
        if std::env::var_os(CHILD).is_some() {
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tenant::tests::ledger_child", "--ignored", "--nocapture", "--test-threads=1"])
            .env(CHILD, "1")
            .env("GOMAXPROCS", "2")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        println!("{stdout}");
        assert!(output.status.success(), "ledger child failed:\n{stdout}\n{stderr}");
        assert!(stdout.contains("1 passed"), "ledger child did not run:\n{stdout}\n{stderr}");
    }

    const CHILD: &str = "TIDB_GORUNTIME_TENANT_LEDGER_CHILD";
    const FAIR_CHILD: &str = "TIDB_GORUNTIME_TENANT_FAIR_CHILD";

    #[test]
    fn over_share_is_by_weight_when_every_tenant_has_one() {
        let ms = 1_000_000;
        let equal = |_: usize| 0;
        // Alone, or with untagged work only: never over.
        assert!(over_share(&[(1, 900 * ms)], equal).is_empty());
        assert!(over_share(&[(0, 900 * ms), (1, 100 * ms)], equal).is_empty());
        // 70/30 of what both used: 1 is over an equal share.
        assert_eq!(over_share(&[(1, 700 * ms), (2, 300 * ms)], equal), vec![1]);
        // Even shares do not flap.
        assert!(over_share(&[(1, 510 * ms), (2, 490 * ms)], equal).is_empty());
        // RU limits 3:1: 2 is over its quarter.
        let limits = |slot: usize| if slot == 1 { 3000 } else { 1000 };
        assert_eq!(over_share(&[(1, 700 * ms), (2, 300 * ms)], limits), vec![2]);
        // A tenant without a limit makes the shares equal.
        let partial = |slot: usize| if slot == 1 { 3000 } else { 0 };
        assert_eq!(over_share(&[(1, 700 * ms), (2, 300 * ms)], partial), vec![1]);
    }

    /// The heavy-tenant rule on one worker (`GOMAXPROCS=1`, a process of
    /// its own): sessions buy no share, and a tenant at high priority does
    /// not pass another tenant's ready goroutines.
    #[test]
    fn a_heavy_tenant_goes_behind_the_others() {
        if std::env::var_os(FAIR_CHILD).is_some() || std::env::var_os(CHILD).is_some() {
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tenant::tests::fair_child", "--ignored", "--nocapture", "--test-threads=1"])
            .env(FAIR_CHILD, "1")
            .env("GOMAXPROCS", "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        println!("{stdout}");
        assert!(output.status.success(), "fair child failed:\n{stdout}\n{stderr}");
        assert!(stdout.contains("1 passed"), "fair child did not run:\n{stdout}\n{stderr}");
    }

    #[test]
    #[ignore = "run by a_heavy_tenant_goes_behind_the_others in a process of its own"]
    fn fair_child() {
        if std::env::var_os(FAIR_CHILD).is_none() {
            return;
        }
        assert_eq!(proc::gomaxprocs(), 1);
        proc::spawn(STACK, || ()).unwrap().join().unwrap();
        let cpu_loop = |until: Instant, chunk: u64| {
            move || {
                while Instant::now() < until {
                    burn(chunk);
                    proc::preempt_point();
                }
            }
        };

        // Sessions buy no share: H runs 8 CPU-bound goroutines, X and Y one
        // each, all on the one worker, for 1.5 s.
        let (h, x, y) = (register("fair-h", None), register("fair-x", None), register("fair-y", None));
        let before: Vec<u64> = [h, x, y].iter().map(|slot| cpu_ns(*slot)).collect();
        let until = Instant::now() + Duration::from_millis(1500);
        proc::spawn(STACK, move || {
            let mut all = Vec::new();
            proc::set_tenant(h);
            for _ in 0..8 {
                all.push(proc::spawn_local(STACK, cpu_loop(until, 100)).unwrap());
            }
            for slot in [x, y] {
                proc::set_tenant(slot);
                all.push(proc::spawn_local(STACK, cpu_loop(until, 100)).unwrap());
            }
            for one in all {
                one.join().unwrap();
            }
        })
        .unwrap()
        .join()
        .unwrap();
        std::thread::sleep(Duration::from_millis(60));
        let used: Vec<u64> = [h, x, y].iter().zip(&before).map(|(slot, before)| cpu_ns(*slot) - before).collect();
        let total: u64 = used.iter().sum();
        let shares: Vec<f64> = used.iter().map(|used| *used as f64 / total as f64).collect();
        println!("fair sessions: H (8 goroutines), X, Y shares {shares:.3?} of {total} ns");

        // Priority does not pass the rule: A runs 6 goroutines at high
        // priority in ~2 ms polls; B (normal) sleeps 3 ms 150 times and
        // measures how late it runs.
        let (a, b) = (register("fair-a", None), register("fair-b", None));
        let until = Instant::now() + Duration::from_millis(1500);
        let late = proc::spawn(STACK, move || {
            proc::set_tenant(a);
            let mut heavy = Vec::new();
            for _ in 0..6 {
                heavy.push(
                    proc::spawn_local(STACK, move || {
                        proc::set_priority(proc::Priority::High);
                        cpu_loop(until, 500)();
                    })
                    .unwrap(),
                );
            }
            proc::set_tenant(b);
            let reader = proc::spawn_local(STACK, move || {
                // Let A fill the worker first.
                proc::sleep(Duration::from_millis(150));
                let mut late = Vec::new();
                for _ in 0..150 {
                    let at = Instant::now();
                    proc::sleep(Duration::from_millis(3));
                    late.push(at.elapsed().saturating_sub(Duration::from_millis(3)));
                }
                late
            })
            .unwrap();
            let late = reader.join().unwrap();
            for one in heavy {
                one.join().unwrap();
            }
            late
        })
        .unwrap()
        .join()
        .unwrap();
        let mut sorted = late.clone();
        sorted.sort();
        let p50 = sorted[sorted.len() / 2];
        let p99 = sorted[sorted.len() * 99 / 100];
        println!("fair priority: B late p50 {p50:?} p99 {p99:?} max {:?}", sorted.last().unwrap());

        assert!(shares[0] < 0.5, "8 sessions bought H {:.3} of the worker", shares[0]);
        assert!(shares[1] > 0.2 && shares[2] > 0.2, "X/Y starved: {shares:.3?}");
        assert!(shares[0] > 0.05, "H starved: {shares:.3?}");
        assert!(p99 < Duration::from_millis(5), "a high-priority heavy tenant delayed B by p99 {p99:?}");
    }

    #[test]
    #[ignore = "run by two_tenants_are_charged_their_own_cpu in a process of its own"]
    fn ledger_child() {
        if std::env::var_os(CHILD).is_none() {
            return;
        }
        assert_eq!(proc::gomaxprocs(), 2);
        let a = register("tenant-a", None);
        let b = register("tenant-b", None);
        let c = register("tenant-c", None);
        let d = register("tenant-d", None);
        // Start the workers and let them settle.
        proc::spawn(STACK, || ()).unwrap().join().unwrap();
        std::thread::sleep(Duration::from_millis(50));
        let slots = [UNTAGGED, a, b, c, d];
        let before: Vec<u64> = slots.iter().map(|slot| cpu_ns(*slot)).collect();
        let reference_before: Vec<u64> = slots.iter().map(|slot| reference(*slot)).collect();
        let unattributed_before = unattributed_cpu_ns();
        let process_before = process_cpu_ns();
        let started = Instant::now();

        // Chunks of ~200 us of CPU with a yield between them, so the
        // tenants' polls interleave on a worker.
        let burner = |chunks: u32| {
            move || {
                for _ in 0..chunks {
                    burn(200);
                    proc::yield_now();
                }
            }
        };
        // Worker 0 (the connection worker): A (2 parts) beside B (1 part),
        // with A's helper started by `go`, and a sleeper of tenant C that
        // suspends across their polls.
        let first = proc::spawn_connection(STACK, move || {
            proc::set_tenant(a);
            let a_local = proc::spawn_local(STACK, burner(1500)).unwrap();
            let a_go = proc::go(STACK, burner(500)).unwrap();
            proc::set_tenant(b);
            let b_local = proc::spawn_local(STACK, burner(1000)).unwrap();
            proc::set_tenant(c);
            let sleeper = proc::spawn_local(STACK, move || {
                assert_eq!(proc::tenant(), c);
                let mut suspended = Duration::ZERO;
                for _ in 0..20 {
                    burn(100);
                    let at = Instant::now();
                    proc::sleep(Duration::from_millis(20));
                    suspended += at.elapsed();
                }
                suspended
            })
            .unwrap();
            proc::set_tenant(UNTAGGED);
            a_local.join().unwrap();
            a_go.join().unwrap();
            b_local.join().unwrap();
            sleeper.join().unwrap()
        })
        .unwrap();
        // Worker 1: D, started from a goroutine of D with `spawn`, beside
        // B's goroutine.
        let second = proc::spawn(STACK, move || {
            proc::set_tenant(d);
            let d_spawned = proc::spawn(STACK, burner(1500)).unwrap();
            proc::set_tenant(b);
            let b_local = proc::spawn_local(STACK, burner(500)).unwrap();
            d_spawned.join().unwrap();
            b_local.join().unwrap();
        })
        .unwrap();
        let suspended = first.join().unwrap();
        second.join().unwrap();
        let elapsed = started.elapsed();
        // Sysmon charges a period at its next look.
        std::thread::sleep(Duration::from_millis(60));
        let process = process_cpu_ns() - process_before;
        let charged: Vec<u64> = slots.iter().zip(&before).map(|(slot, before)| cpu_ns(*slot) - before).collect();
        let referenced: Vec<u64> =
            slots.iter().zip(&reference_before).map(|(slot, before)| reference(*slot) - before).collect();
        let unattributed = unattributed_cpu_ns() - unattributed_before;
        let tenants: u64 = charged.iter().sum();
        println!(
            "ledger: elapsed {elapsed:?} process {process} tenants {tenants} unattributed {unattributed} \
             charged {charged:?} reference {referenced:?} suspended {suspended:?}"
        );
        let ratio = |x: u64, y: u64| x as f64 / y as f64;
        let sum = ratio(tenants + unattributed, process);
        assert!((0.97..=1.03).contains(&sum), "tenants+unattributed {} vs process {process}: {sum:.4}", tenants + unattributed);
        for (index, name) in [(1, "A"), (2, "B"), (4, "D")] {
            let within = ratio(charged[index], referenced[index]);
            assert!(
                (0.95..=1.05).contains(&within),
                "tenant {name}: charged {} vs reference {}: {within:.4}",
                charged[index],
                referenced[index]
            );
        }
        // A: 2000 chunks, B: 1500, D: 1500 (~200 us each).
        assert!(charged[1] > 300_000_000 && charged[2] > 220_000_000 && charged[4] > 220_000_000, "{charged:?}");
        // C burned ~2 ms and slept ~400 ms across the others' polls.
        assert!(suspended >= Duration::from_millis(400));
        assert!(charged[3] < 10_000_000, "a sleeper was charged {} ns", charged[3]);
        assert!(
            charged[3].abs_diff(referenced[3]) < 2_000_000,
            "sleeper charged {} vs reference {}",
            charged[3],
            referenced[3]
        );
        blocked_poll_phase();
    }

    /// One worker shared by a tenant whose polls block the thread in the OS
    /// for 8 of every 10 ms and one that burns CPU for the other 2: each is
    /// charged its own CPU, not a share of the polls' wall time.
    fn blocked_poll_phase() {
        let e = register("tenant-e", None);
        let f = register("tenant-f", None);
        let slots = [e, f];
        let before: Vec<u64> = slots.iter().map(|slot| cpu_ns(*slot)).collect();
        let reference_before: Vec<u64> = slots.iter().map(|slot| reference(*slot)).collect();
        let started = Instant::now();
        let both = proc::spawn_connection(STACK, move || {
            proc::set_tenant(e);
            let blocker = proc::spawn_local(STACK, || {
                for _ in 0..40 {
                    std::thread::sleep(Duration::from_millis(8));
                    proc::yield_now();
                }
            })
            .unwrap();
            proc::set_tenant(f);
            let burner = proc::spawn_local(STACK, || {
                for _ in 0..40 {
                    burn(2000);
                    proc::yield_now();
                }
            })
            .unwrap();
            proc::set_tenant(UNTAGGED);
            blocker.join().unwrap();
            burner.join().unwrap();
        })
        .unwrap();
        both.join().unwrap();
        let elapsed = started.elapsed();
        std::thread::sleep(Duration::from_millis(60));
        let charged: Vec<u64> = slots.iter().zip(&before).map(|(slot, before)| cpu_ns(*slot) - before).collect();
        let referenced: Vec<u64> =
            slots.iter().zip(&reference_before).map(|(slot, before)| reference(*slot) - before).collect();
        println!("ledger blocked: elapsed {elapsed:?} charged [E, F] {charged:?} reference {referenced:?}");
        let within = charged[1] as f64 / referenced[1] as f64;
        assert!(
            (0.95..=1.05).contains(&within),
            "burning tenant F: charged {} vs reference {}: {within:.4}",
            charged[1],
            referenced[1]
        );
        assert!(charged[1] > 70_000_000, "{charged:?}");
        // E blocked ~320 ms in the OS on a few ms of CPU.
        assert!(elapsed >= Duration::from_millis(320));
        assert!(charged[0] < 5_000_000, "a blocked tenant was charged {} ns", charged[0]);
        assert!(
            charged[0].abs_diff(referenced[0]) < 2_000_000,
            "blocked tenant charged {} vs reference {}",
            charged[0],
            referenced[0]
        );
    }
}
