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

//! Not in Go: the CPU of helper jobs on OS threads, charged to the tenant
//! that started them (multi-tenant plan step 2).
//!
//! An executor's helper work (Go's goroutines that this port runs on OS
//! threads: [`crate::goroutine::go`], lane threads, the exec pool, scoped
//! threads) runs outside the scheduler. [`run_as`] charges a job's thread
//! CPU to the tenant of whoever started it, by delta: the thread's CPU clock
//! is read when the job starts (the tag is set) and when it ends (cleared),
//! and sysmon charges a running job what it used since the last charge every
//! period ([`charge_running`]), so a long job is seen while it runs. A
//! cached thread that runs tenant X's job and then Y's charges each its own
//! delta. The job's thread also works for the tenant while the job runs
//! ([`crate::proc::set_tenant`]), so what it starts inherits it.

// Leaf locks shared by helper OS threads and sysmon (never goroutines),
// as the tenant ledger's.
#![allow(clippy::disallowed_types)]

use std::sync::{Arc, Mutex, PoisonError};

use crate::proc::ThreadCpu;
use crate::tenant::{self, TenantSlot};

/// A helper thread's charge state, shared with sysmon.
struct HelperThread {
    cpu: ThreadCpu,
    state: Mutex<Charge>,
}

#[derive(Clone, Copy)]
struct Charge {
    /// The running job's tenant, `None` between jobs.
    tenant: Option<TenantSlot>,
    /// The thread's CPU clock when the job was last charged.
    charged_at: u64,
}

/// Every helper thread that ran a job and is still alive.
static HELPERS: Mutex<Vec<Arc<HelperThread>>> = Mutex::new(Vec::new());

/// Drops the thread's entry when the thread ends.
struct Registered(Arc<HelperThread>);

impl Drop for Registered {
    fn drop(&mut self) {
        let mut helpers = HELPERS.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(at) = helpers.iter().position(|helper| Arc::ptr_eq(helper, &self.0)) {
            helpers.swap_remove(at);
        }
    }
}

thread_local! {
    static THIS: Registered = {
        let helper = Arc::new(HelperThread {
            cpu: ThreadCpu::current(),
            state: Mutex::new(Charge { tenant: None, charged_at: 0 }),
        });
        HELPERS.lock().unwrap_or_else(PoisonError::into_inner).push(Arc::clone(&helper));
        Registered(helper)
    };
}

/// Charges `used` nanoseconds of helper CPU to `slot`.
fn charge(slot: TenantSlot, used: u64) {
    if used != 0 {
        tenant::add_helper_cpu(slot, used);
    }
}

/// Ends the job's charge when the job returns or unwinds, and resumes the
/// charge of the job it ran inside, if any.
struct Job {
    previous: TenantSlot,
    outer: Option<TenantSlot>,
}

impl Drop for Job {
    fn drop(&mut self) {
        crate::cpu_audit::switch(self.outer);
        let _ = THIS.try_with(|this| {
            let helper = &this.0;
            let now = helper.cpu.nanos();
            let mut state = helper.state.lock().unwrap_or_else(PoisonError::into_inner);
            if let (Some(slot), Some(now)) = (state.tenant, now) {
                charge(slot, now.saturating_sub(state.charged_at));
            }
            state.tenant = self.outer.filter(|_| now.is_some());
            state.charged_at = now.unwrap_or(0);
        });
        crate::proc::set_tenant(self.previous);
    }
}

/// Runs helper job `job` on this OS thread for tenant `slot` (the tenant of
/// whoever started it): its CPU is charged to `slot`, and the thread works
/// for `slot` while it runs. Not for goroutines, whose polls the ledger
/// already charges.
pub(crate) fn run_as<T>(slot: TenantSlot, job: impl FnOnce() -> T) -> T {
    if crate::proc::is_goroutine() {
        return job();
    }
    let previous = crate::proc::tenant();
    // A job inside another on this thread (a charged task polled by a
    // helper job's `block_on`): the outer one is charged up to here, and
    // again from where the inner one ends.
    let outer = THIS
        .try_with(|this| {
            let helper = &this.0;
            let now = helper.cpu.nanos();
            let mut state = helper.state.lock().unwrap_or_else(PoisonError::into_inner);
            let outer = state.tenant;
            if let (Some(outer), Some(now)) = (outer, now) {
                charge(outer, now.saturating_sub(state.charged_at));
            }
            state.tenant = now.map(|_| slot);
            state.charged_at = now.unwrap_or(0);
            outer
        })
        .ok()
        .flatten();
    crate::proc::set_tenant(slot);
    crate::cpu_audit::switch(Some(slot));
    let _job = Job { previous, outer };
    job()
}

/// A future whose polls on OS threads (a tokio runtime's workers) are
/// charged to the tenant of whoever created it, as [`run_as`] charges a
/// helper job: Go's goroutines that this port runs as tasks of a shared
/// runtime (the coprocessor workers).
pub struct Charged<F> {
    tenant: TenantSlot,
    inner: F,
}

impl<F: std::future::Future> std::future::Future for Charged<F> {
    type Output = F::Output;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<F::Output> {
        // SAFETY: `inner` is structurally pinned: never moved out of `self`.
        #[allow(unsafe_code)]
        let this = unsafe { self.get_unchecked_mut() };
        let tenant = this.tenant;
        // SAFETY: as above.
        #[allow(unsafe_code)]
        let inner = unsafe { std::pin::Pin::new_unchecked(&mut this.inner) };
        run_as(tenant, || inner.poll(cx))
    }
}

/// Wraps `future` so its polls are charged to the caller's tenant
/// ([`crate::proc::tenant`]).
pub fn charged<F: std::future::Future>(future: F) -> Charged<F> {
    Charged { tenant: crate::proc::tenant(), inner: future }
}

/// Sysmon: charges each running helper job the CPU it used since its last
/// charge.
pub(crate) fn charge_running() {
    let helpers: Vec<Arc<HelperThread>> = HELPERS.lock().unwrap_or_else(PoisonError::into_inner).clone();
    for helper in helpers {
        let mut state = helper.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(slot) = state.tenant else { continue };
        let Some(now) = helper.cpu.nanos() else { continue };
        if now > state.charged_at {
            charge(slot, now - state.charged_at);
            state.charged_at = now;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use crate::tenant;

    fn burn(cpu: Duration) {
        let clock = crate::proc::ThreadCpu::current();
        let from = clock.nanos().unwrap();
        let mut x = 0u64;
        while clock.nanos().unwrap() - from < u64::try_from(cpu.as_nanos()).unwrap() {
            for i in 0..10_000u64 {
                x = std::hint::black_box(x.wrapping_mul(31).wrapping_add(i));
            }
        }
    }

    fn ms(ns: u64) -> f64 {
        ns as f64 / 1e6
    }

    /// Tenant X's job and then tenant Y's on the same cached goroutine
    /// thread: each is charged its own job's CPU, by delta.
    #[test]
    fn a_reused_helper_thread_charges_each_job_to_its_tenant() {
        let (x, y) = (tenant::register("helper-cpu-x", None), tenant::register("helper-cpu-y", None));
        let start = |slot, cpu| {
            let _scope = crate::proc::enter_tenant(slot);
            crate::goroutine::go(move || {
                burn(cpu);
                std::thread::current().id()
            })
            .unwrap()
        };
        let first = start(x, Duration::from_millis(40)).join().unwrap();
        // The thread that ran X's job is idle in the cache again; the next
        // job takes the most recently idle one.
        let mut second = start(y, Duration::from_millis(80)).join().unwrap();
        for _ in 0..20 {
            if second == first {
                break;
            }
            // Another test took the cached thread; try again.
            second = start(y, Duration::from_millis(80)).join().unwrap();
        }
        let (charged_x, charged_y) = (tenant::helper_cpu_ns(x), tenant::helper_cpu_ns(y));
        let jobs_y = (charged_y as f64 / 80e6).round().max(1.0);
        println!("helper reuse: same thread {} x {:.1} ms y {:.1} ms ({jobs_y} jobs)", second == first, ms(charged_x), ms(charged_y));
        assert!((38e6..=50e6).contains(&(charged_x as f64)), "X charged {:.1} ms for a 40 ms job", ms(charged_x));
        assert!((charged_y as f64 / jobs_y - 80e6).abs() < 10e6, "Y charged {:.1} ms for {jobs_y} 80 ms jobs", ms(charged_y));
        // The ledger's tenant CPU includes it.
        assert!(tenant::cpu_ns(x) >= charged_x);
    }

    /// A charged task polled inside a helper job on the same thread (a
    /// `block_on` in the job): each tenant gets its own part.
    #[test]
    fn a_job_inside_another_charges_each_its_part() {
        let (outer, inner) = (tenant::register("helper-cpu-outer", None), tenant::register("helper-cpu-inner", None));
        let job = {
            let _scope = crate::proc::enter_tenant(outer);
            crate::goroutine::go(move || {
                burn(Duration::from_millis(30));
                let task = {
                    let _scope = crate::proc::enter_tenant(inner);
                    super::charged(async { burn(Duration::from_millis(50)) })
                };
                futures_lite_block_on(task);
                burn(Duration::from_millis(20));
            })
            .unwrap()
        };
        job.join().unwrap();
        let (o, i) = (tenant::helper_cpu_ns(outer), tenant::helper_cpu_ns(inner));
        println!("helper nested: outer {:.1} ms inner {:.1} ms", ms(o), ms(i));
        assert!((48e6..=60e6).contains(&(o as f64)), "outer charged {:.1} ms for 30 + 20 ms", ms(o));
        assert!((48e6..=58e6).contains(&(i as f64)), "inner charged {:.1} ms for 50 ms", ms(i));
    }

    /// Polls `future` to completion on this thread.
    fn futures_lite_block_on<F: std::future::Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        loop {
            if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut cx) {
                return value;
            }
        }
    }

    /// A long helper job is charged while it runs, by sysmon's period, not
    /// only when it ends.
    #[test]
    fn a_long_helper_job_is_charged_as_it_runs() {
        // Sysmon starts with the workers.
        crate::proc::spawn(256 * 1024, || ()).unwrap().join().unwrap();
        let z = tenant::register("helper-cpu-long", None);
        let job = {
            let _scope = crate::proc::enter_tenant(z);
            crate::goroutine::go(|| burn(Duration::from_millis(400))).unwrap()
        };
        let started = Instant::now();
        let mut seen = Vec::new();
        while started.elapsed() < Duration::from_millis(300) {
            std::thread::sleep(Duration::from_millis(50));
            seen.push(tenant::helper_cpu_ns(z));
        }
        job.join().unwrap();
        let total = tenant::helper_cpu_ns(z);
        println!("helper long: charged while running {:?} ms, total {:.1} ms", seen.iter().map(|ns| ms(*ns).round()).collect::<Vec<_>>(), ms(total));
        assert!(seen[seen.len() - 1] >= 100_000_000, "charged only {:.1} ms after 300 ms of a running job", ms(seen[seen.len() - 1]));
        assert!(seen.windows(2).all(|pair| pair[0] <= pair[1]));
        assert!((390e6..=430e6).contains(&(total as f64)), "charged {:.1} ms for a 400 ms job", ms(total));
    }
}
