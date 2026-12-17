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

//! Deterministic simulation testing (DST) of a remote wake as a worker goes to sleep.
//!
//! A reply can be ready while the worker still thinks it has nothing to run.
//! In a busy server, unrelated traffic could wake the worker and hide a missed
//! notification. Here we choose when the reply arrives and check for the wake
//! **before** we let anything else make progress.
//!
//! # What we control
//!
//! `step()` polls one worker turn. It drains incoming work and runs at most one
//! coroutine. `deliver` sends from another thread and joins it before we proceed.
//! This exercises the real cross-thread wake queue, coroutine and parking hooks
//! in a repeatable order. A channel stands in for each external event, including
//! a deadline. No network, clock or OS sleep decides which event comes first.
//!
//! # Walk through DuringPoll, Reply, None
//!
//! 1. The coroutine polls its inputs. They register its waker and return
//!    `Pending`. Before the coroutine yields, the sender delivers the reply.
//! 2. The sender queues a wake for the coroutine and sets `Parking::pending`.
//!    The worker still looks awake, so the sender skips waking the runtime.
//!    The coroutine yields and becomes idle. The wake is still in the queue.
//! 3. `before_park` marks the worker parked, then checks `pending`. It must
//!    tell the runtime to poll the worker again. `Root` counts that request.
//!    A count of zero here means the worker could sleep with work waiting.
//! 4. The next turn drains the wake and resumes the coroutine on its owner
//!    thread. It returns the reply exactly once. A stale wake after completion
//!    must leave the coroutine done and the queues empty.
//!
//! `BeforePark` moves delivery just after the coroutine yields. The same
//! pending check must catch it. In `Parked`, delivery comes after the hook,
//! so the sender itself must wake the runtime.
//!
//! # Replay a failure
//!
//! From `rust/`, run
//! `cargo test --locked -p tidb-goruntime --lib dst_remote_completion_around_park -- --nocapture`.
//! The test enumerates 27 schedules in a fixed order. Each boundary gets three
//! first events and three follow-ups (none or either remaining event). A second
//! event arrives before the next turn and must share the first wake.
//!
//! The panic prints the arguments, e.g. `replay DuringPoll, Reply, None`.
//! To isolate it locally, replace the entire test function body with
//! `replay(Boundary::DuringPoll, Event::Reply, None);` and rerun the command.
//! Run only one case per thread because the worker state is thread-local.
//!
//! This checks wake delivery for one coroutine on one worker. The fixture's
//! biased select picks reply, then cancel, then deadline if multiple inputs
//! are ready. This tie-break rule applies only to the test.
//! The joins also leave true CPU races and memory ordering to concurrent tests.

use super::*;
use std::future::poll_fn;
use std::rc::Rc;
use tokio::sync::oneshot;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Boundary {
    DuringPoll,
    BeforePark,
    Parked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Reply,
    Cancel,
    Deadline,
}

#[derive(Default)]
struct Root(AtomicUsize);

impl Wake for Root {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

// Joining here fixes the order relative to the owner. A real remote waker
// exercises the worker's cross-thread queue even in the DuringPoll case.
fn deliver(tx: oneshot::Sender<()>) {
    std::thread::spawn(move || tx.send(()).unwrap()).join().unwrap();
}

fn replay(at: Boundary, first: Event, second: Option<Event>) {
    let sched = LocalSched::default();
    let parking = Arc::new(Parking::default());
    let thread = WorkerThread {
        cpu: ThreadCpu::current(),
        parking: parking.clone(),
    };
    assert!(sched.shared.thread.set(thread).is_ok());
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    WORKER.with(|worker| {
        assert!(
            worker
                .set(Local {
                    handle: runtime.handle().clone(),
                    shared: sched.shared.clone()
                })
                .is_ok()
        );
    });

    // Sending on the deadline channel advances logical time to expiry. If two inputs are
    // ready on the same turn the test future gives the reply precedence,
    // then cancellation. This policy belongs to the fixture.
    let (reply, mut response) = oneshot::channel();
    let (cancel, mut cancelled) = oneshot::channel();
    let (deadline, mut expired) = oneshot::channel();
    let mut senders = [Some(reply), Some(cancel), Some(deadline)];
    let tx = senders[first as usize].take().unwrap();
    let (mut inside, outside) = if at == Boundary::DuringPoll {
        (Some(tx), None)
    } else {
        (None, Some(tx))
    };
    let result = Rc::new(Cell::new(None));
    let done = result.clone();
    let owner = std::thread::current().id();
    let job = move || {
        let mut wait = std::pin::pin!(async {
            tokio::select! {
                biased;
                _ = &mut response => Event::Reply,
                _ = &mut cancelled => Event::Cancel,
                _ = &mut expired => Event::Deadline,
            }
        });
        let event = block_on(poll_fn(|cx| {
            let polled = wait.as_mut().poll(cx);
            if let Some(tx) = inside.take() {
                assert!(polled.is_pending());
                deliver(tx);
            }
            polled
        }));
        assert_eq!(std::thread::current().id(), owner);
        assert_eq!(done.replace(Some(event)), None);
    };
    let g = G::new(
        task(job, 256 * 1024, Location::caller()).unwrap(),
        Priority::Normal as u8,
        &sched,
    );
    sched.push(g.clone());
    let turn = poll_fn(|_| {
        sched.drain_inject();
        if let Some(next) = sched.pick() {
            assert!(Arc::ptr_eq(&next, &g));
            assert_eq!(next.state(), G_QUEUED);
            RUNNING.with(|current| run_g(&sched, next, current));
        }
        Poll::<()>::Pending
    });
    let root = Arc::new(Root::default());
    let waker = Waker::from(root.clone());
    let mut worker = Parked {
        future: Box::pin(turn),
        parking: parking.clone(),
        waker: Waker::from(parking.clone()),
        published: None,
    };
    let mut step = || {
        assert!(
            Pin::new(&mut worker)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        )
    };
    step();
    assert_eq!(g.state(), G_IDLE);
    if at == Boundary::Parked {
        parking.before_park();
    }
    if let Some(tx) = outside {
        deliver(tx);
    }
    if at != Boundary::Parked {
        assert_eq!(root.0.load(Ordering::Relaxed), 0);
        parking.before_park();
    }
    // Check before any competing event can rescue a lost wake.
    assert_eq!(root.0.load(Ordering::Relaxed), 1, "lost wake at {at:?} for {first:?}");
    if let Some(other) = second {
        deliver(senders[other as usize].take().unwrap());
    }
    assert_eq!(root.0.load(Ordering::Relaxed), 1);
    parking.after_unpark();
    step();
    let winner = second
        .filter(|other| (*other as usize) < first as usize)
        .unwrap_or(first);
    assert_eq!(result.get(), Some(winner));
    assert_eq!(g.state(), G_DONE);
    assert!(sched.pick().is_none());
    assert!(!g.notified.load(Ordering::Acquire));

    // A cancelled operation may still own a copy of the old waker.
    for late in senders.into_iter().flatten() {
        assert!(late.send(()).is_err());
    }
    let stale = Waker::from(g.clone());
    std::thread::spawn(move || stale.wake()).join().unwrap();
    step();
    assert_eq!(g.state(), G_DONE);
    assert!(!sched.shared.has_injected());
    assert!(sched.pick().is_none());
}

#[test]
fn dst_remote_completion_around_park() {
    use Event::{Cancel, Deadline, Reply};
    for at in [Boundary::DuringPoll, Boundary::BeforePark, Boundary::Parked] {
        for first in [Reply, Cancel, Deadline] {
            for second in [None, Some(Reply), Some(Cancel), Some(Deadline)] {
                if second != Some(first) {
                    // Fresh worker-local state for every schedule.
                    std::thread::spawn(move || replay(at, first, second))
                        .join()
                        .unwrap_or_else(|_| panic!("replay {at:?}, {first:?}, {second:?}"));
                }
            }
        }
    }
}
