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

//! Replay a blocked send racing cancellation and timeout. The data and
//! cancel cases share one waiter. Run the channel events before Timeout
//! just after both cases queue, while neither lock is held. The zero
//! timeout lets the real select loop decide whether a channel already
//! won. Run the remaining events after the caller gets its result.
//!
//! No sleep or scheduler luck is needed. The threaded select test still
//! covers simultaneous execution on different cores.

use super::*;
use std::cell::Cell;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Receive,
    Disconnect,
    Cancel,
    CloseCancel,
    Timeout,
}

use Event::*;

struct Script {
    events: std::array::IntoIter<Event, 3>,
    receiver: Option<Receiver<u8>>,
    cancel: Option<Sender<()>>,
    received: Vec<u8>,
}

impl Script {
    fn advance(&mut self) {
        for event in &mut self.events {
            match event {
                Receive => self.received.extend(self.receiver.as_ref().unwrap().try_iter()),
                Disconnect => drop(self.receiver.take().unwrap()),
                Cancel => self.cancel.as_ref().unwrap().try_send(()).unwrap(),
                CloseCancel => drop(self.cancel.take().unwrap()),
                Timeout => break,
            }
        }
    }
}

thread_local! {
    static SCRIPT: Cell<Option<Script>> = const { Cell::new(None) };
}

pub(super) fn after_enqueue() {
    if let Some(mut script) = SCRIPT.take() {
        script.advance();
        SCRIPT.set(Some(script));
    }
}

fn replay(capacity: usize, order: [Event; 3]) {
    let context = format!("capacity {capacity}, order {order:?}");
    let (tx, rx) = bounded(capacity);
    if capacity == 1 {
        tx.try_send(1).unwrap();
    }
    let (cancel, cancelled) = bounded(1);
    SCRIPT.set(Some(Script {
        events: order.into_iter(),
        receiver: Some(rx),
        cancel: Some(cancel),
        received: Vec::new(),
    }));
    let result = tx.send_unless_timeout(2, &cancelled, Duration::ZERO);
    let mut script = SCRIPT.take().unwrap();
    assert!(!script.events.as_slice().contains(&Timeout), "{context}: never queued");
    let expected = match order[0] {
        Receive => Ok(()),
        Disconnect => Err(SendUnlessError::Disconnected(2)),
        Cancel | CloseCancel => Err(SendUnlessError::Cancelled(2)),
        Timeout => Err(SendUnlessError::Timeout(2)),
    };
    assert_eq!(result, expected, "{context}");

    // Check before a late event can remove a stale entry itself.
    tx.chan
        .with_locked(|s, _| assert!(s.sendq.first.is_none() && s.sendq.rest.is_empty(), "{context}"));
    let Flavor::Chan(chan) = &cancelled.flavor else {
        unreachable!()
    };
    chan.with_locked(|s, _| assert!(s.recvq.first.is_none() && s.recvq.rest.is_empty(), "{context}"));

    script.advance();
    if order.contains(&Receive) {
        let mut values = Vec::new();
        if capacity == 1 {
            values.push(1);
        }
        if order[0] == Receive {
            values.push(2);
        }
        assert_eq!(script.received, values, "{context}");
    }
    // An explicit cancellation that lost must still be available.
    let pending = match order.iter().position(|e| *e == Cancel) {
        None => Err(TryRecvError::Disconnected),
        Some(0) => Err(TryRecvError::Empty),
        Some(_) => Ok(()),
    };
    assert_eq!(cancelled.try_recv(), pending, "{context}");
}

/// 2 capacities × 2 ways to end each channel operation × 6 orders.
#[test]
fn dst_queued_send_cancel_timeout() {
    for capacity in [0, 1] {
        for data in [Receive, Disconnect] {
            for cancel in [Cancel, CloseCancel] {
                for [a, b] in [[data, cancel], [cancel, data]] {
                    for order in [[a, b, Timeout], [a, Timeout, b], [Timeout, a, b]] {
                        replay(capacity, order);
                    }
                }
            }
        }
    }
}
