use std::sync::atomic::Ordering;

use tokio::sync::watch;

use super::{ClockPhase, ClockSnapshot, Gate};

impl Gate {
    pub(in crate::component::step) fn clock(&self) -> ClockSnapshot {
        let snapshot = self.snapshot();
        if self.gone() {
            self.changed.notify_waiters();
        }
        snapshot
    }

    fn snapshot(&self) -> ClockSnapshot {
        let (clock, ready, stopped) = match self.state.lock() {
            Ok(state) => (state.clock.clone(), state.ready, state.stopped),
            Err(error) => {
                let state = error.into_inner();
                let clock = state.clock.clone();
                drop(state);
                self.lost.store(true, Ordering::Release);
                (clock, false, true)
            }
        };
        let mut clock = (*clock).clone();
        if !matches!(clock.phase, ClockPhase::Faulted(_)) {
            if stopped || self.gone() {
                clock.phase = ClockPhase::Stopped;
            } else if ready && clock.phase == ClockPhase::Starting {
                clock.phase = ClockPhase::Ready;
            }
        }
        clock
    }

    pub(in crate::component::step) fn subscribe(&self) -> watch::Receiver<ClockSnapshot> {
        self.publish();
        self.clock_tx.subscribe()
    }

    pub(in crate::component::step) fn publish(&self) {
        // Serialize sampling with replacement but release the state lock before
        // watch notifies observers; a waker may call back into this gate.
        self.clock_tx.send_if_modified(|snapshot| {
            let latest = self.snapshot();
            if *snapshot == latest {
                false
            } else {
                *snapshot = latest;
                true
            }
        });
        if self.gone() {
            self.changed.notify_waiters();
        }
    }
}
