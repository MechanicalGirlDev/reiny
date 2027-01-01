//! Waiting for several things at once: queues of samples and guard conditions.
//!
//! A wait hangs its bell on everything it waits for, looks, and sleeps until the bell rings.
//! Whoever brings a sample rings, and never waits for a reader.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What one wait sleeps on.
#[derive(Default)]
pub(crate) struct Bell {
    rung: Mutex<bool>,
    changed: Condvar,
}

impl Bell {
    fn ring(&self) {
        *lock(&self.rung) = true;
        self.changed.notify_all();
    }

    /// Sleep until the bell rings or `deadline` has passed; `None` waits for ever.
    fn sleep(&self, deadline: Option<Instant>) {
        let mut rung = lock(&self.rung);
        while !*rung {
            rung = match deadline {
                None => self
                    .changed
                    .wait(rung)
                    .unwrap_or_else(PoisonError::into_inner),
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return;
                    }
                    self.changed
                        .wait_timeout(rung, left)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
            };
        }
        *rung = false;
    }
}

/// Something a wait set can wait for.
pub(crate) trait Waitable: Send + Sync {
    /// Whether there is something to do. A guard condition is used up by this.
    fn take_ready(&self) -> bool;
    fn bells(&self) -> MutexGuard<'_, Vec<Arc<Bell>>>;
}

fn ring(waitable: &impl Waitable) {
    for bell in waitable.bells().iter() {
        bell.ring();
    }
}

/// Wait until one of `all` is ready or `timeout` has passed, and say which are.
pub(crate) fn wait(all: &[Arc<dyn Waitable>], timeout: Option<Duration>) -> Vec<bool> {
    let bell = Arc::new(Bell::default());
    // A time beyond what the clock can hold is for ever.
    let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
    for one in all {
        one.bells().push(Arc::clone(&bell));
    }
    let ready = loop {
        // Before the look: what comes after it is found in the next round.
        let late = deadline.is_some_and(|deadline| Instant::now() >= deadline);
        let ready: Vec<_> = all.iter().map(|one| one.take_ready()).collect();
        if late || ready.contains(&true) {
            break ready;
        }
        bell.sleep(deadline);
    };
    for one in all {
        one.bells().retain(|other| !Arc::ptr_eq(other, &bell));
    }
    ready
}

/// The state of a guard condition.
#[derive(Default)]
pub(crate) struct Guard {
    triggered: Mutex<bool>,
    bells: Mutex<Vec<Arc<Bell>>>,
}

impl Guard {
    pub(crate) fn trigger(&self) {
        *lock(&self.triggered) = true;
        ring(self);
    }
}

impl Waitable for Guard {
    fn take_ready(&self) -> bool {
        std::mem::take(&mut *lock(&self.triggered))
    }

    fn bells(&self) -> MutexGuard<'_, Vec<Arc<Bell>>> {
        lock(&self.bells)
    }
}

/// A bounded queue. Full, it drops its oldest entry and counts it.
pub(crate) struct Queue<T> {
    entries: Mutex<VecDeque<T>>,
    depth: usize,
    dropped: std::sync::atomic::AtomicU64,
    bells: Mutex<Vec<Arc<Bell>>>,
}

impl<T: Send> Queue<T> {
    pub(crate) fn new(depth: usize) -> Self {
        Self {
            entries: Mutex::default(),
            depth: depth.max(1),
            dropped: 0.into(),
            bells: Mutex::default(),
        }
    }

    /// Runs on the thread the engine receives on.
    pub(crate) fn push(&self, entry: T) {
        let mut entries = lock(&self.entries);
        let oldest = (entries.len() >= self.depth).then(|| entries.pop_front());
        entries.push_back(entry);
        drop(entries);
        if oldest.is_some() {
            self.dropped
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        ring(self);
    }

    pub(crate) fn pop(&self) -> Option<T> {
        lock(&self.entries).pop_front()
    }

    pub(crate) fn depth(&self) -> usize {
        self.depth
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl<T: Send> Waitable for Queue<T> {
    fn take_ready(&self) -> bool {
        !lock(&self.entries).is_empty()
    }

    fn bells(&self) -> MutexGuard<'_, Vec<Arc<Bell>>> {
        lock(&self.bells)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONG: Option<Duration> = Some(Duration::from_secs(20));

    #[test]
    fn a_full_queue_drops_its_oldest_and_counts() {
        let queue = Queue::new(2);
        for entry in 0..5 {
            queue.push(entry);
        }
        assert_eq!(queue.dropped(), 3);
        assert_eq!(
            [queue.pop(), queue.pop(), queue.pop()],
            [Some(3), Some(4), None]
        );
        assert_eq!(Queue::<u8>::new(0).depth(), 1);
    }

    #[test]
    fn what_is_there_before_the_wait_is_found_at_once() {
        let queue = Arc::new(Queue::new(2));
        queue.push(1);
        let guard = Arc::new(Guard::default());
        let all: [Arc<dyn Waitable>; 2] = [queue.clone(), guard.clone()];
        assert_eq!(wait(&all, LONG), [true, false]);
        // A sample stays until it is taken; a trigger counts once.
        guard.trigger();
        guard.trigger();
        assert_eq!(wait(&all, LONG), [true, true]);
        assert_eq!(wait(&all, LONG), [true, false]);
        queue.pop();
        assert_eq!(wait(&all, Some(Duration::ZERO)), [false, false]);
    }

    #[test]
    fn a_wait_ends_at_its_timeout_and_not_before() {
        let guard: Arc<dyn Waitable> = Arc::new(Guard::default());
        let start = Instant::now();
        assert_eq!(wait(&[guard], Some(Duration::from_millis(50))), [false]);
        assert!(start.elapsed() >= Duration::from_millis(50));
    }

    #[test]
    fn a_sample_and_a_trigger_wake_a_sleeping_wait() {
        for timeout in [LONG, None, Some(Duration::MAX)] {
            let queue = Arc::new(Queue::new(1));
            let guard = Arc::new(Guard::default());
            for sample in [true, false] {
                let all: [Arc<dyn Waitable>; 2] = [queue.clone(), guard.clone()];
                let waiting = std::thread::spawn(move || wait(&all, timeout));
                while guard.bells().is_empty() {
                    std::thread::yield_now();
                }
                if sample {
                    queue.push(1);
                } else {
                    guard.trigger();
                }
                assert_eq!(waiting.join().ok(), Some(vec![sample, !sample]));
                queue.pop();
            }
            assert!(guard.bells().is_empty(), "a wait takes its bell away");
        }
    }

    /// Nothing is lost between the look and the sleep.
    #[test]
    fn every_trigger_of_a_ping_pong_arrives() {
        let (there, back) = (Arc::new(Guard::default()), Arc::new(Guard::default()));
        let other = {
            let (there, back) = (Arc::clone(&there), Arc::clone(&back));
            std::thread::spawn(move || {
                let there: Arc<dyn Waitable> = there;
                (0..20_000).all(|_| {
                    let woken = wait(std::slice::from_ref(&there), LONG)[0];
                    back.trigger();
                    woken
                })
            })
        };
        let waited: Arc<dyn Waitable> = back;
        for _ in 0..20_000 {
            there.trigger();
            assert!(wait(std::slice::from_ref(&waited), LONG)[0]);
        }
        assert_eq!(other.join().ok(), Some(true));
    }

    #[test]
    fn two_waits_on_one_guard_are_both_rung_and_one_gets_it() {
        let guard = Arc::new(Guard::default());
        let waits: Vec<_> = (0..2)
            .map(|_| {
                let guard: Arc<dyn Waitable> = guard.clone();
                std::thread::spawn(move || wait(&[guard], Some(Duration::from_millis(500)))[0])
            })
            .collect();
        while guard.bells().len() < 2 {
            std::thread::yield_now();
        }
        guard.trigger();
        let got = waits.into_iter().filter_map(|wait| wait.join().ok());
        assert_eq!(got.filter(|got| *got).count(), 1);
    }
}
