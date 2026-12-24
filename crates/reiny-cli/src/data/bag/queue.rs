//! What `bag record` holds between its inputs and the disk, and how it ends.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, mpsc as std_mpsc};
use std::time::{Duration, Instant};

use anyhow::Result;
use reiny::RawEnvelope;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

/// A sample and the key it came on.
pub(super) type Item = (String, RawEnvelope);

/// One declared input, as the recorder reads it.
pub(super) trait Input: Send + 'static {
    /// The next sample; `None` once no more can come. Cancel-safe.
    fn next(&mut self) -> impl Future<Output = Option<Item>> + Send;
    /// How many samples have arrived here, and how many of them the input's own buffer has thrown
    /// away.
    fn seen(&self) -> (u64, u64);
}

/// Where the samples go.
pub(super) trait Sink {
    /// `false` when the sample is left out on purpose (a filter).
    fn write(&mut self, key: &str, sample: RawEnvelope) -> Result<bool>;
    /// Complete the file.
    fn finish(&mut self) -> Result<()>;
}

#[derive(Clone, Copy)]
pub(super) struct Limits {
    /// Payload bytes held for a disk that has fallen behind.
    pub(super) bytes: usize,
    /// For writing what is held, once the stop is asked for.
    pub(super) drain: Duration,
    /// And for completing the file, after that.
    pub(super) finish: Duration,
}

/// 256 MiB holds no fewer samples than the 256 of before, up to 1 MiB each, so it loses no more
/// than that did; an eighth of the memory of a robot with 2 GB; and at 10 MB/s lasts a disk that
/// stands still for 26 s. Each input's own buffer (256 samples) comes on top.
pub(super) const LIMITS: Limits = Limits {
    bytes: 256 << 20,
    drain: Duration::from_secs(10),
    finish: Duration::from_secs(5),
};

/// What a recording came to.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Outcome {
    pub(super) written: u64,
    /// Samples that arrived at this recorder and are not in the file.
    pub(super) dropped: u64,
}

/// What a queued sample costs beside its payload.
const SAMPLE_OVERHEAD: usize = 256;
/// After the stop an input is done once nothing comes for this long,
const QUIET: Duration = Duration::from_millis(100);
/// or once it has handed over this many more than had arrived at the stop. Not zero, because a
/// retained value is handed over without having been counted as arrived.
const PAST_THE_STOP: u64 = 16;
/// How often the threads look up from waiting.
const TICK: Duration = Duration::from_millis(20);

/// A sample on its way to the disk, holding its share of the byte limit.
struct Queued {
    item: Item,
    _room: OwnedSemaphorePermit,
}

/// What one input saw, for the count of what was lost.
struct Tally {
    /// Arrived by the time the stop was asked for.
    arrived: u64,
    /// Thrown away by the input's buffer by then.
    evicted: u64,
    /// Taken out of the input.
    handed: u64,
}

impl Tally {
    /// Samples that arrived and never reached the queue.
    fn lost(&self) -> u64 {
        self.arrived.saturating_sub(self.handed).max(self.evicted)
    }
}

/// Move samples from one input into the queue, waiting while the queue holds `most` bytes.
async fn feed<I: Input>(
    mut input: I,
    queue: std_mpsc::Sender<Queued>,
    room: Arc<Semaphore>,
    most: usize,
    mut stopping: watch::Receiver<bool>,
) -> Tally {
    let mut handed = 0;
    let mut at_stop: Option<(u64, u64)> = None;
    loop {
        if let Some((arrived, _)) = at_stop
            && handed + input.seen().1 >= arrived + PAST_THE_STOP
        {
            break;
        }
        let next = tokio::select! {
            biased;
            _ = stopping.changed(), if at_stop.is_none() => {
                at_stop = Some(input.seen());
                continue;
            }
            next = input.next() => next,
            () = tokio::time::sleep(QUIET), if at_stop.is_some() => None,
        };
        let Some(item) = next else { break };
        handed += 1;
        // A sample larger than the whole limit takes all of it, and goes alone.
        let cost = (item.1.payload.len() + SAMPLE_OVERHEAD).min(most);
        let mut share =
            Box::pin(Arc::clone(&room).acquire_many_owned(u32::try_from(cost).unwrap_or(u32::MAX)));
        let share = loop {
            tokio::select! {
                biased;
                _ = stopping.changed(), if at_stop.is_none() => at_stop = Some(input.seen()),
                share = &mut share => break share,
            }
        };
        let Ok(share) = share else { break };
        if queue.send(Queued { item, _room: share }).is_err() {
            break; // the writer has stopped taking
        }
    }
    let (arrived, evicted) = at_stop.unwrap_or_else(|| input.seen());
    Tally {
        arrived,
        evicted,
        handed,
    }
}

/// Raises its flag when it goes, however [`run`] is left.
struct Over(Arc<AtomicBool>);

impl Drop for Over {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn wait_until(over: &AtomicBool, mut ready: impl FnMut() -> bool) -> bool {
    while !over.load(Ordering::SeqCst) {
        if ready() {
            return true;
        }
        std::thread::sleep(TICK);
    }
    false
}

/// Write what the inputs deliver into the sink until `stop` says so, then what is already here.
/// `give_up` is called, with the number written, when the disk does not take that within the
/// limits; it is not expected to return to a working recording.
pub(super) fn run<I: Input>(
    runtime: &Handle,
    inputs: Vec<I>,
    sink: &mut impl Sink,
    stop: impl Fn() -> bool + Send + 'static,
    limits: Limits,
    give_up: impl FnOnce(u64) + Send + 'static,
) -> Result<Outcome> {
    // Unbounded: the bound is in bytes, held by the samples themselves.
    let (queue, queued) = std_mpsc::channel();
    let most = limits.bytes.min(Semaphore::MAX_PERMITS);
    let room = Arc::new(Semaphore::new(most));
    let (stopping, stopped) = watch::channel(false);
    let inputs: Vec<_> = inputs
        .into_iter()
        .map(|input| {
            let (queue, room, stopped) = (queue.clone(), Arc::clone(&room), stopped.clone());
            runtime.spawn(feed(input, queue, room, most, stopped))
        })
        .collect();
    drop(queue);

    let written = Arc::new(AtomicU64::new(0));
    let drain_until = Arc::new(OnceLock::new());
    let over = Arc::new(AtomicBool::new(false));
    let _over = Over(Arc::clone(&over));
    // A thread of its own watches for the stop: this one can be stuck in a write.
    {
        let (written, drain_until) = (Arc::clone(&written), Arc::clone(&drain_until));
        std::thread::spawn(move || {
            if !wait_until(&over, stop) {
                return;
            }
            let until = Instant::now() + limits.drain;
            let _ = drain_until.set(until);
            let _ = stopping.send(true);
            let last = until + limits.finish;
            if wait_until(&over, || Instant::now() >= last) {
                give_up(written.load(Ordering::SeqCst));
            }
        });
    }

    let mut taken = 0;
    while drain_until
        .get()
        .is_none_or(|until| Instant::now() < *until)
    {
        match queued.recv_timeout(TICK) {
            Ok(Queued {
                item: (key, sample),
                _room,
            }) => {
                taken += 1;
                if sink.write(&key, sample)? {
                    written.fetch_add(1, Ordering::SeqCst);
                }
            }
            Err(std_mpsc::RecvTimeoutError::Timeout) => {}
            Err(std_mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    // What is still queued goes, and frees the room the inputs may be waiting for.
    drop(queued);
    let (mut lost, mut handed) = (0, 0);
    for input in inputs {
        let tally = runtime.block_on(input)?;
        lost += tally.lost();
        handed += tally.handed;
    }
    sink.finish()?;
    Ok(Outcome {
        written: written.load(Ordering::SeqCst),
        dropped: lost + handed - taken,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::time::Instant;

    use anyhow::bail;
    use tokio::runtime::Runtime;

    use super::*;

    /// An input with `at_hand` samples to give, then none, or with no end of them.
    struct Fake {
        given: Arc<AtomicU64>,
        at_hand: u64,
        /// What [`Input::seen`] says, beyond what is at hand.
        unseen_by_the_reader: u64,
        evicted: u64,
        /// Given without having been counted as arrived, as a retained value is.
        retained: u64,
        /// Arrivals the test adds while the recording runs.
        late: Arc<AtomicU64>,
        endless: bool,
        closes: bool,
        bytes: usize,
    }

    fn input(at_hand: u64) -> Fake {
        Fake {
            given: Arc::default(),
            at_hand,
            unseen_by_the_reader: 0,
            evicted: 0,
            retained: 0,
            late: Arc::default(),
            endless: false,
            closes: false,
            bytes: 100,
        }
    }

    impl Input for Fake {
        async fn next(&mut self) -> Option<Item> {
            if self.endless {
                tokio::time::sleep(Duration::from_millis(1)).await;
            } else if self.given.load(Ordering::SeqCst) == self.at_hand {
                if self.closes {
                    return None;
                }
                std::future::pending::<()>().await;
            }
            self.given.fetch_add(1, Ordering::SeqCst);
            let sample = RawEnvelope {
                payload: vec![0; self.bytes],
                source: "a".into(),
                source_port: "out".into(),
                schema: None,
                timestamp: None,
            };
            Some(("key".into(), sample))
        }

        fn seen(&self) -> (u64, u64) {
            if self.endless {
                return (self.given.load(Ordering::SeqCst), 0);
            }
            let arrived = self.at_hand + self.evicted + self.unseen_by_the_reader;
            let late = self.late.load(Ordering::SeqCst);
            (arrived + late - self.retained, self.evicted)
        }
    }

    /// A disk: so long per write, and stuck in the first one until `gate` lets go.
    #[derive(Default)]
    struct Disk {
        per_write: Duration,
        gate: Option<mpsc::Receiver<()>>,
        written: Arc<AtomicU64>,
        finished: Arc<AtomicBool>,
        leaves_out: bool,
        fails: bool,
    }

    impl Sink for Disk {
        fn write(&mut self, _: &str, _: RawEnvelope) -> Result<bool> {
            if let Some(gate) = self.gate.take() {
                let _ = gate.recv(); // returns once the other end is dropped
            }
            if self.fails {
                bail!("disk full");
            }
            std::thread::sleep(self.per_write);
            if self.leaves_out {
                return Ok(false);
            }
            self.written.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        }

        fn finish(&mut self) -> Result<()> {
            self.finished.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    const ROOMY: Limits = Limits {
        bytes: 1 << 20,
        drain: Duration::from_secs(5),
        finish: Duration::from_secs(5),
    };

    fn after(wait: Duration) -> impl Fn() -> bool + Send + 'static {
        let at = Instant::now() + wait;
        move || Instant::now() >= at
    }

    fn record(inputs: Vec<Fake>, mut disk: Disk, limits: Limits) -> Outcome {
        let runtime = Runtime::new().unwrap();
        let outcome = run(
            runtime.handle(),
            inputs,
            &mut disk,
            after(Duration::from_millis(50)),
            limits,
            |_| panic!("gave up"),
        )
        .expect("recording");
        assert!(disk.finished.load(Ordering::SeqCst), "the file is complete");
        outcome
    }

    fn came_to(written: u64, dropped: u64) -> Outcome {
        Outcome { written, dropped }
    }

    #[test]
    fn what_is_queued_at_the_stop_is_written() {
        let disk = Disk {
            per_write: Duration::from_millis(1),
            ..Disk::default()
        };
        assert_eq!(record(vec![input(600)], disk, ROOMY), came_to(600, 0));
    }

    /// How much the reader has taken while the disk is stuck, and what the recording came to.
    fn stalled(bytes: usize, limit: usize) -> (u64, Outcome) {
        let source = Fake {
            bytes,
            ..input(5_000)
        };
        let given = Arc::clone(&source.given);
        let (release, gate) = mpsc::channel::<()>();
        let disk = Disk {
            gate: Some(gate),
            ..Disk::default()
        };
        let limits = Limits {
            bytes: limit,
            ..ROOMY
        };
        let recording = std::thread::spawn(move || record(vec![source], disk, limits));
        std::thread::sleep(Duration::from_millis(500));
        let taken = given.load(Ordering::SeqCst);
        drop(release);
        (taken, recording.join().unwrap())
    }

    #[test]
    fn a_stalled_disk_is_absorbed_by_bytes_not_by_messages() {
        // 100 B and 256 B of bookkeeping: far more than 256 messages fit into 1 MiB.
        let (taken, outcome) = stalled(100, 1 << 20);
        assert!((2_800..3_100).contains(&taken), "took {taken}");
        assert_eq!(outcome, came_to(5_000, 0));
    }

    #[test]
    fn the_queue_stays_within_its_bytes() {
        let (taken, outcome) = stalled(1024, 64 << 10);
        assert!((45..=54).contains(&taken), "took {taken}");
        assert_eq!(outcome, came_to(5_000, 0));
    }

    #[test]
    fn a_sample_larger_than_the_limit_is_still_written() {
        let source = Fake {
            bytes: 4096,
            ..input(3)
        };
        let limits = Limits {
            bytes: 1024,
            ..ROOMY
        };
        assert_eq!(record(vec![source], Disk::default(), limits), came_to(3, 0));
    }

    #[test]
    fn what_an_input_threw_away_is_counted() {
        let first = Fake {
            evicted: 5,
            ..input(10)
        };
        let second = Fake {
            evicted: 2,
            ..input(10)
        };
        assert_eq!(
            record(vec![first, second], Disk::default(), ROOMY),
            came_to(20, 7)
        );
    }

    #[test]
    fn what_arrived_and_was_never_handed_over_is_counted() {
        let source = Fake {
            unseen_by_the_reader: 2,
            ..input(10)
        };
        assert_eq!(record(vec![source], Disk::default(), ROOMY), came_to(10, 2));
    }

    #[test]
    fn what_a_filter_leaves_out_is_not_lost() {
        let disk = Disk {
            leaves_out: true,
            ..Disk::default()
        };
        assert_eq!(record(vec![input(10)], disk, ROOMY), came_to(0, 0));
    }

    /// Record `source` over a disk that is stuck until well after the stop, with room for two
    /// samples, so that the input still holds nearly everything when the stop is asked for.
    fn stopped_while_stuck(source: Fake, then: impl FnOnce()) -> Outcome {
        let (release, gate) = mpsc::channel::<()>();
        let disk = Disk {
            gate: Some(gate),
            ..Disk::default()
        };
        let limits = Limits {
            bytes: 2 * (source.bytes + SAMPLE_OVERHEAD),
            ..ROOMY
        };
        let recording = std::thread::spawn(move || record(vec![source], disk, limits));
        std::thread::sleep(Duration::from_millis(300));
        then();
        drop(release);
        recording.join().unwrap()
    }

    /// A retained value is handed over without having been counted as arrived: it neither cuts
    /// the drain short nor hides a loss.
    #[test]
    fn a_retained_value_does_not_count_against_the_rest() {
        let source = Fake {
            retained: 1,
            ..input(10)
        };
        assert_eq!(stopped_while_stuck(source, || {}), came_to(10, 0));
        let source = Fake {
            retained: 1,
            evicted: 5,
            ..input(10)
        };
        assert_eq!(stopped_while_stuck(source, || {}), came_to(10, 5));
    }

    /// The stop is what was asked for, not when the input got round to it.
    #[test]
    fn arrivals_after_a_stop_are_not_counted_while_the_input_waits_for_room() {
        let source = input(10);
        let late = Arc::clone(&source.late);
        let outcome = stopped_while_stuck(source, move || late.store(1_000, Ordering::SeqCst));
        assert_eq!(outcome, came_to(10, 0));
    }

    #[test]
    fn what_arrives_after_the_stop_is_not_counted() {
        let source = Fake {
            endless: true,
            ..input(0)
        };
        let began = Instant::now();
        let outcome = record(vec![source], Disk::default(), ROOMY);
        assert_eq!(outcome.dropped, 0);
        assert!(outcome.written > 0);
        assert!(began.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn a_slow_disk_gets_the_drain_time_and_the_rest_is_counted() {
        let disk = Disk {
            per_write: Duration::from_millis(10),
            ..Disk::default()
        };
        let limits = Limits {
            drain: Duration::from_millis(200),
            ..ROOMY
        };
        let began = Instant::now();
        let outcome = record(vec![input(1_000)], disk, limits);
        assert!(began.elapsed() < Duration::from_secs(3));
        assert!(outcome.dropped > 0, "{outcome:?}");
        assert_eq!(outcome.written + outcome.dropped, 1_000);
    }

    /// What is queued when the drain time is over has to make room, or an input that waits for it
    /// never ends.
    #[test]
    fn an_input_waiting_for_room_does_not_outlast_the_drain_time() {
        let disk = Disk {
            per_write: Duration::from_millis(10),
            ..Disk::default()
        };
        let limits = Limits {
            bytes: 4 * (100 + SAMPLE_OVERHEAD),
            drain: Duration::from_millis(100),
            ..ROOMY
        };
        let (done, ended) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = done.send(record(vec![input(1_000)], disk, limits));
        });
        let outcome = ended
            .recv_timeout(Duration::from_secs(3))
            .expect("the recording ends");
        assert!(outcome.dropped > 0, "{outcome:?}");
        assert_eq!(outcome.written + outcome.dropped, 1_000);
    }

    #[test]
    fn a_disk_that_hangs_does_not_keep_the_stop_from_working() {
        let (release, gate) = mpsc::channel::<()>();
        let (gave_up, told) = mpsc::channel();
        let mut disk = Disk {
            gate: Some(gate),
            ..Disk::default()
        };
        let limits = Limits {
            drain: Duration::from_millis(100),
            finish: Duration::from_millis(100),
            ..ROOMY
        };
        let recording = std::thread::spawn(move || {
            let runtime = Runtime::new().unwrap();
            let stop = after(Duration::from_millis(50));
            run(
                runtime.handle(),
                vec![input(10)],
                &mut disk,
                stop,
                limits,
                move |written| {
                    let _ = gave_up.send(written);
                },
            )
        });
        let written = told.recv_timeout(Duration::from_secs(3));
        drop(release);
        recording.join().unwrap().expect("recording");
        assert_eq!(written, Ok(0), "the recorder gives up on the disk");
    }

    #[test]
    fn a_write_error_ends_the_recording() {
        let runtime = Runtime::new().unwrap();
        let mut disk = Disk {
            fails: true,
            ..Disk::default()
        };
        let never = || false;
        let error = run(
            runtime.handle(),
            vec![input(1)],
            &mut disk,
            never,
            ROOMY,
            |_| {},
        );
        assert_eq!(error.unwrap_err().to_string(), "disk full");
    }

    #[test]
    fn inputs_that_close_end_the_recording() {
        let source = Fake {
            closes: true,
            ..input(3)
        };
        let runtime = Runtime::new().unwrap();
        let mut disk = Disk::default();
        let outcome = run(
            runtime.handle(),
            vec![source],
            &mut disk,
            || false,
            ROOMY,
            |_| {},
        );
        assert_eq!(outcome.unwrap(), came_to(3, 0));
    }
}
