//! What `bag record` holds between its inputs and the disk, and how it ends.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc as std_mpsc};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use reiny::RawEnvelope;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};

/// A sample and the key it came on.
pub(super) type Item = (String, RawEnvelope);

/// One declared input, as the recorder reads it.
pub(super) trait Input: Send + 'static {
    /// The next sample; `None` once no more can come. Cancel-safe.
    fn next(&mut self) -> impl Future<Output = Option<Item>> + Send;
    /// A sample that is here already, also once [`next`](Self::next) gives no more.
    fn waiting(&mut self) -> Option<Item>;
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
    /// A deployment that is stopping kills 2 s after it asked: what is left of the drain then,
    pub(super) grace_drain: Duration,
    /// and when to give up on the file, counted from the same moment.
    pub(super) grace_end: Duration,
}

/// 256 MiB holds no fewer samples than the 256 of before, up to 1 MiB each, so it loses no more
/// than that did; an eighth of the memory of a robot with 2 GB; and at 10 MB/s lasts a disk that
/// stands still for 26 s. Each input's own buffer (256 samples) comes on top.
pub(super) const LIMITS: Limits = Limits {
    bytes: 256 << 20,
    drain: Duration::from_secs(10),
    finish: Duration::from_secs(5),
    // The complete file comes first: the rest of the 2 s is for completing it.
    grace_drain: Duration::from_secs(1),
    grace_end: Duration::from_millis(1800),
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
/// How many samples that came too late are thrown away between two looks.
const DISCARD_AT_ONCE: usize = 1024;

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

/// Move samples from one input into the queue, waiting while the queue holds `most` bytes, then
/// report what was seen and hold the input until the file is complete.
async fn feed<I: Input>(
    mut input: I,
    queue: std_mpsc::Sender<Queued>,
    room: Arc<Semaphore>,
    most: usize,
    mut stopping: watch::Receiver<bool>,
    report: oneshot::Sender<Tally>,
    mut completed: watch::Receiver<bool>,
) {
    let mut handed = 0;
    let mut at_stop: Option<(u64, u64)> = None;
    // `next` gives no more, as after a stop of the module: what is here already is still taken.
    let mut only_waiting = false;
    loop {
        if let Some((arrived, _)) = at_stop
            && handed + input.seen().1 >= arrived + PAST_THE_STOP
        {
            break;
        }
        let next = if only_waiting {
            input.waiting()
        } else {
            tokio::select! {
                biased;
                _ = stopping.changed(), if at_stop.is_none() => {
                    at_stop = Some(input.seen());
                    continue;
                }
                next = input.next() => next,
                () = tokio::time::sleep(QUIET), if at_stop.is_some() => None,
            }
        };
        let Some(item) = next else {
            if only_waiting {
                break;
            }
            only_waiting = true;
            at_stop.get_or_insert_with(|| input.seen());
            continue;
        };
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
    drop(queue);
    let (arrived, evicted) = at_stop.unwrap_or_else(|| input.seen());
    let _ = report.send(Tally {
        arrived,
        evicted,
        handed,
    });
    // The input is held until the file is complete: a released port ends the module, and the
    // owner of a deployment then gives it 2 s. What still arrives is thrown away, as a full
    // buffer could hold up the engine's thread, `@stop` with it.
    loop {
        for _ in 0..DISCARD_AT_ONCE {
            if input.waiting().is_none() {
                break;
            }
        }
        tokio::select! {
            _ = completed.changed() => break,
            () = tokio::time::sleep(TICK) => {}
        }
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
/// `hurry` says that a deployment is stopping, which leaves less time. `give_up` is called, with
/// the number written, when the disk does not take that within the limits; it is not expected to
/// return to a working recording.
pub(super) fn run<I: Input>(
    runtime: &Handle,
    inputs: Vec<I>,
    sink: &mut impl Sink,
    stop: impl Fn() -> bool + Send + 'static,
    hurry: impl Fn() -> bool + Send + 'static,
    limits: Limits,
    give_up: impl FnOnce(u64) + Send + 'static,
) -> Result<Outcome> {
    // Unbounded: the bound is in bytes, held by the samples themselves.
    let (queue, queued) = std_mpsc::channel();
    let most = limits.bytes.min(Semaphore::MAX_PERMITS);
    let room = Arc::new(Semaphore::new(most));
    let (stopping, stopped) = watch::channel(false);
    // Sent once the file is complete, and dropped on the way out by an error.
    let (complete, completed) = watch::channel(false);
    let inputs: Vec<_> = inputs
        .into_iter()
        .map(|input| {
            let (queue, room) = (queue.clone(), Arc::clone(&room));
            let (report, tally) = oneshot::channel();
            let task = runtime.spawn(feed(
                input,
                queue,
                room,
                most,
                stopped.clone(),
                report,
                completed.clone(),
            ));
            (task, tally)
        })
        .collect();
    drop(queue);

    let written = Arc::new(AtomicU64::new(0));
    let drain_until = Arc::new(Mutex::new(None::<Instant>));
    let over = Arc::new(AtomicBool::new(false));
    let _over = Over(Arc::clone(&over));
    // A thread of its own watches for the stop: this one can be stuck in a write.
    {
        let (written, drain_until) = (Arc::clone(&written), Arc::clone(&drain_until));
        std::thread::spawn(move || {
            if !wait_until(&over, || stop() || hurry()) {
                return;
            }
            let set = |at: Instant| {
                *drain_until.lock().unwrap_or_else(PoisonError::into_inner) = Some(at);
            };
            let mut until = Instant::now() + limits.drain;
            let mut end = until + limits.finish;
            set(until);
            let _ = stopping.send(true);
            let mut hurried = false;
            let late = wait_until(&over, || {
                if !hurried && hurry() {
                    hurried = true;
                    let now = Instant::now();
                    until = until.min(now + limits.grace_drain);
                    end = end.min(now + limits.grace_end);
                    set(until);
                }
                Instant::now() >= end
            });
            if late {
                give_up(written.load(Ordering::SeqCst));
            }
        });
    }

    let draining = || {
        let until = *drain_until.lock().unwrap_or_else(PoisonError::into_inner);
        until.is_none_or(|until| Instant::now() < until)
    };
    let mut taken = 0;
    while draining() {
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
    let mut tasks = Vec::new();
    for (task, tally) in inputs {
        let tally = runtime
            .block_on(tally)
            .context("an input of the recorder ended without its count")?;
        lost += tally.lost();
        handed += tally.handed;
        tasks.push(task);
    }
    sink.finish()?;
    // The inputs go now, not before.
    let _ = complete.send(true);
    for task in tasks {
        runtime.block_on(task)?;
    }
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
        /// Handed out only by [`Input::waiting`], as what is left once `next` gives no more.
        left_over: u64,
        /// Set when the input is dropped.
        released: Released,
        /// Counts the calls of [`Input::waiting`].
        looked: Arc<AtomicU64>,
    }

    #[derive(Default)]
    struct Released(Arc<AtomicBool>);

    impl Drop for Released {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl Fake {
        fn item(&self) -> Item {
            let sample = RawEnvelope {
                payload: vec![0; self.bytes],
                source: "a".into(),
                source_port: "out".into(),
                schema: None,
                timestamp: None,
            };
            ("key".into(), sample)
        }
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
            left_over: 0,
            released: Released::default(),
            looked: Arc::default(),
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
            Some(self.item())
        }

        fn waiting(&mut self) -> Option<Item> {
            self.looked.fetch_add(1, Ordering::SeqCst);
            if self.left_over == 0 {
                return None;
            }
            self.left_over -= 1;
            Some(self.item())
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
        /// An input's flag, read when the file is completed.
        watched: Arc<AtomicBool>,
        released_early: Arc<AtomicBool>,
        completing: Duration,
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
            std::thread::sleep(self.completing);
            let released = self.watched.load(Ordering::SeqCst);
            self.released_early.store(released, Ordering::SeqCst);
            self.finished.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    const ROOMY: Limits = Limits {
        bytes: 1 << 20,
        drain: Duration::from_secs(5),
        finish: Duration::from_secs(5),
        grace_drain: Duration::from_millis(100),
        grace_end: Duration::from_millis(500),
    };

    fn never() -> bool {
        false
    }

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
            never,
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
    fn what_waits_when_next_gives_no_more_is_written() {
        let source = Fake {
            closes: true,
            left_over: 5,
            unseen_by_the_reader: 5,
            ..input(3)
        };
        assert_eq!(record(vec![source], Disk::default(), ROOMY), came_to(8, 0));
    }

    /// What goes on arriving does not keep the recording open.
    #[test]
    fn what_waits_is_taken_only_up_to_the_count_at_the_stop() {
        let source = Fake {
            closes: true,
            left_over: 1_000_000,
            unseen_by_the_reader: 5,
            ..input(3)
        };
        let outcome = record(vec![source], Disk::default(), ROOMY);
        assert_eq!(outcome, came_to(8 + PAST_THE_STOP, 0));
    }

    /// A released port ends a module of a deployment, which is then killed 2 s later.
    #[test]
    fn the_inputs_are_held_until_the_file_is_complete() {
        let source = input(10);
        let released = Arc::clone(&source.released.0);
        let looked = Arc::clone(&source.looked);
        let disk = Disk {
            watched: Arc::clone(&released),
            completing: Duration::from_millis(200),
            ..Disk::default()
        };
        let early = Arc::clone(&disk.released_early);
        record(vec![source], disk, ROOMY);
        assert!(!early.load(Ordering::SeqCst), "released before the file");
        assert!(released.load(Ordering::SeqCst), "kept for good");
        // What arrives meanwhile is thrown away, so that a full buffer holds nobody up.
        assert!(looked.load(Ordering::SeqCst) > 3, "not looked at");
    }

    /// Run `source` over a slow disk, stop at 50 ms and have the deployment stop at `hurry`.
    fn hurried(hurry: Duration) -> (Outcome, Duration) {
        let disk = Disk {
            per_write: Duration::from_millis(10),
            ..Disk::default()
        };
        let runtime = Runtime::new().unwrap();
        let mut disk = disk;
        let began = Instant::now();
        let outcome = run(
            runtime.handle(),
            vec![input(1_000)],
            &mut disk,
            after(Duration::from_millis(50)),
            after(hurry),
            ROOMY,
            |_| panic!("gave up"),
        )
        .expect("recording");
        assert!(disk.finished.load(Ordering::SeqCst), "the file is complete");
        (outcome, began.elapsed())
    }

    #[test]
    fn a_deployment_that_stops_leaves_the_drain_less_time() {
        // From the start, and into a drain that is under way.
        for hurry in [Duration::from_millis(50), Duration::from_millis(400)] {
            let (outcome, took) = hurried(hurry);
            assert!(took < hurry + Duration::from_secs(1), "{took:?}");
            assert!(outcome.dropped > 0, "{outcome:?}");
            assert_eq!(outcome.written + outcome.dropped, 1_000);
        }
    }

    #[test]
    fn a_disk_that_hangs_under_a_stopping_deployment_is_given_up_in_time() {
        let (release, gate) = mpsc::channel::<()>();
        let (gave_up, told) = mpsc::channel();
        let mut disk = Disk {
            gate: Some(gate),
            ..Disk::default()
        };
        let recording = std::thread::spawn(move || {
            let runtime = Runtime::new().unwrap();
            run(
                runtime.handle(),
                vec![input(10)],
                &mut disk,
                after(Duration::from_millis(50)),
                after(Duration::from_millis(50)),
                ROOMY,
                move |written| {
                    let _ = gave_up.send(written);
                },
            )
        });
        let written = told.recv_timeout(Duration::from_secs(2));
        drop(release);
        recording.join().unwrap().expect("recording");
        assert_eq!(written, Ok(0), "given up within the grace");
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
                never,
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
        let error = run(
            runtime.handle(),
            vec![input(1)],
            &mut disk,
            never,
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
            never,
            never,
            ROOMY,
            |_| {},
        );
        assert_eq!(outcome.unwrap(), came_to(3, 0));
    }
}
