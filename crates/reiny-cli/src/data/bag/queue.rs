//! What `bag record` holds between its inputs and the disk, and how it ends.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc as std_mpsc};
use std::time::{Duration, Instant};

use anyhow::Result;
use reiny::RawEnvelope;
use tokio::runtime::Handle;
use tokio::sync::watch;

use super::now_unix_nanos;

/// A sample and the key it came on.
pub(super) type Item = (String, RawEnvelope);

/// One declared input of the recording. What arrives at it goes into the [`Intake`] it was made
/// with.
pub(super) trait Input: Send + 'static {
    /// Bring what does not arrive by itself, until no more can come. Cancel-safe.
    fn follow(&mut self) -> impl Future<Output = ()> + Send;
}

/// Where the samples go.
pub(super) trait Sink {
    /// Write a sample that arrived at `arrived` (unix ns). `false` when it is left out on purpose
    /// (a filter).
    fn write(&mut self, key: &str, sample: RawEnvelope, arrived: u64) -> Result<bool>;
    /// Complete the file.
    fn finish(&mut self) -> Result<()>;
}

#[derive(Clone, Copy)]
pub(super) struct Limits {
    /// For writing what is held, once the stop is asked for.
    pub(super) drain: Duration,
    /// And for completing the file, after that.
    pub(super) finish: Duration,
    /// A deployment that is stopping kills 2 s after it asked: what is left of the drain then,
    pub(super) grace_drain: Duration,
    /// and when to give up on the file, counted from the same moment.
    pub(super) grace_end: Duration,
}

/// What is held for a disk that has fallen behind, all inputs together and nothing beside it: an
/// eighth of the memory of a robot with 2 GB, and at 10 MB/s a disk may stand still for 26 s.
pub(super) const QUEUE_BYTES: usize = 256 << 20;

pub(super) const LIMITS: Limits = Limits {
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

/// What a queued sample costs beside its bytes and names.
const SAMPLE_OVERHEAD: usize = 256;
/// How often the threads look up from waiting.
const TICK: Duration = Duration::from_millis(20);

/// A sample on its way to the disk.
struct Queued {
    item: Item,
    arrived: u64,
    /// Its share of the byte limit.
    cost: usize,
}

struct Gate {
    samples: std_mpsc::Sender<Queued>,
    /// Bytes held: queued, or being written.
    held: usize,
    most: usize,
    /// Arrived before the close and will not be written.
    lost: u64,
    closed: bool,
}

/// Where the inputs put what arrives. It never waits for the disk: [`Intake::offer`] is called on
/// the thread the engine receives on, which `@stop` arrives on. The lock is held to count and to
/// queue, never while anything is written.
#[derive(Clone)]
pub(super) struct Intake(Arc<Mutex<Gate>>);

impl Intake {
    /// Take a sample that has arrived, or count it as lost: `None` for one that cannot be
    /// written, and any that finds the queue full. After the close nothing is looked at.
    pub(super) fn offer(&self, item: Option<Item>) {
        let arrived = now_unix_nanos();
        let cost = item.as_ref().map_or(0, cost);
        let mut gate = self.gate();
        if gate.closed {
            return;
        }
        match item {
            // One larger than the whole limit is taken when nothing else is held.
            Some(item) if gate.held == 0 || cost <= gate.most.saturating_sub(gate.held) => {
                gate.held += cost;
                // The writer is gone only once the recording is over.
                let _ = gate.samples.send(Queued {
                    item,
                    arrived,
                    cost,
                });
            }
            _ => gate.lost += 1,
        }
    }

    fn close(&self) {
        self.gate().closed = true;
    }

    fn gate(&self) -> MutexGuard<'_, Gate> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a queued sample takes of the limit.
fn cost(item: &Item) -> usize {
    let (key, sample) = item;
    SAMPLE_OVERHEAD
        + key.len()
        + sample.source.len()
        + sample.source_port.len()
        + sample.payload.len()
}

/// The queue between the inputs and the disk: [`Queue::intake`] for the one side, [`run`] for the
/// other.
pub(super) struct Queue {
    pub(super) intake: Intake,
    samples: std_mpsc::Receiver<Queued>,
}

impl Queue {
    /// A queue that holds at most `bytes`.
    pub(super) fn new(bytes: usize) -> Self {
        // Unbounded: the bound is in bytes.
        let (samples, queued) = std_mpsc::channel();
        let gate = Gate {
            samples,
            held: 0,
            most: bytes,
            lost: 0,
            closed: false,
        };
        Self {
            intake: Intake(Arc::new(Mutex::new(gate))),
            samples: queued,
        }
    }
}

/// Keep `input` until the file is complete: a released port ends the module, and the owner of a
/// deployment then gives it 2 s. The last one to have no more to come closes the queue.
async fn hold<I: Input>(
    mut input: I,
    following: Arc<AtomicUsize>,
    intake: Intake,
    mut completed: watch::Receiver<bool>,
) {
    tokio::select! {
        () = input.follow() => {
            if following.fetch_sub(1, Ordering::SeqCst) == 1 {
                intake.close();
            }
        }
        _ = completed.changed() => return,
    }
    let _ = completed.changed().await;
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

/// Write what arrives in the queue into the sink until `stop` says so, then what is already
/// queued. `hurry` says that a deployment is stopping, which leaves less time. `give_up` is
/// called, with the number written, when the disk does not take that within the limits; it is not
/// expected to return to a working recording.
#[allow(clippy::too_many_arguments)]
pub(super) fn run<I: Input>(
    runtime: &Handle,
    queue: Queue,
    inputs: Vec<I>,
    sink: &mut impl Sink,
    stop: impl Fn() -> bool + Send + 'static,
    hurry: impl Fn() -> bool + Send + 'static,
    limits: Limits,
    give_up: impl FnOnce(u64) + Send + 'static,
) -> Result<Outcome> {
    let Queue { intake, samples } = queue;
    // Sent once the file is complete, and dropped on the way out by an error.
    let (complete, completed) = watch::channel(false);
    let following = Arc::new(AtomicUsize::new(inputs.len()));
    let tasks: Vec<_> = inputs
        .into_iter()
        .map(|input| {
            runtime.spawn(hold(
                input,
                Arc::clone(&following),
                intake.clone(),
                completed.clone(),
            ))
        })
        .collect();

    let written = Arc::new(AtomicU64::new(0));
    let drain_until = Arc::new(Mutex::new(None::<Instant>));
    let over = Arc::new(AtomicBool::new(false));
    let _over = Over(Arc::clone(&over));
    // Set by whichever comes first: the completed file, or giving up on it.
    let settled = Arc::new(AtomicBool::new(false));
    // A thread of its own watches for the stop: this one can be stuck in a write.
    {
        let (written, drain_until) = (Arc::clone(&written), Arc::clone(&drain_until));
        let intake = intake.clone();
        let settled = Arc::clone(&settled);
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
            intake.close();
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
            if late && !settled.swap(true, Ordering::SeqCst) {
                give_up(written.load(Ordering::SeqCst));
            }
        });
    }

    let draining = || {
        let until = *drain_until.lock().unwrap_or_else(PoisonError::into_inner);
        until.is_none_or(|until| Instant::now() < until)
    };
    while draining() {
        // Read before the take: nothing is queued after the close, so empty then is the end.
        let closed = intake.gate().closed;
        match samples.recv_timeout(TICK) {
            Ok(Queued {
                item: (key, sample),
                arrived,
                cost,
            }) => {
                if sink.write(&key, sample, arrived)? {
                    written.fetch_add(1, Ordering::SeqCst);
                }
                intake.gate().held -= cost;
            }
            Err(std_mpsc::RecvTimeoutError::Timeout) if closed => break,
            Err(std_mpsc::RecvTimeoutError::Timeout) => {}
            Err(std_mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    intake.close();
    // What the drain time left is lost, and counted with what found no room.
    let left = samples.try_iter().count();
    let dropped = intake.gate().lost + u64::try_from(left)?;
    sink.finish()?;
    settled.store(true, Ordering::SeqCst);
    // The inputs go now, not before.
    let _ = complete.send(true);
    for task in tasks {
        runtime.block_on(task)?;
    }
    Ok(Outcome {
        written: written.load(Ordering::SeqCst),
        dropped,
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
    use tokio::sync::oneshot;

    use super::*;

    /// An input that has more to bring until `done`, or for good.
    #[derive(Default)]
    struct Fake {
        done: Option<oneshot::Receiver<()>>,
        /// Set when the input is dropped.
        released: Released,
    }

    #[derive(Default)]
    struct Released(Arc<AtomicBool>);

    impl Drop for Released {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl Input for Fake {
        async fn follow(&mut self) {
            match self.done.take() {
                Some(done) => {
                    let _ = done.await;
                }
                None => std::future::pending().await,
            }
        }
    }

    /// A sample of `bytes` that says it is number `n`.
    fn item(n: u64, bytes: usize) -> Item {
        let sample = RawEnvelope {
            payload: vec![0; bytes],
            source: "a".into(),
            source_port: "out".into(),
            schema: None,
            timestamp: None,
        };
        (format!("{n:08}"), sample)
    }

    /// A queue of `bytes` with samples `0..count` of `size` bytes in it.
    fn filled(bytes: usize, count: u64, size: usize) -> Queue {
        let queue = Queue::new(bytes);
        for n in 0..count {
            queue.intake.offer(Some(item(n, size)));
        }
        queue
    }

    /// A disk: so long per write, and stuck in the first one until `gate` lets go.
    #[derive(Default)]
    struct Disk {
        per_write: Duration,
        gate: Option<mpsc::Receiver<()>>,
        written: Arc<AtomicU64>,
        keys: Vec<u64>,
        finished: Arc<AtomicBool>,
        leaves_out: bool,
        fails: bool,
        /// An input's flag, read when the file is completed.
        watched: Arc<AtomicBool>,
        released_early: Arc<AtomicBool>,
        completing: Duration,
    }

    impl Sink for Disk {
        fn write(&mut self, key: &str, _: RawEnvelope, arrived: u64) -> Result<bool> {
            if let Some(gate) = self.gate.take() {
                let _ = gate.recv(); // returns once the other end is dropped
            }
            if self.fails {
                bail!("disk full");
            }
            assert!(arrived > 0);
            std::thread::sleep(self.per_write);
            if self.leaves_out {
                return Ok(false);
            }
            self.keys.push(key.parse().unwrap());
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
        drain: Duration::from_secs(5),
        finish: Duration::from_secs(5),
        grace_drain: Duration::from_millis(100),
        grace_end: Duration::from_millis(500),
    };
    const ROOM: usize = 1 << 20;

    fn never() -> bool {
        false
    }

    fn after(wait: Duration) -> impl Fn() -> bool + Send + 'static {
        let at = Instant::now() + wait;
        move || Instant::now() >= at
    }

    fn record(queue: Queue, disk: &mut Disk, limits: Limits) -> Outcome {
        let runtime = Runtime::new().unwrap();
        let outcome = run(
            runtime.handle(),
            queue,
            vec![Fake::default()],
            disk,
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
    fn what_is_queued_at_the_stop_is_written_in_its_order() {
        let mut disk = Disk {
            per_write: Duration::from_millis(1),
            ..Disk::default()
        };
        let outcome = record(filled(ROOM, 600, 100), &mut disk, ROOMY);
        assert_eq!(outcome, came_to(600, 0));
        assert_eq!(disk.keys, (0..600).collect::<Vec<_>>());
    }

    /// Offer `count` samples of `size` bytes, while the disk is stuck, to a queue with room for
    /// `room` of them, and give what the recording came to.
    fn stalled(room: usize, count: u64, size: usize) -> Outcome {
        let queue = Queue::new(room * cost(&item(0, size)));
        let intake = queue.intake.clone();
        let (release, gate) = mpsc::channel::<()>();
        let mut disk = Disk {
            gate: Some(gate),
            ..Disk::default()
        };
        let recording = std::thread::spawn(move || {
            let outcome = record(queue, &mut disk, ROOMY);
            (outcome, disk.keys)
        });
        let began = Instant::now();
        for n in 0..count {
            intake.offer(Some(item(n, size)));
        }
        let took = began.elapsed();
        assert!(took < Duration::from_secs(2), "offering waited: {took:?}");
        drop(release);
        let (outcome, keys) = recording.join().unwrap();
        // What was kept is what came first.
        assert_eq!(keys, (0..outcome.written).collect::<Vec<_>>());
        outcome
    }

    #[test]
    fn a_full_queue_takes_no_more_and_counts_each_one() {
        assert_eq!(stalled(10, 1_000, 100), came_to(10, 990));
    }

    #[test]
    fn empty_samples_fill_the_queue_too() {
        assert_eq!(stalled(100, 1_000, 0), came_to(100, 900));
    }

    #[test]
    fn a_sample_larger_than_the_limit_is_still_written() {
        let queue = filled(1024, 3, 4096);
        assert_eq!(record(queue, &mut Disk::default(), ROOMY), came_to(1, 2));
    }

    #[test]
    fn what_is_written_makes_room_again() {
        let queue = Queue::new(cost(&item(0, 100)));
        let intake = queue.intake.clone();
        let mut disk = Disk::default();
        let written = Arc::clone(&disk.written);
        let offers = std::thread::spawn(move || {
            for n in 0..3 {
                intake.offer(Some(item(n, 100)));
                let deadline = Instant::now() + Duration::from_secs(2);
                while written.load(Ordering::SeqCst) <= n && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
                // The room is given back right after the write.
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        let runtime = Runtime::new().unwrap();
        let outcome = run(
            runtime.handle(),
            queue,
            vec![Fake::default()],
            &mut disk,
            after(Duration::from_millis(500)),
            never,
            ROOMY,
            |_| panic!("gave up"),
        );
        offers.join().unwrap();
        assert_eq!(outcome.unwrap(), came_to(3, 0));
    }

    #[test]
    fn what_arrived_and_cannot_be_written_is_counted() {
        let queue = filled(ROOM, 10, 100);
        queue.intake.offer(None);
        queue.intake.offer(None);
        assert_eq!(record(queue, &mut Disk::default(), ROOMY), came_to(10, 2));
    }

    #[test]
    fn what_a_filter_leaves_out_is_not_lost() {
        let mut disk = Disk {
            leaves_out: true,
            ..Disk::default()
        };
        assert_eq!(
            record(filled(ROOM, 10, 100), &mut disk, ROOMY),
            came_to(0, 0)
        );
    }

    #[test]
    fn what_arrives_after_the_stop_is_not_counted() {
        let queue = Queue::new(ROOM);
        let intake = queue.intake.clone();
        let over = Arc::new(AtomicBool::new(false));
        let sending = Arc::clone(&over);
        let sender = std::thread::spawn(move || {
            while !sending.load(Ordering::SeqCst) {
                intake.offer(Some(item(0, 100)));
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        let began = Instant::now();
        let outcome = record(queue, &mut Disk::default(), ROOMY);
        over.store(true, Ordering::SeqCst);
        sender.join().unwrap();
        assert_eq!(outcome.dropped, 0);
        assert!(outcome.written > 0);
        assert!(began.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn a_slow_disk_gets_the_drain_time_and_the_rest_is_counted() {
        let mut disk = Disk {
            per_write: Duration::from_millis(10),
            ..Disk::default()
        };
        let limits = Limits {
            drain: Duration::from_millis(200),
            ..ROOMY
        };
        let began = Instant::now();
        let outcome = record(filled(ROOM, 1_000, 100), &mut disk, limits);
        assert!(began.elapsed() < Duration::from_secs(3));
        assert!(outcome.dropped > 0, "{outcome:?}");
        assert_eq!(outcome.written + outcome.dropped, 1_000);
    }

    /// A released port ends a module of a deployment, which is then killed 2 s later.
    #[test]
    fn the_inputs_are_held_until_the_file_is_complete() {
        let input = Fake::default();
        let released = Arc::clone(&input.released.0);
        let mut disk = Disk {
            watched: Arc::clone(&released),
            completing: Duration::from_millis(200),
            ..Disk::default()
        };
        let early = Arc::clone(&disk.released_early);
        let runtime = Runtime::new().unwrap();
        run(
            runtime.handle(),
            filled(ROOM, 10, 100),
            vec![input],
            &mut disk,
            after(Duration::from_millis(50)),
            never,
            ROOMY,
            |_| panic!("gave up"),
        )
        .expect("recording");
        assert!(!early.load(Ordering::SeqCst), "released before the file");
        assert!(released.load(Ordering::SeqCst), "kept for good");
    }

    /// Run a slow disk, stop at 50 ms and have the deployment stop at `hurry`.
    fn hurried(hurry: Duration) -> (Outcome, Duration) {
        let mut disk = Disk {
            per_write: Duration::from_millis(10),
            ..Disk::default()
        };
        let runtime = Runtime::new().unwrap();
        let began = Instant::now();
        let outcome = run(
            runtime.handle(),
            filled(ROOM, 1_000, 100),
            vec![Fake::default()],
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

    /// Record onto a disk that hangs and give what `give_up` was told within `wait`.
    fn hanging(
        hurry: impl Fn() -> bool + Send + 'static,
        limits: Limits,
        wait: Duration,
    ) -> Result<u64, mpsc::RecvTimeoutError> {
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
                filled(ROOM, 10, 100),
                vec![Fake::default()],
                &mut disk,
                after(Duration::from_millis(50)),
                hurry,
                limits,
                move |written| {
                    let _ = gave_up.send(written);
                },
            )
        });
        let written = told.recv_timeout(wait);
        drop(release);
        recording.join().unwrap().expect("recording");
        written
    }

    #[test]
    fn a_disk_that_hangs_under_a_stopping_deployment_is_given_up_in_time() {
        let hurry = after(Duration::from_millis(50));
        let written = hanging(hurry, ROOMY, Duration::from_secs(2));
        assert_eq!(written, Ok(0), "given up within the grace");
    }

    #[test]
    fn a_disk_that_hangs_does_not_keep_the_stop_from_working() {
        let limits = Limits {
            drain: Duration::from_millis(100),
            finish: Duration::from_millis(100),
            ..ROOMY
        };
        let written = hanging(never, limits, Duration::from_secs(3));
        assert_eq!(written, Ok(0), "the recorder gives up on the disk");
    }

    /// The file is complete in time; only letting the inputs go takes longer.
    #[test]
    fn a_complete_file_is_not_given_up() {
        struct SlowToGo;
        impl Drop for SlowToGo {
            fn drop(&mut self) {
                std::thread::sleep(Duration::from_millis(800));
            }
        }
        impl Input for SlowToGo {
            async fn follow(&mut self) {
                std::future::pending::<()>().await;
            }
        }
        let (gave_up, told) = mpsc::channel();
        let runtime = Runtime::new().unwrap();
        let outcome = run(
            runtime.handle(),
            filled(ROOM, 3, 100),
            vec![SlowToGo],
            &mut Disk::default(),
            after(Duration::from_millis(50)),
            after(Duration::from_millis(50)),
            ROOMY,
            move |written| {
                let _ = gave_up.send(written);
            },
        );
        assert_eq!(outcome.unwrap(), came_to(3, 0));
        assert!(told.try_recv().is_err(), "given up on a complete file");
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
            filled(ROOM, 1, 100),
            vec![Fake::default()],
            &mut disk,
            never,
            never,
            ROOMY,
            |_| {},
        );
        assert_eq!(error.unwrap_err().to_string(), "disk full");
    }

    #[test]
    fn inputs_with_no_more_to_come_end_the_recording() {
        let (done, ended) = oneshot::channel();
        let input = Fake {
            done: Some(ended),
            ..Fake::default()
        };
        let queue = filled(ROOM, 3, 100);
        drop(done);
        let runtime = Runtime::new().unwrap();
        let outcome = run(
            runtime.handle(),
            queue,
            vec![input],
            &mut Disk::default(),
            never,
            never,
            ROOMY,
            |_| {},
        );
        assert_eq!(outcome.unwrap(), came_to(3, 0));
    }
}
