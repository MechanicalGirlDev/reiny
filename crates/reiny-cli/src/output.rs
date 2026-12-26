//! What the CLI prints, all of it written on threads of its own.
//!
//! An output that is there and takes nothing, such as a full pipe that nobody reads or a disk that
//! does not answer, must not hold a signal, a stop or the owner's loop. So a line is handed over
//! and not waited for: past [`CAPACITY`] it is dropped, a later line says how many were, and the
//! end waits a moment for the rest. A result of a command and an event are waited for until a
//! signal comes. `println!` and `eprintln!` wait without end, and panic on a closed output.

use std::collections::VecDeque;
use std::io::{self, ErrorKind, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{RecvTimeoutError, SyncSender, sync_channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};

/// Bytes that may wait to be written.
const CAPACITY: usize = 4 << 20;
/// How long a line is still waited for after a signal, and how long the end of a process waits.
const PATIENCE: Duration = Duration::from_millis(500);
/// The part of it that is kept for the last error, when not everything gets out.
const FOR_THE_LAST: Duration = Duration::from_millis(100);

/// This process is a deployment owner.
static OWNER: AtomicBool = AtomicBool::new(false);
/// A signal has come: from here on nothing is waited for without end.
static INTERRUPTED: AtomicBool = AtomicBool::new(false);
/// How long this process waits for its outputs as it ends, in ms.
static AT_THE_END: AtomicU64 = AtomicU64::new(500);

/// A line for standard output that may be lost.
macro_rules! out {
    () => {
        crate::output::line(crate::output::Stream::Out, format_args!(""))
    };
    ($($arg:tt)*) => {
        crate::output::line(crate::output::Stream::Out, format_args!($($arg)*))
    };
}

/// A line of the result of a command: a reader that has gone leaves the command as it is, and
/// any other failure to write is its failure.
macro_rules! result {
    () => {
        crate::output::follow(format_args!(""))?
    };
    ($($arg:tt)*) => {
        crate::output::follow(format_args!($($arg)*))?
    };
}

/// A line for standard error that may be lost.
macro_rules! err {
    ($($arg:tt)*) => {
        crate::output::line(crate::output::Stream::Err, format_args!($($arg)*))
    };
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Stream {
    Out,
    Err,
}

pub(crate) fn line(to: Stream, line: std::fmt::Arguments<'_>) {
    queue(to).hand_over(to, format!("{line}\n").into_bytes(), false);
}

/// The error a command ends with: it goes out even where the lines before it do not. An owner
/// marks it in its log, so that the `apply` that started the owner can find it there.
pub(crate) fn last(line: &str) {
    let mark = if OWNER.load(Ordering::SeqCst) {
        "Error: "
    } else {
        ""
    };
    queue(Stream::Err).hand_over(Stream::Err, format!("{mark}{line}\n").into_bytes(), true);
}

/// Write `bytes` to standard output and wait until they are there. `Ok(false)` once a signal has
/// come and they are still not taken.
pub(crate) fn deliver(bytes: Vec<u8>) -> io::Result<bool> {
    queue(Stream::Out).deliver(Stream::Out, bytes, &INTERRUPTED)
}

/// Print `text` as part of what a command was run for. `false` once nobody reads standard output
/// any more, or a signal ends the wait for it, which ends a command that goes on printing,
/// quietly, as in `reiny topic echo | head`.
pub(crate) fn follow(text: std::fmt::Arguments<'_>) -> Result<bool> {
    match deliver(format!("{text}\n").into_bytes()) {
        Ok(taken) => Ok(taken),
        Err(error) if error.kind() == ErrorKind::BrokenPipe => Ok(false),
        Err(error) => Err(error).context("writing to standard output"),
    }
}

/// Call this where a signal arrives, before anything that may wait for an output.
pub(crate) fn interrupt() {
    INTERRUPTED.store(true, Ordering::SeqCst);
}

/// This process is a deployment owner, whose log is all that is left of it: wait longer for it.
///
/// The threads that write it start here, and an owner without them does not start: it would
/// write on its loop, where a disk that does not answer holds every stop and fault handling.
pub(crate) fn owner_log() -> io::Result<()> {
    OWNER.store(true, Ordering::SeqCst);
    AT_THE_END.store(1000, Ordering::SeqCst);
    have_threads(&[queue(Stream::Out), queue(Stream::Err)])
}

/// Whether each of `queues` has the thread that writes it.
fn have_threads(queues: &[&Queue]) -> io::Result<()> {
    match queues.iter().find_map(|queue| queue.refused.get()) {
        Some(why) => Err(io::Error::new(why.kind(), why.to_string())),
        None => Ok(()),
    }
}

/// Wait for the lines handed over, but not for an output that does not take them.
pub(crate) fn finish() {
    let patience = Duration::from_millis(AT_THE_END.load(Ordering::SeqCst));
    let deadline = Instant::now() + patience;
    if let Some([out, err]) = QUEUES.get() {
        finish_all(&[out, err], deadline, FOR_THE_LAST);
    }
}

/// Every queue has until `deadline` for all of it, side by side; then the last error alone has
/// what is left.
fn finish_all(queues: &[&Queue], deadline: Instant, for_the_last: Duration) {
    let early = deadline.checked_sub(for_the_last).unwrap_or(deadline);
    for queue in queues {
        drop(queue.wait_until_written(queue.state(), early));
    }
    let lost: u64 = queues.iter().map(|queue| queue.keep_the_last()).sum();
    // Before the last error, on standard error, which is the last of the queues.
    if lost > 0
        && let Some(errors) = queues.last()
    {
        errors.tell_first(lost);
    }
    for queue in queues {
        drop(queue.wait_until_written(queue.state(), deadline));
    }
}

/// The writer of the log of `tracing`.
pub(crate) struct Log;

impl Write for Log {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        queue(Stream::Err).hand_over(Stream::Err, line.to_vec(), false);
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

static QUEUES: OnceLock<[Arc<Queue>; 2]> = OnceLock::new();

/// One queue for both streams where they end in one place, so that their order stays; else one
/// each, so that the one nobody reads does not hold the other.
fn queue(stream: Stream) -> &'static Queue {
    let queues = QUEUES.get_or_init(|| {
        let start = || Queue::start(CAPACITY, write_to);
        let out = start();
        let err = if one_place() {
            Arc::clone(&out)
        } else {
            start()
        };
        [out, err]
    });
    &queues[usize::from(stream == Stream::Err)]
}

#[cfg(unix)]
fn one_place() -> bool {
    use std::os::fd::{AsFd, BorrowedFd};
    use std::os::unix::fs::MetadataExt as _;

    let place = |fd: BorrowedFd<'_>| {
        let file = std::fs::File::from(fd.try_clone_to_owned()?);
        file.metadata().map(|it| (it.dev(), it.ino()))
    };
    match (place(io::stdout().as_fd()), place(io::stderr().as_fd())) {
        (Ok(out), Ok(err)) => out == err,
        _ => true,
    }
}

#[cfg(not(unix))]
fn one_place() -> bool {
    true
}

/// The standard handles, not copies of them: a Windows console needs their conversion.
fn write_to(stream: Stream, bytes: &[u8]) -> io::Result<()> {
    match stream {
        Stream::Out => {
            let mut out = io::stdout().lock();
            out.write_all(bytes).and_then(|()| out.flush())
        }
        Stream::Err => io::stderr().write_all(bytes),
    }
}

fn lines(bytes: &[u8]) -> u64 {
    let ends = bytes.split_inclusive(|byte| *byte == b'\n').count();
    u64::try_from(ends.max(1)).unwrap_or(u64::MAX)
}

fn lost_note(lost: u64) -> String {
    format!("WARN reiny: {lost} log lines were lost: the log did not take them\n")
}

fn write_through(sink: &Mutex<Writes>, to: Stream, bytes: &[u8]) -> io::Result<()> {
    (sink.lock().unwrap_or_else(PoisonError::into_inner))(to, bytes)
}

struct Entry {
    stream: Stream,
    bytes: Vec<u8>,
    /// Told what became of it, by whoever waits.
    done: Option<SyncSender<io::Result<()>>>,
    last: bool,
}

#[derive(Default)]
struct State {
    waiting: VecDeque<Entry>,
    bytes: usize,
    writing: bool,
    /// Lines that are lost and not yet told.
    lost: u64,
    /// A wait was given up and nothing has been written since.
    stuck: bool,
}

type Writes = Box<dyn FnMut(Stream, &[u8]) -> io::Result<()> + Send>;

struct Queue {
    /// Set where the thread of this queue did not start: whoever has a line writes it.
    direct: OnceLock<Arc<Mutex<Writes>>>,
    /// Why it did not.
    refused: OnceLock<io::Error>,
    state: Mutex<State>,
    changed: Condvar,
    capacity: usize,
}

impl Queue {
    fn start(
        capacity: usize,
        sink: impl FnMut(Stream, &[u8]) -> io::Result<()> + Send + 'static,
    ) -> Arc<Self> {
        Self::start_on(capacity, sink, |work| {
            std::thread::Builder::new()
                .name("reiny-output".into())
                .spawn(work)
                .map(drop)
        })
    }

    fn start_on(
        capacity: usize,
        sink: impl FnMut(Stream, &[u8]) -> io::Result<()> + Send + 'static,
        spawn: impl FnOnce(Box<dyn FnOnce() + Send>) -> io::Result<()>,
    ) -> Arc<Self> {
        let queue = Arc::new(Self {
            direct: OnceLock::new(),
            refused: OnceLock::new(),
            state: Mutex::default(),
            changed: Condvar::new(),
            capacity,
        });
        let writer = Arc::clone(&queue);
        let sink: Arc<Mutex<Writes>> = Arc::new(Mutex::new(Box::new(sink)));
        let threads = Arc::clone(&sink);
        let started = spawn(Box::new(move || {
            writer.write_all(|to, bytes| write_through(&threads, to, bytes));
        }));
        if let Err(why) = started {
            // As before there was a thread: an output that takes nothing then holds the caller.
            drop(queue.direct.set(sink));
            drop(queue.refused.set(why));
        }
        queue
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, state: &mut State, entry: Entry) {
        state.bytes += entry.bytes.len();
        state.waiting.push_back(entry);
        self.changed.notify_all();
    }

    fn hand_over(&self, stream: Stream, bytes: Vec<u8>, last: bool) {
        if let Some(sink) = self.direct.get() {
            // As a line of the queue, this one may be lost, and is counted then.
            let failed = write_through(sink, stream, &bytes).is_err();
            let failed = if failed { lines(&bytes) } else { 0 };
            let missing = std::mem::take(&mut self.state().lost) + failed;
            let note = || lost_note(missing);
            if missing > 0 && write_through(sink, Stream::Err, note().as_bytes()).is_err() {
                self.state().lost += missing;
            }
            return;
        }
        let mut state = self.state();
        // One line longer than the capacity still goes out when nothing else waits.
        if !last && state.bytes > 0 && state.bytes + bytes.len() > self.capacity {
            state.lost += lines(&bytes);
            return;
        }
        let done = None;
        self.push(
            &mut state,
            Entry {
                stream,
                bytes,
                done,
                last,
            },
        );
    }

    fn deliver(
        &self,
        stream: Stream,
        bytes: Vec<u8>,
        interrupted: &AtomicBool,
    ) -> io::Result<bool> {
        if let Some(sink) = self.direct.get() {
            return write_through(sink, stream, &bytes).map(|()| true);
        }
        let (done, written) = sync_channel(1);
        let (done, last) = (Some(done), false);
        self.push(
            &mut self.state(),
            Entry {
                stream,
                bytes,
                done,
                last,
            },
        );
        let mut give_up = None;
        loop {
            match written.recv_timeout(Duration::from_millis(20)) {
                Ok(result) => return result.map(|()| true),
                // A signal dropped the entry from a queue that was not taken.
                Err(RecvTimeoutError::Disconnected) => return Ok(false),
                Err(RecvTimeoutError::Timeout) if interrupted.load(Ordering::SeqCst) => {
                    let now = Instant::now();
                    let patience = if self.state().stuck {
                        Duration::ZERO
                    } else {
                        PATIENCE
                    };
                    if now >= *give_up.get_or_insert(now + patience) {
                        self.state().stuck = true;
                        return Ok(false);
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
            }
        }
    }

    /// Drop what has not gone out, but for the last error. Returns how many lines that loses,
    /// with those that are lost and not yet told.
    fn keep_the_last(&self) -> u64 {
        let mut state = self.state();
        if !state.writing && state.waiting.is_empty() {
            return 0;
        }
        let mut lost = std::mem::take(&mut state.lost);
        state.waiting.retain(|entry| {
            if !entry.last {
                lost += lines(&entry.bytes);
            }
            entry.last
        });
        lost
    }

    /// Put the note of `lost` lines ahead of what waits.
    fn tell_first(&self, lost: u64) {
        let note = Entry {
            stream: Stream::Err,
            bytes: lost_note(lost).into_bytes(),
            done: None,
            last: true,
        };
        let mut state = self.state();
        state.bytes += note.bytes.len();
        state.waiting.push_front(note);
        self.changed.notify_all();
    }

    fn wait_until_written<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
        deadline: Instant,
    ) -> MutexGuard<'a, State> {
        let patience = deadline.saturating_duration_since(Instant::now());
        self.changed
            .wait_timeout_while(state, patience, |it| it.writing || !it.waiting.is_empty())
            .unwrap_or_else(PoisonError::into_inner)
            .0
    }

    fn write_all(&self, mut sink: impl FnMut(Stream, &[u8]) -> io::Result<()>) {
        // Whether the lost lines were told, or could not be, since the last line.
        let mut told = false;
        let mut state = self.state();
        loop {
            let Some(entry) = state.waiting.pop_front() else {
                // Caught up: the moment to say what did not get here.
                let lost = std::mem::take(&mut state.lost);
                if lost > 0 && !told {
                    told = true;
                    state.writing = true;
                    drop(state);
                    let note = lost_note(lost);
                    let failed = sink(Stream::Err, note.as_bytes()).is_err();
                    state = self.state();
                    state.lost += if failed { lost } else { 0 };
                    continue;
                }
                state.lost += lost;
                state.writing = false;
                self.changed.notify_all();
                state = self
                    .changed
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            told = false;
            state.bytes = state.bytes.saturating_sub(entry.bytes.len());
            state.writing = true;
            drop(state);
            let result = sink(entry.stream, &entry.bytes);
            state = self.state();
            state.stuck = false;
            match entry.done {
                // Nobody is left to tell when the wait was given up.
                Some(done) => drop(done.send(result)),
                None if result.is_err() => state.lost += lines(&entry.bytes),
                None => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;

    const SOON: Duration = Duration::from_secs(5);
    const ALMOST: Duration = Duration::from_secs(4);

    /// Told when a write is under way, which then waits for the sender to be dropped.
    type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);

    /// A sink that can be held in a write and made to fail.
    #[derive(Clone, Default)]
    struct Sink {
        written: Arc<Mutex<Vec<u8>>>,
        full: Arc<AtomicBool>,
        gate: Arc<Mutex<Option<Gate>>>,
    }

    impl Sink {
        fn queue(&self, capacity: usize) -> Arc<Queue> {
            let sink = self.clone();
            Queue::start(capacity, move |_, bytes| sink.write(bytes))
        }

        fn write(&self, bytes: &[u8]) -> io::Result<()> {
            let gate = self
                .gate
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some((entered, released)) = gate {
                let _ = entered.send(());
                let _ = released.recv();
            }
            if self.full.load(Ordering::SeqCst) {
                return Err(ErrorKind::StorageFull.into());
            }
            let mut written = self.written.lock().unwrap_or_else(PoisonError::into_inner);
            written.extend_from_slice(bytes);
            Ok(())
        }

        fn hold(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
            let (entered, taken) = mpsc::channel();
            let (release, released) = mpsc::channel();
            *self.gate.lock().unwrap_or_else(PoisonError::into_inner) = Some((entered, released));
            (taken, release)
        }

        fn text(&self) -> String {
            let written = self.written.lock().unwrap_or_else(PoisonError::into_inner);
            String::from_utf8_lossy(&written).into_owned()
        }
    }

    fn put(queue: &Queue, line: &str) {
        queue.hand_over(Stream::Out, format!("{line}\n").into_bytes(), false);
    }

    fn drain(queue: &Queue) {
        finish_all(&[queue], Instant::now() + SOON, FOR_THE_LAST);
    }

    /// What `call` returns, which it has to do soon.
    fn soon<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> Result<T> {
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || sender.send(call()));
        Ok(receiver.recv_timeout(SOON)?)
    }

    #[test]
    fn an_output_that_hangs_holds_nobody_and_says_how_many_lines_it_lost() -> Result<()> {
        let sink = Sink::default();
        let (taken, release) = sink.hold();
        let queue = sink.queue(4);
        put(&queue, "first");
        taken.recv_timeout(SOON)?;

        let writer = Arc::clone(&queue);
        soon(move || (1..=5).for_each(|line| put(&writer, &line.to_string())))?;
        drop(release);
        drain(&queue);

        assert_eq!(
            sink.text(),
            "first\n1\n2\nWARN reiny: 3 log lines were lost: the log did not take them\n"
        );
        Ok(())
    }

    #[test]
    fn lines_that_cannot_be_written_are_counted_until_the_output_takes_them_again() {
        let sink = Sink::default();
        sink.full.store(true, Ordering::SeqCst);
        let queue = sink.queue(64);
        put(&queue, "one");
        put(&queue, "two");
        drain(&queue);
        sink.full.store(false, Ordering::SeqCst);

        put(&queue, "three");
        drain(&queue);

        assert_eq!(
            sink.text(),
            "three\nWARN reiny: 2 log lines were lost: the log did not take them\n"
        );
    }

    #[test]
    fn a_wait_ends_with_a_signal_and_not_before_it() -> Result<()> {
        let sink = Sink::default();
        let (taken, release) = sink.hold();
        let queue = sink.queue(64);
        let interrupted = Arc::new(AtomicBool::new(false));
        let (answer, answered) = mpsc::channel();
        let (waiting, signal) = (Arc::clone(&queue), Arc::clone(&interrupted));
        std::thread::spawn(move || {
            answer.send(waiting.deliver(Stream::Out, b"result\n".to_vec(), &signal))
        });
        taken.recv_timeout(SOON)?;
        assert!(answered.recv_timeout(PATIENCE * 2).is_err());

        interrupted.store(true, Ordering::SeqCst);
        assert!(!answered.recv_timeout(SOON)??);
        drop(release);
        Ok(())
    }

    #[test]
    fn the_end_waits_but_not_for_ever_and_keeps_the_last_error() -> Result<()> {
        let sink = Sink::default();
        let (taken, release) = sink.hold();
        let queue = sink.queue(64);
        put(&queue, "held");
        taken.recv_timeout(SOON)?;
        put(&queue, "waiting");
        queue.hand_over(Stream::Err, b"why\n".to_vec(), true);

        let ending = Arc::clone(&queue);
        let waited = soon(move || {
            let began = Instant::now();
            finish_all(&[&ending], began + PATIENCE, FOR_THE_LAST);
            began.elapsed()
        })?;
        assert!(waited >= PATIENCE, "{waited:?}");
        drop(release);
        drain(&queue);
        assert_eq!(
            sink.text(),
            "held\nWARN reiny: 1 log lines were lost: the log did not take them\nwhy\n"
        );
        Ok(())
    }

    /// As where the system gives no further thread.
    #[test]
    fn without_its_thread_a_queue_writes_where_it_is_called() -> Result<()> {
        let sink = Sink::default();
        let taken = sink.clone();
        let queue = Queue::start_on(
            64,
            move |_, bytes| taken.write(bytes),
            |_| Err(ErrorKind::WouldBlock.into()),
        );
        put(&queue, "line");
        let writer = Arc::clone(&queue);
        let delivered = soon(move || {
            writer.deliver(Stream::Out, b"result\n".to_vec(), &AtomicBool::new(false))
        })??;
        assert!(delivered);
        assert_eq!(sink.text(), "line\nresult\n");
        Ok(())
    }

    /// The queue of a process whose system gives no thread for it.
    fn refused(sink: &Sink) -> Arc<Queue> {
        let taken = sink.clone();
        Queue::start_on(
            64,
            move |_, bytes| taken.write(bytes),
            |_| Err(ErrorKind::WouldBlock.into()),
        )
    }

    #[test]
    fn one_queue_without_its_thread_is_told_and_takes_its_lines_all_the_same() {
        let (out, err) = (Sink::default(), Sink::default());
        let (started, without) = (out.queue(64), refused(&err));

        assert!(have_threads(&[&started, &started]).is_ok());
        assert!(have_threads(&[&started, &without]).is_err());
        assert!(have_threads(&[&without, &started]).is_err());

        put(&started, "one");
        put(&without, "two");
        drain(&started);
        assert_eq!((out.text(), err.text()), ("one\n".into(), "two\n".into()));
    }

    #[test]
    fn a_line_that_a_caller_cannot_write_is_counted_until_it_can_be_told() {
        let sink = Sink::default();
        let queue = refused(&sink);
        sink.full.store(true, Ordering::SeqCst);
        put(&queue, "one");
        put(&queue, "two");
        sink.full.store(false, Ordering::SeqCst);

        put(&queue, "three");

        assert_eq!(
            sink.text(),
            "three\nWARN reiny: 2 log lines were lost: the log did not take them\n"
        );
    }

    #[test]
    fn what_the_end_drops_is_told_before_the_last_error() -> Result<()> {
        let sink = Sink::default();
        let (taken, release) = sink.hold();
        let queue = sink.queue(64);
        put(&queue, "held");
        taken.recv_timeout(SOON)?;
        put(&queue, "one");
        put(&queue, "two\nthree");
        queue.hand_over(Stream::Err, b"why\n".to_vec(), true);

        let began = Instant::now();
        let ending = Arc::clone(&queue);
        let ended = std::thread::spawn(move || finish_all(&[&ending], began + SOON, ALMOST));
        // What is left once the end has cut it down.
        while queue.state().waiting.iter().any(|entry| !entry.last) {
            std::thread::sleep(Duration::from_millis(10));
        }
        std::thread::sleep(Duration::from_millis(50));
        drop(release);
        ended
            .join()
            .map_err(|_| anyhow::anyhow!("the end panicked"))?;

        assert_eq!(
            sink.text(),
            "held\nWARN reiny: 3 log lines were lost: the log did not take them\nwhy\n"
        );
        Ok(())
    }

    #[test]
    fn a_full_queue_still_takes_the_last_error() -> Result<()> {
        let sink = Sink::default();
        let (taken, release) = sink.hold();
        let queue = sink.queue(4);
        put(&queue, "held");
        taken.recv_timeout(SOON)?;
        put(&queue, "fills it");

        queue.hand_over(Stream::Err, b"why\n".to_vec(), true);
        drop(release);
        drain(&queue);

        assert!(sink.text().contains("why\n"), "{}", sink.text());
        Ok(())
    }

    /// An output that hangs must not use up the time in which the other one is cut down to the
    /// error.
    #[test]
    fn an_output_that_hangs_leaves_the_other_its_time_for_the_last_error() -> Result<()> {
        let (out, err) = (Sink::default(), Sink::default());
        let (out_taken, out_release) = out.hold();
        let (err_taken, err_release) = err.hold();
        let (held, errors) = (out.queue(64), err.queue(64));
        put(&held, "record");
        put(&errors, "log");
        out_taken.recv_timeout(SOON)?;
        err_taken.recv_timeout(SOON)?;
        put(&errors, "more log");
        errors.hand_over(Stream::Err, b"why\n".to_vec(), true);

        let began = Instant::now();
        let ending = [Arc::clone(&held), Arc::clone(&errors)];
        let ended = std::thread::spawn(move || {
            finish_all(&[&ending[0], &ending[1]], began + SOON, ALMOST);
        });
        while errors.state().waiting.iter().any(|entry| !entry.last) {
            std::thread::sleep(Duration::from_millis(10));
        }
        let cut = began.elapsed();
        drop((err_release, out_release));
        ended
            .join()
            .map_err(|_| anyhow::anyhow!("the end panicked"))?;
        assert!(cut < ALMOST, "cut down only after {cut:?}");
        Ok(())
    }
}
