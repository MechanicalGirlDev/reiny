//! The log of the deployment owner, written on a thread of its own.
//!
//! The owner's standard output and error are `.reiny/owner.log`, on the disk of the
//! deployment. A line written on the owner's loop holds its stop and failure handling for as
//! long as that disk does not answer. So a line is handed over and never waited for: what
//! does not fit in the queue is dropped, and the log says how many lines it lost.

use std::fs::File;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, TrySendError, sync_channel};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

/// Lines that may wait to be written.
const CAPACITY: usize = 1024;
/// How long an owner that ends waits for its log.
const PATIENCE: Duration = Duration::from_secs(1);

static OWNER: OnceLock<OwnerLog> = OnceLock::new();

/// Write the log of this process on a thread of its own from here on.
pub(crate) fn start() -> io::Result<OwnerLog> {
    let log = OwnerLog::new(standard_error()?, CAPACITY)?;
    Ok(OWNER.get_or_init(|| log).clone())
}

/// What a process says last: an owner hands it to its log, which `finish` then waits for.
/// There it is marked, so that the `apply` that started the owner can find it.
pub(crate) fn say(line: &str) {
    match OWNER.get() {
        Some(log) => log.clone().line(format!("Error: {line}\n").into_bytes()),
        None => eprintln!("{line}"),
    }
}

/// Wait for the lines of an owner, but not for a log that does not take them.
pub(crate) fn finish() {
    if let Some(log) = OWNER.get() {
        log.wait(PATIENCE);
    }
}

/// Standard error by a descriptor of its own: a write that hangs holds no lock that an
/// `eprintln!` elsewhere would take.
fn standard_error() -> io::Result<File> {
    #[cfg(unix)]
    let owned = std::os::fd::AsFd::as_fd(&io::stderr()).try_clone_to_owned()?;
    #[cfg(windows)]
    let owned = std::os::windows::io::AsHandle::as_handle(&io::stderr()).try_clone_to_owned()?;
    Ok(File::from(owned))
}

enum Entry {
    Line(Vec<u8>),
    /// Answered once every line before it has been tried.
    Mark(SyncSender<()>),
}

/// Where the lines go to be written. A `write` takes one line and never waits.
#[derive(Clone)]
pub(crate) struct OwnerLog {
    entries: SyncSender<Entry>,
    lost: Arc<AtomicU64>,
}

impl OwnerLog {
    fn new(sink: impl Write + Send + 'static, capacity: usize) -> io::Result<Self> {
        let (entries, waiting) = sync_channel(capacity);
        let lost = Arc::new(AtomicU64::new(0));
        let count = Arc::clone(&lost);
        std::thread::Builder::new()
            .name("reiny-log".into())
            .spawn(move || write_lines(sink, &waiting, &count))?;
        Ok(Self { entries, lost })
    }

    fn line(&self, line: Vec<u8>) {
        if self.entries.try_send(Entry::Line(line)).is_err() {
            self.lost.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Wait until the lines handed over are written, for at most `patience`.
    fn wait(&self, patience: Duration) {
        let deadline = Instant::now() + patience;
        let (done, written) = sync_channel(1);
        let mut mark = Entry::Mark(done);
        while let Err(TrySendError::Full(back)) = self.entries.try_send(mark) {
            if Instant::now() >= deadline {
                return;
            }
            mark = back;
            std::thread::sleep(Duration::from_millis(10));
        }
        // Without an answer in time, the process ends with what it has written.
        let _ = written.recv_timeout(deadline.saturating_duration_since(Instant::now()));
    }
}

impl Write for OwnerLog {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        self.line(line.to_vec());
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_lines(mut sink: impl Write, waiting: &Receiver<Entry>, lost: &AtomicU64) {
    loop {
        let entry = match waiting.try_recv() {
            Ok(entry) => entry,
            Err(TryRecvError::Disconnected) => return,
            // Caught up: the moment to say what did not get here.
            Err(TryRecvError::Empty) => {
                report(&mut sink, lost);
                let Ok(entry) = waiting.recv() else { return };
                entry
            }
        };
        match entry {
            Entry::Line(line) => {
                if sink.write_all(&line).is_err() {
                    lost.fetch_add(1, Ordering::Relaxed);
                }
            }
            Entry::Mark(done) => {
                report(&mut sink, lost);
                // Nobody is left to tell when the wait is over.
                let _ = done.send(());
            }
        }
    }
}

fn report(sink: &mut impl Write, lost: &AtomicU64) {
    let count = lost.swap(0, Ordering::Relaxed);
    if count == 0 {
        return;
    }
    let note = format!("WARN reiny: {count} log lines were lost: the log did not take them\n");
    if sink.write_all(note.as_bytes()).is_err() {
        lost.fetch_add(count, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::{Mutex, PoisonError, mpsc};

    use anyhow::Result;

    use super::*;

    const SOON: Duration = Duration::from_secs(5);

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

    impl Write for Sink {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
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
                return Err(io::ErrorKind::StorageFull.into());
            }
            self.written
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// What `call` returns, which it has to do soon.
    fn soon<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> Result<T> {
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || sender.send(call()));
        Ok(receiver.recv_timeout(SOON)?)
    }

    #[test]
    fn a_log_that_hangs_holds_nobody_and_says_how_many_lines_it_lost() -> Result<()> {
        let sink = Sink::default();
        let (taken, release) = sink.hold();
        let mut log = OwnerLog::new(sink.clone(), 2)?;
        log.write_all(b"first\n")?;
        taken.recv_timeout(SOON)?;

        let mut writer = log.clone();
        soon(move || {
            (1..=5).try_for_each(|line| writer.write_all(format!("{line}\n").as_bytes()))
        })??;
        drop(release);
        log.wait(SOON);

        assert_eq!(
            sink.text(),
            "first\n1\n2\nWARN reiny: 3 log lines were lost: the log did not take them\n"
        );
        Ok(())
    }

    #[test]
    fn lines_that_cannot_be_written_are_counted_until_the_log_takes_them_again() -> Result<()> {
        let sink = Sink::default();
        sink.full.store(true, Ordering::SeqCst);
        let mut log = OwnerLog::new(sink.clone(), 8)?;
        log.write_all(b"one\n")?;
        log.write_all(b"two\n")?;
        log.wait(SOON);
        sink.full.store(false, Ordering::SeqCst);

        log.write_all(b"three\n")?;
        log.wait(SOON);

        // The thread may report what was lost before it comes to `three`.
        let text = sink.text();
        let mut lines: Vec<_> = text.lines().collect();
        lines.sort_unstable();
        assert_eq!(
            lines,
            [
                "WARN reiny: 2 log lines were lost: the log did not take them",
                "three"
            ]
        );
        Ok(())
    }

    #[test]
    fn the_end_waits_for_the_log_but_not_for_ever() -> Result<()> {
        let sink = Sink::default();
        let (taken, release) = sink.hold();
        let mut log = OwnerLog::new(sink.clone(), 1)?;
        log.write_all(b"held\n")?;
        taken.recv_timeout(SOON)?;
        let patience = Duration::from_millis(100);

        // With room for the mark, and with none.
        for _ in 0..2 {
            let waiting = log.clone();
            let waited = soon(move || {
                let began = Instant::now();
                waiting.wait(patience);
                began.elapsed()
            })?;
            assert!(waited >= patience, "{waited:?}");
        }
        drop(release);
        Ok(())
    }
}
