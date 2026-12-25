//! The safety net of a replacement of component hosts. Whatever the owner's loop hangs on,
//! every host learns that it has lost its owner, and stops as it then does. The process of
//! the owner goes on: `serve` may be part of somebody else's program.

use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use anyhow::{Context, Result, ensure};

const STEP: Duration = Duration::from_millis(100);
/// Steps without progress after which the loop counts as stuck: 10 s. The watching thread
/// counts the steps it makes itself, so that a paused process is not taken for a stuck one.
const STUCK: u32 = 100;

const LET_GO: &str = "the owner made no progress for 10 s while replacing component hosts and \
     let go of all of them: each stops as if the owner were gone, and nothing more is started";

#[derive(Default)]
struct State {
    /// The watch that is on, or 0.
    watch: u64,
    watches: u64,
    progress: u64,
    cut: bool,
    listeners: Vec<Weak<TcpListener>>,
    streams: Vec<Weak<TcpStream>>,
}

impl State {
    /// End every control connection and refuse the ones still to come.
    fn cut(&mut self) {
        self.cut = true;
        for stream in self.streams.iter().filter_map(Weak::upgrade) {
            // A peer that has gone needs no telling.
            drop(stream.shutdown(Shutdown::Both));
        }
        for listener in self.listeners.iter().filter_map(Weak::upgrade) {
            refuse(&listener);
        }
    }
}

/// Reset who waits to be accepted and whoever connects later. Elsewhere than on Linux a late
/// host may stay connected, and is never admitted.
fn refuse(listener: &TcpListener) {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: `listener` holds the socket open.
        unsafe { libc::shutdown(listener.as_raw_fd(), libc::SHUT_RDWR) };
    }
    #[cfg(not(unix))]
    let _ = listener;
}

/// The control connections of the component hosts, which a thread of their own can end.
#[derive(Clone, Default)]
pub(super) struct Lifelines(Arc<Mutex<State>>);

impl Lifelines {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn hold_listener(&self, listener: &Arc<TcpListener>) {
        let mut state = self.state();
        state.listeners.retain(|held| held.strong_count() > 0);
        state.listeners.push(Arc::downgrade(listener));
        if state.cut {
            state.cut();
        }
    }

    pub(super) fn hold_stream(&self, stream: &Arc<TcpStream>) {
        let mut state = self.state();
        state.streams.retain(|held| held.strong_count() > 0);
        state.streams.push(Arc::downgrade(stream));
        if state.cut {
            state.cut();
        }
    }

    /// Watch the loop from here on, until [`Self::answering`].
    pub(super) fn watch(&self) -> Result<()> {
        let mine = {
            let mut state = self.state();
            if state.watch != 0 {
                return Ok(());
            }
            state.watches += 1;
            state.watch = state.watches;
            state.watch
        };
        let lifelines = self.clone();
        std::thread::Builder::new()
            .name("reiny-lifelines".into())
            .spawn(move || lifelines.over(mine))
            .inspect_err(|_| self.state().watch = 0)
            .context("starting the watch over the component hosts")?;
        Ok(())
    }

    fn over(&self, mine: u64) {
        let (mut seen, mut still) = (0, 0);
        loop {
            std::thread::sleep(STEP);
            let mut state = self.state();
            if state.watch != mine {
                return;
            }
            still = if state.progress == seen { still + 1 } else { 0 };
            seen = state.progress;
            if still >= STUCK {
                // Nothing is logged here: the log may be what the loop hangs on.
                state.cut();
                return;
            }
        }
    }

    /// The loop has moved on.
    pub(super) fn progress(&self) {
        self.state().progress += 1;
    }

    /// The loop is back and answers requests.
    pub(super) fn answering(&self) {
        self.state().watch = 0;
    }

    /// What the watch does after 10 s, at once.
    #[cfg(test)]
    pub(super) fn let_go(&self) {
        self.state().cut();
    }

    /// An error once the hosts have been let go of.
    pub(super) fn check(&self) -> Result<()> {
        ensure!(!self.state().cut, LET_GO);
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io::Read;
    use std::time::Instant;

    use super::*;

    fn connected() -> Result<(Arc<TcpStream>, TcpStream)> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let held = TcpStream::connect(listener.local_addr()?)?;
        let peer = listener.accept()?.0;
        peer.set_read_timeout(Some(Duration::from_secs(20)))?;
        Ok((Arc::new(held), peer))
    }

    #[test]
    fn a_loop_without_progress_loses_its_hosts_after_ten_seconds() -> Result<()> {
        let lifelines = Lifelines::default();
        let (held, mut peer) = connected()?;
        lifelines.hold_stream(&held);
        let listener = Arc::new(TcpListener::bind(("127.0.0.1", 0))?);
        lifelines.hold_listener(&listener);
        let began = Instant::now();
        lifelines.watch()?;

        assert_eq!(peer.read(&mut [0])?, 0);

        assert!(began.elapsed() >= Duration::from_secs(10));
        assert!(lifelines.check().is_err());
        assert!(TcpStream::connect(listener.local_addr()?).is_err());
        // What is taken up afterwards ends at once.
        let (late, mut peer) = connected()?;
        lifelines.hold_stream(&late);
        assert_eq!(peer.read(&mut [0])?, 0);
        Ok(())
    }

    #[test]
    fn progress_and_an_answering_loop_keep_the_hosts() -> Result<()> {
        let (moving, away) = (Lifelines::default(), Lifelines::default());
        moving.watch()?;
        away.watch()?;
        away.answering();
        // Two waits of 6 s with progress between them are no hang.
        for _ in 0..2 {
            std::thread::sleep(Duration::from_secs(6));
            moving.progress();
        }
        moving.check()?;
        away.check()
    }
}
