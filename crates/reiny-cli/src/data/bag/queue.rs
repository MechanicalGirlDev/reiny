//! What `bag record` holds between its inputs and the disk, and how it ends.

#![allow(dead_code)] // the limits and `seen` are not used yet

use std::future::Future;
use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use anyhow::Result;
use reiny::RawEnvelope;
use tokio::runtime::Handle;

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

pub(super) const LIMITS: Limits = Limits {
    bytes: 128 << 20,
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

/// Write what the inputs deliver into the sink until `stop` says so. `give_up` is called, with the
/// number written, when the disk does not take the rest within the limits.
pub(super) fn run<I: Input>(
    runtime: &Handle,
    inputs: Vec<I>,
    sink: &mut impl Sink,
    stop: impl Fn() -> bool + Send + 'static,
    _limits: Limits,
    _give_up: impl FnOnce(u64) + Send + 'static,
) -> Result<Outcome> {
    let (sender, queued) = std_mpsc::sync_channel(256);
    for mut input in inputs {
        let sender = sender.clone();
        runtime.spawn(async move {
            while let Some(item) = input.next().await {
                if sender.send(item).is_err() {
                    break;
                }
            }
        });
    }
    drop(sender);

    let mut written = 0;
    while !stop() {
        match queued.recv_timeout(Duration::from_millis(100)) {
            Ok((key, sample)) => {
                if sink.write(&key, sample)? {
                    written += 1;
                }
            }
            Err(std_mpsc::RecvTimeoutError::Timeout) => {}
            Err(std_mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    sink.finish()?;
    Ok(Outcome {
        written,
        dropped: 0,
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
            (arrived, self.evicted)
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

    /// A retained value is handed over without having been counted as arrived.
    #[test]
    fn a_retained_value_does_not_count_against_the_rest() {
        let source = Fake {
            evicted: 0,
            unseen_by_the_reader: 0,
            ..input(10)
        };
        let disk = Disk::default();
        let written = Arc::clone(&disk.written);
        let outcome = record(vec![source], disk, ROOMY);
        assert_eq!((outcome.dropped, written.load(Ordering::SeqCst)), (0, 10));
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
