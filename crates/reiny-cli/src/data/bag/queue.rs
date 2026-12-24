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
