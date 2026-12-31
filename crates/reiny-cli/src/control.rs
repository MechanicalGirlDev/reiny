//! One latched cancellation source for signals, control input and publication.

use std::io::{BufRead, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use reiny_launch::{
    CancelToken, DeploymentPlan, PrepareError, PrepareObserver, PrepareOptions, PreparedDeployment,
};
use serde::Deserialize;

use crate::signals::{self, Signal};

#[derive(Clone, Default)]
pub(crate) struct Control {
    cancel: CancelToken,
    state: Arc<Mutex<State>>,
    changed: Arc<tokio::sync::Notify>,
}

#[derive(Default)]
struct State {
    error: Option<String>,
    finished: bool,
    cancelled_at: Option<std::time::Instant>,
    /// The SIGTERM or SIGHUP that cancelled, if one of them was what did.
    ended_by: Signal,
}

/// How long after a cancellation a read may still end by itself.
const READ_ON: std::time::Duration = std::time::Duration::from_secs(1);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Message {
    v: u32,
    cmd: Command,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Command {
    Cancel,
}

impl Control {
    pub(crate) fn install(stdin: bool) -> Result<Self> {
        let control = Self::default();
        let signal = control.clone();
        ctrlc::set_handler(move || signal.request(None))
            .context("installing cancellation handler")?;
        control.listen(stdin)
    }

    /// As [`Control::install`], with SIGTERM and SIGHUP cancelling as Ctrl+C does: for
    /// `run` and `apply`, which have a deployment to clean up.
    pub(crate) fn install_for_apply(stdin: bool) -> Result<Self> {
        let control = Self::default();
        let signalled = control.clone();
        signals::on_stop(move |signal| signalled.cancel_by(signal, None))?;
        control.listen(stdin)
    }

    fn listen(self, stdin: bool) -> Result<Self> {
        let control = self;
        if stdin {
            let input = control.clone();
            std::thread::Builder::new()
                .name("reiny-control".into())
                .spawn(move || input.read(std::io::stdin().lock()))?;
        }
        Ok(control)
    }

    fn read(&self, mut reader: impl BufRead) {
        loop {
            let mut line = Vec::new();
            let result = reader.by_ref().take(4097).read_until(b'\n', &mut line);
            match result {
                Ok(0) => {
                    self.request(None);
                    return;
                }
                Ok(_) => {
                    let parsed = (|| {
                        anyhow::ensure!(
                            line.len() <= 4096 && line.last() == Some(&b'\n'),
                            "control message must be a bounded newline-terminated JSON object"
                        );
                        let message: Message = serde_json::from_slice(&line)?;
                        anyhow::ensure!(message.v == 1, "unsupported control protocol");
                        match message.cmd {
                            Command::Cancel => Ok(()),
                        }
                    })();
                    match parsed {
                        Ok(()) => self.request(None),
                        Err(error) => {
                            self.request(Some(format!("invalid control input: {error:#}")));
                            return;
                        }
                    }
                }
                Err(error) => {
                    self.request(Some(format!("reading control input: {error}")));
                    return;
                }
            }
        }
    }

    pub(crate) fn request(&self, error: Option<String>) {
        self.cancel_by(None, error);
    }

    /// The signal by which the process has to end: the SIGTERM or SIGHUP that came before
    /// anything else had cancelled. Later ones change nothing.
    pub(crate) fn ended_by(&self) -> Signal {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ended_by
    }

    /// What `read` returns. A prepared file may be a pipe whose writer has nothing to give, and
    /// a signal that is handled ends no read: a read that is not done [`READ_ON`] after the
    /// cancellation is left behind. One that is delivering still tells which deployment was meant.
    pub(crate) fn unless_cancelled<T: Send + 'static>(
        &self,
        read: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T> {
        let (done, result) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("reiny-read".into())
            .spawn(move || drop(done.send(read())))?;
        loop {
            match result.recv_timeout(std::time::Duration::from_millis(20)) {
                Ok(value) => return Ok(value),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if self
                        .cancelled_at()
                        .is_some_and(|at| at.elapsed() >= READ_ON)
                    {
                        self.check()?;
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn cancel_by(&self, signal: Signal, error: Option<String>) {
        // First: `active` holds the lock below while it waits for an output.
        crate::output::interrupt();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.finished {
            return;
        }
        if state.error.is_none() {
            state.error = error;
        }
        if state.cancelled_at.is_none() {
            state.ended_by = signal;
        }
        state
            .cancelled_at
            .get_or_insert_with(std::time::Instant::now);
        self.cancel.cancel();
        self.changed.notify_waiters();
    }

    pub(crate) fn cancelled_at(&self) -> Option<std::time::Instant> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .cancelled_at
    }

    pub(crate) fn check(&self) -> Result<()> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(error) = &state.error {
            anyhow::bail!("{error}");
        }
        if self.cancel.is_cancelled() {
            return Err(PrepareError::Cancelled.into());
        }
        Ok(())
    }

    pub(crate) fn resolve_deployment(&self, path: &Path) -> Result<DeploymentPlan> {
        self.check()?;
        let plan = DeploymentPlan::load_with(path, false, &self.cancel)?;
        ensure_watchable(plan.engine.as_deref())?;
        Ok(plan)
    }

    pub(crate) fn prepare_deployment(
        &self,
        plan: &DeploymentPlan,
        observer: &dyn PrepareObserver,
        jobs: usize,
        build_cache: Option<PathBuf>,
    ) -> Result<PreparedDeployment, PrepareError> {
        plan.prepare_with(&PrepareOptions {
            cancel: self.cancel.clone(),
            observer: Some(observer),
            jobs,
            build_cache,
        })
    }

    pub(crate) async fn cancelled(&self) {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.cancel.is_cancelled() {
                return;
            }
            notified.await;
        }
    }

    /// Controls cannot overtake the final write or change its committed outcome.
    pub(crate) fn publish<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(error) = &state.error {
            anyhow::bail!("{error}");
        }
        let result = self.cancel.publish(operation)?;
        state.finished = true;
        Ok(result)
    }

    pub(crate) fn active<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(error) = &state.error {
            anyhow::bail!("{error}");
        }
        Ok(self.cancel.publish(operation)?)
    }

    pub(crate) fn failure(&self, error: anyhow::Error) -> anyhow::Error {
        match self.check() {
            Ok(()) => error,
            Err(cancelled) => cancelled,
        }
    }
}

/// Fail for a deployment on an engine whose bus this CLI cannot watch for readiness.
pub(crate) fn ensure_watchable(engine: Option<&str>) -> anyhow::Result<()> {
    let options = reiny_engine_zenoh::ZenohOptions::default();
    let watched = reiny::engine::EngineSource::engine_id(&options);
    if let Some(engine) = engine {
        anyhow::ensure!(
            engine == watched,
            "the deployment configures the engine `{engine}`, and this `reiny` can only watch \
             `{watched}` deployments"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_winning_publication_prevents_the_write() -> Result<()> {
        // Given cancellation latched before the publication lock is acquired.
        let control = Control::default();
        control.request(None);
        let mut wrote = false;
        // When publication is attempted.
        let result = control.publish(|| {
            wrote = true;
            Ok(())
        });
        // Then no side effect runs and the typed cancellation survives.
        assert!(!wrote);
        assert!(matches!(
            result
                .err()
                .context("publication unexpectedly succeeded")?
                .downcast_ref::<PrepareError>(),
            Some(PrepareError::Cancelled)
        ));
        Ok(())
    }

    #[test]
    fn committed_publication_cannot_be_reclassified_by_later_controls() -> Result<()> {
        // Given successful publication already won the terminal-state lock.
        let control = Control::default();
        let published = control.publish(|| Ok(7))?;
        // When late cancellation and malformed input arrive.
        control.request(None);
        control.read(std::io::Cursor::new(b"{\"v\":2,\"cmd\":\"cancel\"}\n"));
        // Then the committed result remains successful.
        assert_eq!(published, 7);
        control.check()?;
        assert!(!control.cancel.is_cancelled());
        Ok(())
    }

    #[test]
    fn malformed_frames_latch_failure_instead_of_plain_cancellation() -> Result<()> {
        // Given unsupported versions, unknown fields, commands and truncated frames.
        for input in [
            b"{\"v\":2,\"cmd\":\"cancel\"}\n".as_slice(),
            b"{\"v\":1,\"cmd\":\"cancel\",\"extra\":0}\n",
            b"{\"v\":1,\"cmd\":\"stop\"}\n",
            b"{\"v\":1,\"cmd\":\"cancel\"}",
        ] {
            let control = Control::default();
            // When the control reader reaches the malformed frame.
            control.read(std::io::Cursor::new(input));
            // Then cleanup is cancelled but its terminal result is failure.
            assert!(control.cancel.is_cancelled());
            assert!(
                control
                    .check()
                    .err()
                    .context("malformed control was accepted")?
                    .downcast_ref::<PrepareError>()
                    .is_none()
            );
        }
        Ok(())
    }
}
