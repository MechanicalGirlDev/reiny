//! The owner's log is on the disk of the deployment. A test holds it as a pipe: with its
//! reader gone, it is a log that cannot be written.

use super::*;

/// `.reiny/owner.log`, read by this test or by nobody.
pub(super) struct Log(Option<std::fs::File>);

impl Log {
    /// Before the `apply`, which opens the file it finds.
    fn pipe(root: &Path) -> Result<Self> {
        std::fs::create_dir(root.join(".reiny"))?;
        let path = root.join(".reiny/owner.log");
        ensure!(Command::new("mkfifo").arg(&path).status()?.success());
        // Both ends, so that neither this nor a writer waits for the other.
        let ends = std::fs::File::options()
            .read(true)
            .write(true)
            .open(&path)?;
        Ok(Self(Some(ends)))
    }

    /// Close the only reader: every write fails from here on.
    fn break_off(&mut self) {
        self.0 = None;
    }

    /// Read what waits and what follows, so that an owner stuck on the log goes on.
    pub(super) fn drain(&mut self) {
        if let Some(mut ends) = self.0.take() {
            std::thread::spawn(move || std::io::copy(&mut ends, &mut std::io::sink()));
        }
    }
}

/// A module that faults beside a healthy one, under an owner whose log is a pipe.
fn logging_into_a_pipe(on_failure: &str) -> Result<Deployment> {
    Deployment::start_after(&["port-dropped", "healthy"], on_failure, |root| {
        Log::pipe(root).map(Some)
    })
}

impl Deployment {
    /// `reiny stop` ends the healthy module, which gets to clean up.
    fn stops_with_cleanup(&self, stderr: Stdio) -> Result<()> {
        let healthy = self.pid("healthy")?;
        let stopped = Command::new(BIN)
            .arg("stop")
            .arg(self.root.path())
            .stdout(Stdio::null())
            .stderr(stderr)
            .status()?;
        ensure!(stopped.success(), "stop: {stopped}");
        assert!(!alive(healthy)?, "the healthy module is still running");
        assert!(self.root.path().join("healthy.cleaned").exists());
        Ok(())
    }

    /// The faulty module is ended and the healthy one stays.
    fn ends_the_faulty_module_only(&self) -> Result<()> {
        let healthy = self.pid("healthy")?;
        self.fail()?;
        let status = self.wait_for(|status| {
            self.module(status, "port-dropped")
                .is_ok_and(|module| module.phase == DeploymentPhase::Failed)
        })?;
        assert!(!alive(self.pid("port-dropped")?)?);
        let module = self.module(&status, "healthy")?;
        assert_eq!(module.phase, DeploymentPhase::Ready);
        assert_eq!(module.pid, Some(healthy));
        assert!(!self.root.path().join("healthy.cleaned").exists());
        Ok(())
    }
}

/// A line that cannot be written is lost, and nothing else: `tracing` would otherwise report
/// it with `eprintln!`, which panics on the same disk.
#[test]
fn a_log_that_cannot_be_written_ends_no_module() -> Result<()> {
    let mut deployment = logging_into_a_pipe("report")?;
    deployment.log.as_mut().context("log")?.break_off();

    deployment.ends_the_faulty_module_only()?;

    // `stop` warns that it cannot leave its note, into a full disk as well.
    std::fs::create_dir(deployment.root.path().join(".reiny/stop-request"))?;
    let full = std::fs::File::options().write(true).open("/dev/full")?;
    deployment.stops_with_cleanup(full.into())
}
