//! The owner's log is on the disk of the deployment. A test holds it as a pipe: filled, it
//! is a log on a disk that does not answer; with its reader gone, one that cannot be written.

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

    /// Fill the pipe, so that the next write waits.
    fn hang(root: &Path) -> Result<()> {
        let filled = Command::new("dd")
            .args(["if=/dev/zero", "bs=1", "oflag=nonblock", "status=none"])
            .arg(format!("of={}", root.join(".reiny/owner.log").display()))
            .stderr(Stdio::null())
            .status()?;
        ensure!(!filled.success(), "the pipe took everything");
        Ok(())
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
#[cfg_attr(not(target_os = "linux"), ignore = "needs /dev/full and dd")]
fn a_log_that_cannot_be_written_ends_no_module() -> Result<()> {
    let mut deployment = logging_into_a_pipe("report")?;
    deployment.log.as_mut().context("log")?.break_off();

    deployment.ends_the_faulty_module_only()?;

    // `stop` warns that it cannot leave its note, into a full disk as well.
    std::fs::create_dir(deployment.root.path().join(".reiny/stop-request"))?;
    let full = std::fs::File::options().write(true).open("/dev/full")?;
    deployment.stops_with_cleanup(full.into())
}

#[test]
#[cfg_attr(not(target_os = "linux"), ignore = "needs /dev/full and dd")]
fn a_log_that_hangs_holds_back_neither_a_fault_nor_a_stop() -> Result<()> {
    let deployment = logging_into_a_pipe("report")?;
    Log::hang(deployment.root.path())?;

    deployment.ends_the_faulty_module_only()?;

    deployment.stops_with_cleanup(Stdio::null())
}

#[test]
#[cfg_attr(not(target_os = "linux"), ignore = "needs /dev/full and dd")]
fn a_log_that_hangs_does_not_keep_a_deployment_from_being_suspended() -> Result<()> {
    let deployment = logging_into_a_pipe("suspend_deployment")?;
    let healthy = deployment.pid("healthy")?;
    Log::hang(deployment.root.path())?;

    deployment.fail()?;

    deployment.wait_for(|status| status.phase == DeploymentPhase::Suspended)?;
    assert!(!alive(deployment.pid("port-dropped")?)?);
    assert!(!alive(healthy)?);
    assert!(deployment.root.path().join("healthy.cleaned").exists());
    Ok(())
}

/// An owner that ends with an error says so last. It waits for its log, but not for ever,
/// and a log that takes nothing does not change how it ends.
#[test]
#[cfg_attr(not(target_os = "linux"), ignore = "needs /dev/full and dd")]
fn an_owner_ends_although_its_last_line_cannot_be_written() -> Result<()> {
    let root = tempfile::tempdir()?;
    let _log = Log::pipe(root.path())?;
    Log::hang(root.path())?;
    let hung = std::fs::File::options()
        .write(true)
        .open(root.path().join(".reiny/owner.log"))?;
    let full = std::fs::File::options().write(true).open("/dev/full")?;

    for (stderr, log) in [(hung, "hung"), (full, "full")] {
        let mut owner = Command::new(BIN)
            .arg("__supervise")
            .arg(root.path().join("no-plan"))
            .stdout(Stdio::null())
            .stderr(stderr)
            .spawn()?;
        let deadline = Instant::now() + Duration::from_secs(30);
        let ended = loop {
            if let Some(ended) = owner.try_wait()? {
                break ended;
            }
            if Instant::now() >= deadline {
                owner.kill()?;
                owner.wait()?;
                anyhow::bail!("the owner waits for its {log} log");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert_eq!(ended.code(), Some(1), "{log}: {ended}");
    }
    Ok(())
}

/// `stop` warns about a manifest it cannot read and about a lock it cannot check, and both
/// times it goes on to stop, also when the warning cannot be written.
#[test]
#[cfg_attr(not(target_os = "linux"), ignore = "needs /dev/full")]
fn a_warning_that_cannot_be_written_does_not_keep_stop_from_stopping() -> Result<()> {
    for (manifest, unreadable_lock) in [("damaged.yaml", false), ("main.yaml", true)] {
        let deployment = Deployment::start(&["healthy"], "report")?;
        let root = deployment.root.path();
        std::fs::write(root.join("damaged.yaml"), "deployment: [")?;
        if unreadable_lock {
            let lock = root.join(".reiny/owner.lock");
            std::fs::set_permissions(lock, std::fs::Permissions::from_mode(0o000))?;
        }
        let healthy = deployment.pid("healthy")?;
        let full = std::fs::File::options().write(true).open("/dev/full")?;

        let stopped = Command::new(BIN)
            .arg("stop")
            .arg(root.join(manifest))
            .stdout(Stdio::null())
            .stderr(full)
            .status()?;

        assert!(stopped.success(), "{manifest}: {stopped}");
        assert!(!alive(healthy)?, "{manifest}: the module is still running");
    }
    Ok(())
}

/// Whether a thread of `pid` waits for room in a pipe that it writes to.
fn waits_to_write(pid: u32) -> bool {
    let Ok(threads) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return false;
    };
    threads.flatten().any(|thread| {
        std::fs::read_to_string(thread.path().join("wchan"))
            .is_ok_and(|place| place.contains("pipe_write"))
    })
}

/// An owner waits for its log before it ends: its thread would else still have the line.
/// The log is a pipe that is full until the owner's thread waits for room in it, so that
/// this depends neither on a disk nor on which thread comes first.
#[test]
#[cfg_attr(not(target_os = "linux"), ignore = "needs dd and /proc")]
fn the_last_line_of_an_owner_is_in_its_log_when_it_has_ended() -> Result<()> {
    let root = tempfile::tempdir()?;
    let log = Log::pipe(root.path())?;
    Log::hang(root.path())?;
    let path = root.path().join(".reiny/owner.log");
    let mut reader = std::fs::File::open(&path)?;
    let plan = root.path().join("plan.json");
    std::fs::write(&plan, "not a plan")?;
    let mut owner = Command::new(BIN)
        .arg("__supervise")
        .arg(&plan)
        .stdout(Stdio::null())
        .stderr(std::fs::File::options().write(true).open(&path)?)
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while owner.try_wait()?.is_none() && !waits_to_write(owner.id()) {
        ensure!(
            Instant::now() < deadline,
            "the owner neither writes nor ends"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    // An owner that does not wait for its log is gone by now, and its line with it.
    std::thread::sleep(Duration::from_millis(200));

    drop(log);
    let mut text = Vec::new();
    std::io::Read::read_to_end(&mut reader, &mut text)?;
    let ended = owner.wait()?;

    let text = String::from_utf8_lossy(&text);
    let text = text.trim_matches('\0');
    assert_eq!(ended.code(), Some(1), "{text}");
    assert!(text.contains("reading prepared deployment"), "{text:?}");
    Ok(())
}
