use super::*;
use std::io::BufRead as _;

struct Driver {
    root: tempfile::TempDir,
    child: Child,
}

impl Driver {
    fn new(mode: &str) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let path = root.path();
        let gate = path.join(".reiny/alive");
        std::fs::create_dir_all(&gate)?;
        std::fs::File::create(path.join(".reiny/owner.lock"))?;
        let generations = path.join(".reiny/generations");
        std::fs::create_dir(&generations)?;
        let script = generations.join("driver.py");
        std::fs::write(
            &script,
            r"import os, pathlib, signal, sys, time
mode = sys.argv[1]
if mode == 'kill':
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
if mode == 'fork':
    def fork(*_):
        pid = os.fork()
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if pid:
            pathlib.Path('forked').write_text(str(pid))
    signal.signal(signal.SIGTERM, fork)
print('ready', flush=True)
if mode == 'natural':
    while not pathlib.Path('park').exists():
        time.sleep(.02)
else:
    while True:
        signal.pause()
",
        )?;
        let mut driver = Self {
            child: Command::new("python3")
                .arg(script)
                .arg(mode)
                .current_dir(path)
                .process_group(0)
                .stdout(Stdio::piped())
                .spawn()?,
            root,
        };
        let mut ready = String::new();
        std::io::BufReader::new(driver.child.stdout.take().context("driver output")?)
            .read_line(&mut ready)?;
        ensure!(ready == "ready\n", "driver did not start: {ready}");
        let pid = driver.child.id();
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
        let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
        let ns = std::fs::read_link("/proc/self/ns/pid")?;
        std::fs::write(
            driver.record(),
            format!("reiny-gate 1\n{}\n{}\n{stat}", boot.trim(), ns.display()),
        )?;
        Ok(driver)
    }
    fn record(&self) -> PathBuf {
        self.root.path().join(".reiny/alive/drive-test.lock")
    }
    fn stop(path: &Path) -> Command {
        let mut cmd = Command::new(BIN);
        cmd.args(["stop", "--json"])
            .arg(path)
            .env("TMPDIR", path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd
    }
    fn observed_lock(&self) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !reiny_launch::root_is_owned(self.root.path())? {
            ensure!(
                Instant::now() < deadline,
                "stop did not take the owner lock"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }
    fn ended(&self, stop: &Output, how: &str) -> Result<()> {
        let said = std::str::from_utf8(&stop.stderr)?;
        assert!(said.contains(how), "{said}");
        assert!(!runs(self.child.id()), "driver survived: {said}");
        Ok(())
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        if let Ok(pid) = std::fs::read_to_string(self.root.path().join("forked"))
            && std::fs::read_link(format!("/proc/{pid}/cwd"))
                .is_ok_and(|path| path == self.root.path())
        {
            drop(Command::new("kill").args(["-KILL", &pid]).status());
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn escalates_to_kill_and_finds_forks() -> Result<()> {
    if !isolated("cleanup::escalates_to_kill_and_finds_forks")? {
        return Ok(());
    }
    for mode in ["kill", "fork"] {
        let driver = Driver::new(mode)?;
        let output = Driver::stop(driver.root.path()).output()?;
        let said = std::str::from_utf8(&output.stderr)?;
        assert!(output.status.success(), "{said}");
        driver.ended(&output, "SIGKILL")?;
        if mode == "fork" {
            let pid = std::fs::read_to_string(driver.root.path().join("forked"))?.parse()?;
            assert!(
                said.contains(&format!("pid {pid} ")) && !runs(pid),
                "{said}"
            );
        }
    }
    Ok(())
}

#[test]
fn natural_exit_and_concurrent_stops() -> Result<()> {
    if !isolated("cleanup::natural_exit_and_concurrent_stops")? {
        return Ok(());
    }
    let driver = Driver::new("natural")?;
    let first = Driver::stop(driver.root.path()).spawn()?;
    driver.observed_lock()?;
    let second = Driver::stop(driver.root.path()).output()?;
    std::fs::File::create(driver.root.path().join("park"))?;
    let first = first.wait_with_output()?;
    assert!(first.status.success(), "{first:?}");
    assert_eq!(second.status.code(), Some(1));
    driver.ended(&first, "by itself")
}

#[test]
fn copied_live_deployment_and_reused_pid_are_not_signalled() -> Result<()> {
    if !isolated("cleanup::copied_live_deployment_and_reused_pid_are_not_signalled")? {
        return Ok(());
    }
    let real = Deployment::new("closes", "report")?;
    real.applied()?;
    let pid = real.left()?;
    let copy = tempfile::tempdir()?;
    let gate = copy.path().join(".reiny/alive");
    std::fs::create_dir_all(&gate)?;
    std::fs::File::create(copy.path().join(".reiny/owner.lock"))?;
    let record = only_alive_record(real.root.path())?;
    std::fs::copy(&record, gate.join("closes-copied.lock"))?;
    assert_eq!(Driver::stop(copy.path()).output()?.status.code(), Some(1));
    assert!(runs(pid));
    let driver = Driver::new("kill")?;
    let record = std::fs::read_to_string(driver.record())?;
    let (before, after) = record.rsplit_once(')').context("stat")?;
    let mut fields: Vec<_> = after.split_whitespace().map(str::to_owned).collect();
    fields[19] = (fields[19].parse::<u64>()? + 1).to_string();
    std::fs::write(driver.record(), format!("{before}) {}", fields.join(" ")))?;
    assert_eq!(
        Driver::stop(driver.root.path()).output()?.status.code(),
        Some(1)
    );
    assert!(runs(driver.child.id()));
    Ok(())
}

#[test]
fn broken_record_does_not_keep_another_driver_running_through_symlink() -> Result<()> {
    if !isolated("cleanup::broken_record_does_not_keep_another_driver_running_through_symlink")? {
        return Ok(());
    }
    let driver = Driver::new("term")?;
    std::fs::create_dir(driver.root.path().join(".reiny/alive/broken.lock"))?;
    let alias = driver.root.path().join("alias");
    std::os::unix::fs::symlink(driver.root.path(), &alias)?;
    let output = Driver::stop(&alias).output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("broken.lock"));
    driver.ended(&output, "SIGTERM")
}

#[test]
fn answered_stop_with_contended_lock_preserves_status() -> Result<()> {
    let real = Deployment::new("lingers", "report")?;
    real.applied()?;
    let path = real.root.path().join(".reiny/owner.lock");
    std::fs::rename(&path, path.with_extension("old"))?;
    let replacement = std::fs::File::create(path)?;
    replacement.try_lock()?;
    let stop = Driver::stop(real.root.path()).output()?;
    assert_answered_stop(&stop)?;
    let warning = String::from_utf8_lossy(&stop.stderr);
    assert!(
        warning.contains("lock") || warning.contains("could not finish checking"),
        "{stop:?}"
    );
    Ok(())
}
