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
if mode in ('mark', 'guard'):
    def parked(*_):
        pathlib.Path('term-mark').touch()
        if mode == 'mark':
            time.sleep(.5)
            pathlib.Path('cleanup-mark').touch()
        sys.exit(0)
    signal.signal(signal.SIGTERM, parked)
if mode == 'guard':
    pid = os.fork()
    if not pid:
        import fcntl
        os.setsid()
        lock = open('.reiny/alive/drive-test.lock', 'a')
        fcntl.flock(lock, fcntl.LOCK_EX)
        pathlib.Path('guard-ready').touch()
        deadline = time.monotonic() + 7
        while not pathlib.Path('term-mark').exists() and time.monotonic() < deadline:
            time.sleep(.02)
        time.sleep(1)
        pathlib.Path('guard-finished').touch()
        sys.exit(0)
    pathlib.Path('forked').write_text(str(pid))
    while not pathlib.Path('guard-ready').exists():
        time.sleep(.01)
if mode == 'thread-z':
    import ctypes, threading
    def drive():
        while True:
            pathlib.Path('tick').touch()
            time.sleep(.025)
    threading.Thread(target=drive, daemon=True).start()
if mode.startswith('host-'):
    def host_term(*_):
        pathlib.Path('term-mark').touch()
        if mode == 'host-natural':
            sys.exit(1)
    signal.signal(signal.SIGTERM, host_term)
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
if mode == 'thread-z':
    ctypes.CDLL(None).pthread_exit(None)
if mode == 'race':
    while not pathlib.Path('park').exists():
        time.sleep(.002)
    forked = os.fork()
    if forked:
        pathlib.Path('forked').write_text(str(forked))
        sys.exit(0)
if mode in ('natural', 'host-natural'):
    while not pathlib.Path('park').exists():
        time.sleep(.02)
    if mode == 'host-natural':
        time.sleep(4.5)
        pathlib.Path('host-end').touch()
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
        driver.record_child()?;
        Ok(driver)
    }
    fn record_child(&self) -> Result<()> {
        let pid = self.child.id();
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
        let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
        let ns = std::fs::read_link("/proc/self/ns/pid")?;
        std::fs::write(
            self.record(),
            format!("reiny-gate 1\n{}\n{}\n{stat}", boot.trim(), ns.display()),
        )?;
        Ok(())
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

#[test]
fn a_zombie_leader_with_working_threads_is_named() -> Result<()> {
    if !isolated("cleanup::a_zombie_leader_with_working_threads_is_named")? {
        return Ok(());
    }
    let driver = Driver::new("thread-z")?;
    let pid = driver.child.id();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
        let (_, fields) = stat.rsplit_once(')').context("stat")?;
        let mut fields = fields.split_whitespace();
        if fields.next() == Some("Z")
            && fields.nth(16).context("thread count")?.parse::<u32>()? >= 2
        {
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "leader did not become a zombie while its driver ran"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let stop = Driver::stop(driver.root.path()).output()?;
    assert_eq!(stop.status.code(), Some(1), "{stop:?}");
    assert!(
        String::from_utf8_lossy(&stop.stderr).contains(&format!("pid {pid} ")),
        "{stop:?}"
    );
    Ok(())
}

#[test]
fn slow_first_look_still_gives_the_driver_term() -> Result<()> {
    if !isolated("cleanup::slow_first_look_still_gives_the_driver_term")? {
        return Ok(());
    }
    let driver = Driver::new("mark")?;
    let path = driver.root.path();
    let source = path.join("slow.c");
    let shim = path.join("slow.so");
    std::fs::write(
        &source,
        r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
ssize_t read(int fd, void *buf, size_t len) {
    static _Thread_local int delayed;
    if (!delayed) {
        char name[16], ref[48], path[4096];
        pthread_getname_np(pthread_self(), name, sizeof(name));
        if (!strcmp(name, "reiny-stop-look")) {
            snprintf(ref, sizeof(ref), "/proc/self/fd/%d", fd);
            ssize_t n = readlink(ref, path, sizeof(path)-1);
            if (n > 0) {
                path[n] = 0;
                if (strstr(path, "/.reiny/alive/")) { delayed = 1; usleep(4150000); }
            }
        }
    }
    ssize_t (*next)(int, void *, size_t) = dlsym(RTLD_NEXT, "read");
    return next(fd, buf, len);
}
"#,
    )?;
    let compile = Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .arg(&shim)
        .arg(source)
        .output()?;
    ensure!(
        compile.status.success(),
        "compile the slow read fixture: {compile:?}"
    );
    let stop = Driver::stop(path).env("LD_PRELOAD", shim).output()?;
    assert!(
        path.join("term-mark").exists(),
        "driver never received TERM: {stop:?}"
    );
    // The remaining budget is shorter than this driver's cleanup, so stop must not
    // skip the TERM grace or extend its own deadline to send a KILL.
    assert_eq!(stop.status.code(), Some(1), "{stop:?}");
    let deadline = Instant::now() + Duration::from_secs(1);
    while !path.join("cleanup-mark").exists() {
        ensure!(
            Instant::now() < deadline && runs(driver.child.id()),
            "driver could not finish cleanup: {stop:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

#[test]
fn a_guard_can_finish_after_the_driver_ends() -> Result<()> {
    if !isolated("cleanup::a_guard_can_finish_after_the_driver_ends")? {
        return Ok(());
    }
    let driver = Driver::new("guard")?;
    let stop = Driver::stop(driver.root.path()).output()?;
    assert!(stop.status.success(), "{stop:?}");
    assert!(
        driver.root.path().join("guard-finished").exists(),
        "guard did not finish: {stop:?}"
    );
    driver.ended(&stop, "by itself")
}

#[test]
fn answered_stop_does_not_warn_about_a_child_already_ending() -> Result<()> {
    if !isolated("cleanup::answered_stop_does_not_warn_about_a_child_already_ending")? {
        return Ok(());
    }
    let real = Deployment::new("lingers", "report")?;
    real.applied()?;
    let driver = Driver::new("natural")?;
    let root = real.root.path();
    std::fs::copy(
        driver.record(),
        root.join(".reiny/alive/transient-test.lock"),
    )?;
    let control = root.join(".reiny/control.json");
    let park = driver.root.path().join("park");
    let stop = std::thread::scope(|scope| {
        scope.spawn(move || {
            let end = Instant::now() + Duration::from_secs(5);
            while control.exists() && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(5));
            }
            std::thread::sleep(Duration::from_millis(150));
            let _ = std::fs::write(park, "");
        });
        let mut command = Driver::stop(root);
        if let Some(reference) = std::env::var_os("REINY_REFERENCE_STOP") {
            command = Command::new(reference);
            command
                .args(["stop", "--json"])
                .arg(root)
                .env("TMPDIR", root);
        }
        command.output()
    })?;
    assert_answered_stop(&stop)?;
    let said = String::from_utf8_lossy(&stop.stderr);
    assert!(!said.contains("may still drive hardware"), "{said}");
    Ok(())
}

#[test]
fn stop_rechecks_after_an_unverified_driver_forks_and_exits() -> Result<()> {
    if !isolated("cleanup::stop_rechecks_after_an_unverified_driver_forks_and_exits")? {
        return Ok(());
    }
    let driver = Driver::new("race")?;
    let root = tempfile::tempdir()?;
    let alive = root.path().join(".reiny/alive");
    std::fs::create_dir_all(&alive)?;
    std::fs::File::create(root.path().join(".reiny/owner.lock"))?;
    std::fs::copy(driver.record(), alive.join("race-test.lock"))?;
    let c = root.path().join("race.c");
    let so = root.path().join("race.so");
    // At the first per-process verification after TERM time, the group was just seen.
    // Make its unverified leader fork and exit before the completion check reads it.
    std::fs::write(
        &c,
        r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
ssize_t read(int fd, void *buf, size_t size) {
    ssize_t (*real)(int, void *, size_t) = dlsym(RTLD_NEXT, "read");
    static _Thread_local struct timespec start;
    static _Thread_local int reads, fired;
    char name[16], link[64], path[2048];
    pthread_getname_np(pthread_self(), name, sizeof(name));
    if (strcmp(name, "reiny-stop-look") || fired) return real(fd, buf, size);
    snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof(path)-1);
    if (n < 0) return real(fd, buf, size);
    path[n] = 0;
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    if (strstr(path, "/.reiny/alive/")) {
        if (!start.tv_sec) start = now;
        reads = 0;
    }
    double ms = (now.tv_sec - start.tv_sec) * 1000. + (now.tv_nsec - start.tv_nsec) / 1e6;
    ssize_t result = real(fd, buf, size);
    if (result > 0 && !strcmp(path, getenv("RACE_STAT")) && ++reads == 2 && ms >= 2000.) {
        fired = 1;
        int mark = open(getenv("RACE_PARK"), O_CREAT | O_WRONLY, 0600);
        if (mark >= 0) close(mark);
        for (int i = 0; i < 100; ++i) {
            char stat[4096];
            int own = open(path, O_RDONLY);
            ssize_t count = real(own, stat, sizeof(stat)-1);
            close(own);
            if (count > 0) {
                stat[count] = 0;
                char *end = strrchr(stat, ')');
                if (end && end[2] == 'Z') break;
            }
            usleep(2000);
        }
    }
    return result;
}
"#,
    )?;
    let compile = Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .arg(&so)
        .arg(c)
        .output()?;
    ensure!(
        compile.status.success(),
        "compile the race fixture: {compile:?}"
    );
    let mut cmd = Driver::stop(root.path());
    if let Some(reference) = std::env::var_os("REINY_REFERENCE_STOP") {
        cmd = Command::new(reference);
        cmd.args(["stop", "--json"])
            .arg(root.path())
            .env("TMPDIR", root.path());
    }
    let stop = cmd
        .env("LD_PRELOAD", so)
        .env("RACE_STAT", format!("/proc/{}/stat", driver.child.id()))
        .env("RACE_PARK", driver.root.path().join("park"))
        .output()?;
    let child: u32 = std::fs::read_to_string(driver.root.path().join("forked"))?.parse()?;
    assert!(runs(child));
    assert_eq!(stop.status.code(), Some(1), "{stop:?}");
    let said = String::from_utf8_lossy(&stop.stderr);
    assert!(said.contains(&format!("pid {child} ")), "{said}");
    Ok(())
}

// A hosted owner persists the host map with no PID before the first spawn.
fn hosted_leftover(mode: &str) -> Result<Driver> {
    let host = Driver::new(mode)?;
    let root = host.root.path();
    let state = serde_json::json!({
        "version": 5, "root": root, "deployment": "cell", "domain": "cell",
        "owner_generation": "dead-owner", "owner_pid": 1, "owner_alive": true,
        "revision": 1, "phase": "starting", "modules": {},
        "component_hosts": {"drive": {
            "pid": null, "generation": 0, "graph_generation": 0,
            "desired_fingerprint": "fixture", "phase": "authenticating", "cleanup_errors": []
        }}
    });
    std::fs::write(root.join(".reiny/state.json"), serde_json::to_vec(&state)?)?;
    assert!(
        !reiny_launch::last_status(root)?
            .context("missing hosted state")?
            .component_hosts
            .is_empty()
    );
    Ok(host)
}

#[test]
fn hosted_stop_leaves_time_for_cleanup() -> Result<()> {
    if !isolated("cleanup::hosted_stop_leaves_time_for_cleanup")? {
        return Ok(());
    }
    let host = hosted_leftover("host-natural")?;
    let root = host.root.path();
    let stop = Driver::stop(root).spawn()?;
    host.observed_lock()?;
    std::fs::File::create(root.join("park"))?;
    let output = stop.wait_with_output()?;
    assert!(output.status.success(), "{output:?}");
    assert!(!root.join("term-mark").exists(), "{output:?}");
    assert!(root.join("host-end").exists(), "{output:?}");
    host.ended(&output, "by itself")
}

#[test]
fn hosted_stop_escalates_at_host_deadlines() -> Result<()> {
    if !isolated("cleanup::hosted_stop_escalates_at_host_deadlines")? {
        return Ok(());
    }
    let mut host = hosted_leftover("host-stuck")?;
    let root = host.root.path();
    let started = Instant::now();
    let stop = Driver::stop(root).spawn()?;
    while !root.join("term-mark").exists() {
        ensure!(
            started.elapsed() < Duration::from_secs(10),
            "host did not receive TERM"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let term = started.elapsed().as_secs_f64();
    while host.child.try_wait()?.is_none() {
        ensure!(
            started.elapsed() < Duration::from_secs(10),
            "host did not exit"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let kill = started.elapsed().as_secs_f64();
    let output = stop.wait_with_output()?;
    eprintln!("host stop: TERM {term:.3} s, KILL {kill:.3} s");
    assert!(output.status.success(), "{output:?}");
    host.ended(&output, "SIGKILL")?;
    assert!((5.0..6.0).contains(&term), "TERM at {term:.3} s");
    assert!((7.0..8.0).contains(&kill), "KILL at {kill:.3} s");
    Ok(())
}
