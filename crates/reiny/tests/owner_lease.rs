//! What `run_with` and `ModuleContext::open` promise a module whose deployment owner dies: its
//! shutdown is requested, and the process ends two seconds later if it has not. Every case runs
//! in a child process (this test binary re-executed with `LEASE_MODE`); the parent stands for
//! the owner and holds the only write end of the pipe, which the kernel closes when it dies.

#![cfg(unix)]
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    // One list of what a child process of these tests can be.
    clippy::too_many_lines
)]

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use reiny::bindings::{MODULE_BINDINGS_VERSION, ModuleBindings};
use reiny::engine::Local;
use reiny::{ModuleContext, RuntimeOptions, run_with};
use reiny_core::bindings::PortDelegation;

const MODE: &str = "LEASE_MODE";
const LEASE: &str = "REINY_OWNER_LEASE";
const PATIENCE: Duration = Duration::from_secs(10);
/// Longer than the grace, so that a module still running then is left alone.
const SETTLED: Duration = Duration::from_secs(3);
/// Below this are the numbers a program gets for its own files, and so may close twice.
#[cfg(target_os = "linux")]
const OWN_FILES: i32 = 100;

fn options() -> RuntimeOptions {
    RuntimeOptions::new("m", Arc::new(Local::new()))
        .with_domain("lease".into())
        .with_bindings(ModuleBindings {
            version: MODULE_BINDINGS_VERSION,
            namespace: "m".into(),
            endpoint_namespace: "m".into(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
            children: BTreeMap::new(),
            executables: Vec::new(),
        })
        .without_tracing()
        .without_module_report()
}

/// A module with one owned child, whose program the parent put into the bundle directory.
fn host_options() -> RuntimeOptions {
    let mut options = options();
    let bindings = options.module_bindings.as_mut().unwrap();
    bindings.executables.push("driver".into());
    bindings.children.insert(
        "driver".into(),
        PortDelegation {
            inputs: Vec::new(),
            outputs: Vec::new(),
        },
    );
    options
}

fn say(line: &str) {
    eprintln!("LEASE-TEST {line}");
}

/// The descriptor number the variable names.
fn named_descriptor() -> i32 {
    let value = std::env::var(LEASE).unwrap();
    value.split(':').next().unwrap().parse().unwrap()
}

/// An `atexit` handler that never returns, as a driver library's or a C++ destructor's may.
fn block_at_exit() {
    extern "C" fn forever() {
        loop {
            std::thread::sleep(Duration::from_secs(60));
        }
    }
    // SAFETY: an ordinary function that lives as long as the program.
    assert_eq!(unsafe { libc::atexit(forever) }, 0);
}

/// Every number that names the owner's pipe.
fn lease_numbers() -> Vec<i32> {
    let value = std::env::var(LEASE).unwrap();
    let (_, pipe) = value.split_once(':').unwrap();
    (3..4096)
        .filter(|number| {
            // SAFETY: `fstat` only writes into the zeroed struct, or fails for a closed number.
            let mut found: libc::stat = unsafe { std::mem::zeroed() };
            // SAFETY: as above.
            let open = unsafe { libc::fstat(*number, &raw mut found) } == 0;
            open && format!("{}:{}", found.st_dev, found.st_ino) == pipe
        })
        .collect()
}

/// Put an ended pipe on every number that names the owner's pipe, as a program does that
/// reuses numbers it takes for its own.
fn replace_the_lease_descriptors() {
    let (read, write) = std::io::pipe().unwrap();
    drop(write);
    for number in lease_numbers() {
        // SAFETY: both are open descriptors; `dup2` replaces `number` atomically.
        assert_eq!(unsafe { libc::dup2(read.as_raw_fd(), number) }, number);
    }
}

/// Close `numbers`, whoever owns them, as a program does that closes what it takes for its own.
/// The watcher is waited for first, so that the close hits a `read` that is under way, as in a
/// program that has run for a while. Returns that thread.
#[cfg(target_os = "linux")]
fn close_while_watched(numbers: &[i32]) -> i32 {
    let watcher = wait_for_the_read(&lease_numbers());
    for number in numbers {
        // SAFETY: the number is open, and what owns it never closes it again.
        assert_eq!(unsafe { libc::close(*number) }, 0);
    }
    watcher
}

/// A second `close` of a number the program had itself: only a low one can be hit.
#[cfg(target_os = "linux")]
fn stray_close() -> i32 {
    let mut numbers = lease_numbers();
    numbers.retain(|number| *number < OWN_FILES);
    close_while_watched(&numbers)
}

/// Open and close files for good, several at a time so that every free low number is taken.
/// Reading one of them ends at once.
#[cfg(target_os = "linux")]
fn reuse_closed_numbers() {
    std::thread::spawn(|| {
        loop {
            drop([(); 4].map(|()| File::open("/dev/null").unwrap()));
        }
    });
    std::thread::sleep(Duration::from_millis(20));
}

/// Say on which numbers the pipe is, then serve.
fn serve_and_say_numbers() {
    run_with(options(), |cloudy| async move {
        say(&format!("numbers {:?}", lease_numbers()));
        cloudy.shutdown().await;
        say("shutdown");
        Ok(())
    })
    .expect("clean exit");
}

/// The thread that is inside `read` on one of `numbers`, once there is one.
#[cfg(target_os = "linux")]
fn wait_for_the_read(numbers: &[i32]) -> i32 {
    let reads = |task: std::fs::DirEntry| {
        let syscall = std::fs::read_to_string(task.path().join("syscall")).ok()?;
        let mut fields = syscall.split_ascii_whitespace();
        let read = fields.next() == Some(&libc::SYS_read.to_string());
        let number = i32::from_str_radix(fields.next()?.trim_start_matches("0x"), 16).ok()?;
        (read && numbers.contains(&number))
            .then(|| task.file_name().to_str()?.parse().ok())
            .flatten()
    };
    let deadline = Instant::now() + PATIENCE;
    loop {
        let tasks = std::fs::read_dir("/proc/self/task").unwrap();
        if let Some(thread) = tasks.filter_map(Result::ok).find_map(reads) {
            return thread;
        }
        assert!(Instant::now() < deadline, "the watcher does not read");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Interrupt a `read` with a handled signal that restarts it, as `SIGCHLD` or a library's
/// timer can: the kernel then looks the number up again.
#[cfg(target_os = "linux")]
fn restart_the_read(thread: i32) {
    extern "C" fn ignore(_: libc::c_int) {}
    // SAFETY: all-zero bytes are a valid `sigaction`.
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    action.sa_sigaction = ignore as *const () as usize;
    action.sa_flags = libc::SA_RESTART;
    // SAFETY: an empty function that lives as long as the program.
    let installed =
        unsafe { libc::sigaction(libc::SIGUSR1, &raw const action, std::ptr::null_mut()) };
    assert_eq!(installed, 0);
    // SAFETY: a thread of this process.
    let sent = unsafe { libc::syscall(libc::SYS_tgkill, libc::getpid(), thread, libc::SIGUSR1) };
    assert_eq!(sent, 0);
}

fn serve_until_shutdown() {
    run_with(options(), |cloudy| async move {
        say("up");
        cloudy.shutdown().await;
        say("shutdown");
        Ok(())
    })
    .expect("clean exit");
}

/// The child-process side. A no-op when the suite runs normally.
#[test]
fn helper() {
    let Ok(mode) = std::env::var(MODE) else {
        return;
    };
    match mode.as_str() {
        "cooperative" => serve_until_shutdown(),
        "stopping" => run_with(options(), |cloudy| async move {
            // As after a `@stop`, with a cleanup that takes a while.
            cloudy.shutdown_now();
            say("up");
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(())
        })
        .expect("run"),
        "ignores-shutdown" => run_with(options(), |cloudy| async move {
            say("up");
            cloudy.shutdown().await;
            say("shutdown");
            std::future::pending::<()>().await;
            Ok(())
        })
        .expect("never returns"),
        "own-runtime" => {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let _cloudy = ModuleContext::open(options()).await.unwrap();
                say("up");
                // A program that never looks at the shutdown.
                std::future::pending::<()>().await;
            });
        }
        "reused-number" => {
            // What `multiprocessing` with `spawn` does: the number now names another pipe.
            let number = named_descriptor();
            let (read, write) = std::io::pipe().unwrap();
            // SAFETY: both are open descriptors; `dup2` replaces `number` atomically.
            assert_eq!(unsafe { libc::dup2(read.as_raw_fd(), number) }, number);
            drop(write);
            serve_until_shutdown();
            // SAFETY: `F_GETFD` only reads the flags of an open descriptor.
            let flags = unsafe { libc::fcntl(number, libc::F_GETFD) };
            assert_eq!(flags & libc::FD_CLOEXEC, 0, "the other file was touched");
        }
        "owned-child" => run_with(host_options(), |cloudy| async move {
            let runtime = tempfile::tempdir()?;
            let mut command = tokio::process::Command::new(cloudy.artifact("driver")?);
            let mut child = cloudy.spawn_owned_child("driver", &mut command, runtime.path())?;
            child.wait().await?;
            say("up");
            Ok(())
        })
        .expect("clean exit"),
        "starts-a-program" => run_with(options(), |cloudy| async move {
            let value = std::env::var(LEASE).unwrap();
            let script = format!(
                "for f in /proc/self/fd/*; do [ \"$(stat -L -c %d:%i $f 2>/dev/null)\" = {} ] \
                 && found=1; done; [ \"$found\" ] && echo inherited || echo closed",
                value.split_once(':').unwrap().1
            );
            let output = Command::new("/bin/sh").args(["-c", &script]).output()?;
            say(String::from_utf8_lossy(&output.stdout).trim());
            say("up");
            cloudy.shutdown().await;
            say("shutdown");
            Ok(())
        })
        .expect("clean exit"),
        "blocking-atexit-ignores" => {
            block_at_exit();
            run_with(options(), |cloudy| async move {
                say("up");
                cloudy.shutdown().await;
                std::future::pending::<()>().await;
                Ok(())
            })
            .expect("never returns");
        }
        "blocking-atexit-returns" => {
            block_at_exit();
            serve_until_shutdown();
        }
        "owner-already-gone" => {
            let error = run_with(options(), |_| async {
                say("main ran");
                Ok(())
            })
            .expect_err("opened for an owner that is gone");
            say(&format!("{error:#}"));
        }
        "nonblocking" => {
            // SAFETY: changes only the status flags, which the SDK's duplicate shares.
            unsafe { libc::fcntl(named_descriptor(), libc::F_SETFL, libc::O_NONBLOCK) };
            serve_until_shutdown();
        }
        "late-context" => {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let first = ModuleContext::open(options()).await.unwrap();
                say("up");
                first.shutdown().await;
                assert!(ModuleContext::open(options()).await.is_err());
                say("second refused");
            });
        }
        "two-contexts" => {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let first = ModuleContext::open(options()).await.unwrap();
                let second = ModuleContext::open(options()).await.unwrap();
                say("up");
                first.shutdown().await;
                say("first");
                second.shutdown().await;
                say("second");
            });
        }
        "number-replaced" => run_with(options(), |cloudy| async move {
            replace_the_lease_descriptors();
            say("up");
            cloudy.shutdown().await;
            say("shutdown");
            Ok(())
        })
        .expect("clean exit"),
        "where-is-it" => serve_and_say_numbers(),
        "many-files" => {
            let files: Vec<File> = (0..1100)
                .map(|_| File::open("/dev/null").unwrap())
                .collect();
            serve_and_say_numbers();
            drop(files);
        }
        "top-taken" => {
            let null = File::open("/dev/null").unwrap();
            for number in 200..256 {
                // SAFETY: `null` is open; nothing else owns a number this high.
                assert_eq!(unsafe { libc::dup2(null.as_raw_fd(), number) }, number);
            }
            serve_and_say_numbers();
        }
        #[cfg(target_os = "linux")]
        "stray-close" => run_with(options(), |cloudy| async move {
            stray_close();
            say("up");
            cloudy.shutdown().await;
            say("shutdown");
            Ok(())
        })
        .expect("clean exit"),
        #[cfg(target_os = "linux")]
        "stray-close-late-context" => {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let first = ModuleContext::open(options()).await.unwrap();
                stray_close();
                say("up");
                first.shutdown().await;
                assert!(ModuleContext::open(options()).await.is_err());
                say("second refused");
            });
        }
        #[cfg(target_os = "linux")]
        "stray-close-files-signal" | "stray-close-files" => {
            run_with(options(), |cloudy| async move {
                let watcher = stray_close();
                reuse_closed_numbers();
                if std::env::var(MODE).is_ok_and(|mode| mode.ends_with("signal")) {
                    restart_the_read(watcher);
                }
                say("up");
                cloudy.shutdown().await;
                say("shutdown");
                Ok(())
            })
            .expect("clean exit");
        }
        #[cfg(target_os = "linux")]
        "every-number-closed" => run_with(options(), |cloudy| async move {
            close_while_watched(&lease_numbers());
            say("up");
            cloudy.shutdown().await;
            say("shutdown");
            Ok(())
        })
        .expect("clean exit"),
        #[cfg(target_os = "linux")]
        "number-replaced-then-signalled" => run_with(options(), |cloudy| async move {
            let watcher = wait_for_the_read(&lease_numbers());
            replace_the_lease_descriptors();
            restart_the_read(watcher);
            say("up");
            cloudy.shutdown().await;
            say("shutdown");
            Ok(())
        })
        .expect("clean exit"),
        "ended-pipe-then-context" => {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let _first = ModuleContext::open(options()).await.unwrap();
                replace_the_lease_descriptors();
                ModuleContext::open(options()).await.unwrap();
                say("second opened");
            });
        }
        #[cfg(target_os = "linux")]
        "high-numbers-closed" => run_with(host_options(), |cloudy| async move {
            let mut numbers = lease_numbers();
            numbers.retain(|number| *number >= OWN_FILES);
            close_while_watched(&numbers);
            let runtime = tempfile::tempdir()?;
            let mut command = tokio::process::Command::new(cloudy.artifact("driver")?);
            match cloudy.spawn_owned_child("driver", &mut command, runtime.path()) {
                Ok(_) => say("spawned"),
                Err(error) => say(&format!("not spawned: {error:#}")),
            }
            say("up");
            cloudy.shutdown().await;
            say("shutdown");
            Ok(())
        })
        .expect("clean exit"),
        other => panic!("unknown mode {other}"),
    }
}

struct Module {
    child: Child,
    lines: mpsc::Receiver<String>,
    seen: Vec<String>,
    mode: String,
    /// Everything else on stderr.
    warnings: mpsc::Receiver<String>,
}

impl Module {
    /// Start a module the way the owner does and return the only write end of its lease.
    fn spawn(mode: &str) -> (Self, std::io::PipeWriter) {
        let (read, write) = std::io::pipe().unwrap();
        (Self::spawn_reading(mode, read), write)
    }

    fn spawn_reading(mode: &str, read: std::io::PipeReader) -> Self {
        Self::spawn_in(mode, read, None)
    }

    fn spawn_in(mode: &str, read: std::io::PipeReader, bundle: Option<&Path>) -> Self {
        Self::start(mode, read, bundle, None, (None, None))
    }

    /// Start a module with `limit` as its soft limit of open files and, if given, the pipe on
    /// `number`, as an owned child gets it.
    fn spawn_limited(
        mode: &str,
        limit: libc::rlim_t,
        number: Option<i32>,
    ) -> (Self, std::io::PipeWriter) {
        let (read, write) = std::io::pipe().unwrap();
        let module = Self::start(mode, read, None, None, (Some(limit), number));
        (module, write)
    }

    /// Start a module whose variable names `pipe` as device and inode.
    fn spawn_naming(mode: &str, read: std::io::PipeReader, pipe: &str) -> Self {
        Self::start(mode, read, None, Some(pipe), (None, None))
    }

    fn start(
        mode: &str,
        read: std::io::PipeReader,
        bundle: Option<&Path>,
        named: Option<&str>,
        (limit, at): (Option<libc::rlim_t>, Option<i32>),
    ) -> Self {
        let read = File::from(OwnedFd::from(read));
        let pipe = read.metadata().unwrap();
        let end = read.as_raw_fd();
        let number = at.unwrap_or(end);
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "helper", "--nocapture", "--test-threads=1"])
            .env(MODE, mode)
            .env(
                LEASE,
                named.map_or_else(
                    || format!("{number}:{}:{}", pipe.dev(), pipe.ino()),
                    |named| format!("{number}:{named}"),
                ),
            )
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if let Some(bundle) = bundle {
            command.env("REINY_BUNDLE_DIR", bundle);
        }
        // SAFETY: these calls are async-signal-safe, and `read` is open until after the spawn.
        unsafe {
            command.pre_exec(move || {
                let placed = if number == end {
                    libc::fcntl(number, libc::F_SETFD, 0)
                } else {
                    libc::dup2(end, number)
                };
                if placed == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                if let Some(soft) = limit {
                    let mut found: libc::rlimit = std::mem::zeroed();
                    if libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut found) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    found.rlim_cur = soft;
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &raw const found) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
        let mut child = command.spawn().unwrap();
        let stderr = child.stderr.take().unwrap();
        let (sender, lines) = mpsc::channel();
        let (other, warnings) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                let _ = match line.strip_prefix("LEASE-TEST ") {
                    Some(said) => sender.send(said.to_owned()),
                    None => other.send(line),
                };
            }
        });
        Self {
            child,
            lines,
            seen: Vec::new(),
            mode: mode.to_owned(),
            warnings,
        }
    }

    /// The numbers the module said the pipe is on.
    fn numbers(&mut self) -> Vec<i32> {
        self.wait_for("numbers ");
        let line = self
            .seen
            .iter()
            .find(|line| line.starts_with("numbers "))
            .unwrap();
        line["numbers ".len()..]
            .trim_matches(['[', ']'])
            .split(", ")
            .map(|number| number.parse().unwrap())
            .collect()
    }

    /// Stop the process as a shell, a debugger or `docker pause` does, and let it go on.
    #[cfg(target_os = "linux")]
    fn stop_and_continue(&self) {
        let pid = libc::pid_t::try_from(self.child.id()).unwrap();
        let mut status = 0;
        // SAFETY: signals and waits for our own child; `WUNTRACED` does not reap it.
        unsafe {
            assert_eq!(libc::kill(pid, libc::SIGSTOP), 0);
            assert_eq!(libc::waitpid(pid, &raw mut status, libc::WUNTRACED), pid);
            assert!(libc::WIFSTOPPED(status), "{status}");
            assert_eq!(libc::kill(pid, libc::SIGCONT), 0);
        }
    }

    fn wait_for(&mut self, wanted: &str) {
        while !self.seen.iter().any(|line| line.starts_with(wanted)) {
            match self.lines.recv_timeout(PATIENCE) {
                Ok(line) => self.seen.push(line),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let report = self.report();
                    panic!("timed out after {PATIENCE:?} waiting for {wanted:?}; {report}")
                }
                // Its stderr is closed: it is ending or has ended.
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    let _ = self.ended_within(PATIENCE);
                    let report = self.report();
                    panic!("the module ended before it said {wanted:?}; {report}")
                }
            }
        }
    }

    fn ended_within(&mut self, patience: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + patience;
        loop {
            let status = self.child.try_wait().unwrap();
            if status.is_some() || Instant::now() >= deadline {
                return status;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Which module this is, whether it runs, and all it wrote to stderr.
    fn report(&mut self) -> String {
        let status = self.child.try_wait().unwrap().map_or_else(
            || "still running".to_owned(),
            |status| format!("ended with {status}"),
        );
        self.seen.extend(self.lines.try_iter());
        format!(
            "mode {:?}, {status}, said {:?}, other stderr {:?}",
            self.mode,
            self.seen,
            self.warnings.try_iter().collect::<Vec<_>>()
        )
    }

    fn exit(&mut self) -> ExitStatus {
        if let Some(status) = self.ended_within(PATIENCE) {
            return status;
        }
        let report = self.report();
        panic!("timed out after {PATIENCE:?} waiting for the module to exit; {report}")
    }

    fn still_running_after(&mut self, wait: Duration) {
        std::thread::sleep(wait);
        if self.child.try_wait().unwrap().is_some() {
            let report = self.report();
            panic!("the module stopped although it should go on; {report}");
        }
    }
}

impl Drop for Module {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn a_module_stops_cooperatively_when_its_owner_is_gone() {
    let (mut module, owner) = Module::spawn("cooperative");
    module.wait_for("up");
    let gone = Instant::now();
    drop(owner);
    module.wait_for("shutdown");
    assert!(module.exit().success());
    assert!(
        gone.elapsed() < Duration::from_secs(2),
        "{:?}",
        gone.elapsed()
    );
    let said = said_by_the_sdk(&module);
    assert!(
        said.iter()
            .any(|line| line.contains("could not ask this module to stop")),
        "{said:?}"
    );
}

/// What the SDK wrote for itself: without a log subscriber it warns on stderr.
fn said_by_the_sdk(module: &Module) -> Vec<String> {
    let lines = module.warnings.iter();
    lines.filter(|line| line.starts_with("reiny: ")).collect()
}

/// The owner closes the lease of a module whose answer to `@stop` is late, too. One that got
/// the request has nothing to warn about.
#[test]
fn a_module_that_is_stopping_already_does_not_warn_when_its_lease_ends() {
    let (mut module, owner) = Module::spawn("stopping");
    module.wait_for("up");
    drop(owner);
    assert!(module.exit().success());
    assert_eq!(said_by_the_sdk(&module), Vec::<String>::new());
}

#[test]
fn a_module_that_ignores_shutdown_is_ended_two_seconds_later() {
    for mode in ["ignores-shutdown", "own-runtime"] {
        let (mut module, owner) = Module::spawn(mode);
        module.wait_for("up");
        let gone = Instant::now();
        drop(owner);
        assert_eq!(module.exit().code(), Some(1), "{mode}");
        let took = gone.elapsed();
        assert!(took >= Duration::from_secs(2), "{mode}: {took:?}");
        assert!(took < Duration::from_secs(5), "{mode}: {took:?}");
    }
}

#[test]
fn nothing_happens_while_the_owner_holds_the_pipe() {
    // A stopped or slow owner looks exactly like this: it holds the pipe and says nothing.
    let (mut module, mut owner) = Module::spawn("cooperative");
    module.wait_for("up");
    // Nor does anything written to it count.
    owner.write_all(b"noise").unwrap();
    module.still_running_after(SETTLED);
}

#[test]
fn an_owner_already_gone_at_the_start_fails_the_open() {
    let (read, write) = std::io::pipe().unwrap();
    drop(write);
    let mut module = Module::spawn_reading("owner-already-gone", read);
    module.wait_for("the deployment owner of this module is gone");
    assert!(module.exit().success());
    assert!(!module.seen.iter().any(|line| line == "main ran"));
}

#[test]
fn an_exit_handler_that_never_returns_does_not_keep_the_module() {
    // Once with a main that ignores the shutdown, once with one that returns into the
    // handler.
    for mode in ["blocking-atexit-ignores", "blocking-atexit-returns"] {
        let (mut module, owner) = Module::spawn(mode);
        module.wait_for("up");
        let gone = Instant::now();
        drop(owner);
        assert_eq!(module.exit().code(), Some(1), "{mode}");
        let took = gone.elapsed();
        assert!(took >= Duration::from_secs(2), "{mode}: {took:?}");
        assert!(took < Duration::from_secs(5), "{mode}: {took:?}");
    }
}

#[test]
fn a_nonblocking_pipe_is_still_watched() {
    let (mut module, owner) = Module::spawn("nonblocking");
    module.wait_for("up");
    drop(owner);
    module.wait_for("shutdown");
    assert!(module.exit().success());
}

#[test]
fn a_context_opened_after_the_owner_is_gone_is_refused() {
    let (mut module, owner) = Module::spawn("late-context");
    module.wait_for("up");
    drop(owner);
    module.wait_for("second refused");
    assert!(module.exit().success());
}

#[test]
fn every_context_of_a_process_is_shut_down() {
    let (mut module, owner) = Module::spawn("two-contexts");
    module.wait_for("up");
    drop(owner);
    module.wait_for("first");
    module.wait_for("second");
    assert!(module.exit().success());
}

/// The owner is gone: the module must stop and get to its own cleanup.
fn stops_and_cleans_up(mut module: Module, owner: std::io::PipeWriter) {
    drop(owner);
    module.wait_for("shutdown");
    assert!(module.exit().success());
}

#[test]
fn the_watched_descriptor_has_a_high_number() {
    // 256 is the usual soft limit on macOS, 64 is below any high number of a larger one.
    for (limit, watched) in [(1024, 1000), (256, 250), (64, 62)] {
        let (mut module, owner) = Module::spawn_limited("where-is-it", limit, None);
        let numbers = module.numbers();
        assert!(numbers.contains(&watched), "limit {limit}: {numbers:?}");
        stops_and_cleans_up(module, owner);
    }
}

#[test]
fn a_lease_inherited_above_the_limit_is_taken() {
    // An owned child gets its host's high number and may have a lower limit of its own.
    let (mut module, owner) = Module::spawn_limited("where-is-it", 64, Some(200));
    assert_eq!(module.numbers(), [62, 200]);
    stops_and_cleans_up(module, owner);
}

#[test]
fn a_taken_top_of_the_limit_leaves_a_lower_high_number() {
    let (mut module, owner) = Module::spawn_limited("top-taken", 256, None);
    let numbers = module.numbers();
    assert!(numbers.contains(&125), "{numbers:?}");
    stops_and_cleans_up(module, owner);
}

#[test]
fn a_program_with_many_open_files_is_watched() {
    let (mut module, owner) = Module::spawn_limited("many-files", 4096, None);
    let numbers = module.numbers();
    assert!(numbers.iter().any(|number| *number > 1100), "{numbers:?}");
    stops_and_cleans_up(module, owner);
}

#[cfg(target_os = "linux")]
#[test]
fn a_stray_close_of_a_low_number_does_not_keep_the_module_going() {
    let (mut module, owner) = Module::spawn("stray-close");
    module.wait_for("up");
    stops_and_cleans_up(module, owner);
}

#[cfg(target_os = "linux")]
#[test]
fn a_context_is_refused_after_the_owner_is_gone_although_a_number_was_closed() {
    let (mut module, owner) = Module::spawn("stray-close-late-context");
    module.wait_for("up");
    drop(owner);
    module.wait_for("second refused");
    assert!(module.exit().success());
}

/// The number is closed, taken by files that end at once, and the `read` is restarted.
#[cfg(target_os = "linux")]
#[test]
fn a_stray_close_and_a_restarted_read_stop_nothing_and_the_owner_still_does() {
    for (mode, stopped) in [
        ("stray-close-files-signal", false),
        ("stray-close-files", true),
    ] {
        let (mut module, owner) = Module::spawn(mode);
        module.wait_for("up");
        if stopped {
            module.stop_and_continue();
        }
        module.still_running_after(SETTLED);
        stops_and_cleans_up(module, owner);
    }
}

/// A limit of the design: a program that closes every number, as `closefrom` does, closes the
/// watched one with them, and goes on. Its own descriptors are gone too, so it rarely lives on.
#[cfg(target_os = "linux")]
#[test]
fn closing_every_number_leaves_the_module_running() {
    let (mut module, owner) = Module::spawn("every-number-closed");
    module.wait_for("up");
    drop(owner);
    module.still_running_after(SETTLED);
}

/// Looking at the number before a `read` is not enough: the kernel looks it up again when it
/// restarts one, and the end of the other file would stop a module whose owner is alive.
#[cfg(target_os = "linux")]
#[test]
fn a_read_restarted_on_another_file_stops_nothing() {
    let (mut module, _owner) = Module::spawn("number-replaced-then-signalled");
    module.wait_for("up");
    module.still_running_after(SETTLED);
}

#[test]
fn another_file_put_on_the_number_stops_nothing() {
    let (mut module, mut owner) = Module::spawn("number-replaced");
    module.wait_for("up");
    // Wake the watcher, so that its next read goes to the other file, which has ended. The
    // write fails if the watcher had not begun its first read, which then finds that end.
    drop(owner.write_all(b"noise"));
    module.still_running_after(SETTLED);
}

#[test]
fn a_lease_that_cannot_be_taken_is_said_once() {
    let (read, owner) = std::io::pipe().unwrap();
    // The number is right, the pipe it should name is not.
    let mut module = Module::spawn_naming("two-contexts", read, "0:0");
    module.wait_for("up");
    drop(owner);
    module.still_running_after(Duration::from_millis(500));
    let warnings = module
        .warnings
        .try_iter()
        .filter(|line| line.contains("cannot watch the deployment owner"))
        .count();
    assert_eq!(warnings, 1);
}

#[test]
fn a_descriptor_number_that_names_another_file_is_ignored() {
    let (mut module, owner) = Module::spawn("reused-number");
    module.wait_for("up");
    drop(owner);
    module.still_running_after(SETTLED);
}

#[cfg(target_os = "linux")]
#[test]
fn an_owned_child_gets_the_lease() {
    use std::os::unix::fs::PermissionsExt;

    let bundle = tempfile::tempdir().unwrap();
    let driver = bundle.path().join("driver");
    // Says whether the number it was told is the pipe it was told.
    let script = bundle.path().join("driver.sh");
    std::fs::write(
        &script,
        "#!/bin/sh\n\
         found=$(stat -L -c %d:%i /proc/self/fd/${REINY_OWNER_LEASE%%:*})\n\
         [ \"$found\" = \"${REINY_OWNER_LEASE#*:}\" ] && \
         echo \"LEASE-TEST child-has-it-on ${REINY_OWNER_LEASE%%:*}\" >&2\n",
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    // A subprocess copy keeps this process from holding a write descriptor at exec.
    assert!(
        Command::new("cp")
            .arg("-p")
            .args([&script, &driver])
            .status()
            .unwrap()
            .success()
    );
    let (read, owner) = std::io::pipe().unwrap();
    let limits = (Some(1024), None);
    let mut module = Module::start("owned-child", read, Some(bundle.path()), None, limits);
    module.wait_for("child-has-it-on 1000");
    module.wait_for("up");
    drop(owner);
}

#[cfg(target_os = "linux")]
#[test]
fn a_program_the_module_starts_does_not_get_the_lease() {
    let (mut module, owner) = Module::spawn("starts-a-program");
    module.wait_for("up");
    assert!(
        module.seen.iter().any(|line| line == "closed"),
        "{:?}",
        module.seen
    );
    drop(owner);
    assert!(module.exit().success());
}

/// The end of another file on our number is not the owner's, for `open` either.
#[test]
fn an_ended_pipe_on_the_number_does_not_refuse_a_context() {
    let (mut module, _owner) = Module::spawn("ended-pipe-then-context");
    module.wait_for("second opened");
    assert!(module.exit().success());
}

/// The limit of the design where it differs from 0.12.0: the watched number is a high one, so
/// closing only those loses it.
#[cfg(target_os = "linux")]
#[test]
fn closing_the_high_numbers_keeps_the_module_running_and_refuses_an_owned_child() {
    use std::os::unix::fs::PermissionsExt;

    let bundle = tempfile::tempdir().unwrap();
    let script = bundle.path().join("driver.sh");
    let driver = bundle.path().join("driver");
    std::fs::write(&script, "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    // A subprocess copy keeps this process from holding a write descriptor at exec.
    assert!(
        Command::new("cp")
            .arg("-p")
            .args([&script, &driver])
            .status()
            .unwrap()
            .success()
    );
    let (read, owner) = std::io::pipe().unwrap();
    let limits = (Some(1024), None);
    let mut module = Module::start(
        "high-numbers-closed",
        read,
        Some(bundle.path()),
        None,
        limits,
    );
    module.wait_for("up");
    assert!(
        module
            .seen
            .iter()
            .any(|line| line.starts_with("not spawned: ")
                && line.contains("closed the descriptor of the deployment owner's pipe")),
        "{:?}",
        module.seen
    );
    drop(owner);
    module.still_running_after(SETTLED);
    let report = module.report();
    assert!(
        report.contains("no longer watching the deployment owner"),
        "{report}"
    );
}
