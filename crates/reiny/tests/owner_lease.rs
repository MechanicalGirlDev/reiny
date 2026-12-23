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

/// In one write: the SDK's fallback writes past the lock of `stderr`, and would otherwise land
/// in the middle of a line.
fn say(line: &str) {
    let line = format!("LEASE-TEST {line}\n");
    std::io::stderr().write_all(line.as_bytes()).unwrap();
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
    (3..1024)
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

/// Close every number of the owner's pipe, as a program does that closes all descriptors it did
/// not open itself. Only once the watcher reads: before that there is no end it could see.
#[cfg(target_os = "linux")]
fn close_the_lease_descriptors() {
    let numbers = lease_numbers();
    wait_for_the_read(&numbers);
    for number in numbers {
        // SAFETY: the number is open, and what owns it never closes it again.
        assert_eq!(unsafe { libc::close(number) }, 0);
    }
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

/// Put a pipe that is full and never read on stderr, as a log collector that hangs does.
fn fill_stderr() {
    let (read, write) = std::io::pipe().unwrap();
    let chunk = [b'x'; 4096];
    // SAFETY: writes of the given length from a live buffer into an open pipe.
    unsafe {
        libc::fcntl(write.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK);
        while libc::write(write.as_raw_fd(), chunk.as_ptr().cast(), chunk.len()) > 0 {}
        while libc::write(write.as_raw_fd(), chunk.as_ptr().cast(), 1) > 0 {}
        libc::fcntl(write.as_raw_fd(), libc::F_SETFL, 0);
        assert_eq!(libc::dup2(write.as_raw_fd(), 2), 2);
    }
    std::mem::forget(read);
}

/// From here on no thread can be started. Only this process's own limit is lowered.
#[cfg(target_os = "linux")]
fn no_more_threads() {
    // SAFETY: all-zero bytes are a valid `rlimit`.
    let mut limit: libc::rlimit = unsafe { std::mem::zeroed() };
    // SAFETY: a live place for the limit, then a lower soft limit.
    unsafe {
        assert_eq!(libc::getrlimit(libc::RLIMIT_NPROC, &raw mut limit), 0);
        limit.rlim_cur = 1;
        assert_eq!(libc::setrlimit(libc::RLIMIT_NPROC, &raw const limit), 0);
    }
    assert!(std::thread::Builder::new().spawn(|| {}).is_err());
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
            let script = format!(
                "test -e /proc/self/fd/{} && echo inherited || echo closed",
                named_descriptor()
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
        #[cfg(target_os = "linux")]
        "number-closed" => run_with(options(), |cloudy| async move {
            close_the_lease_descriptors();
            say("up");
            cloudy.shutdown().await;
            say("shutdown");
            Ok(())
        })
        .expect("clean exit"),
        #[cfg(target_os = "linux")]
        "number-closed-late-context" => {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let first = ModuleContext::open(options()).await.unwrap();
                close_the_lease_descriptors();
                say("up");
                first.shutdown().await;
                assert!(ModuleContext::open(options()).await.is_err());
                say("second refused");
            });
        }
        "full-stderr" => run_with(options(), |cloudy| async move {
            say("up");
            fill_stderr();
            cloudy.shutdown().await;
            std::future::pending::<()>().await;
            Ok(())
        })
        .expect("never returns"),
        #[cfg(target_os = "linux")]
        "no-more-threads" => run_with(options(), |cloudy| async move {
            wait_for_the_read(&lease_numbers());
            no_more_threads();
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
        #[cfg(target_os = "linux")]
        "number-replaced-then-opened" => {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let _first = ModuleContext::open(options()).await.unwrap();
                wait_for_the_read(&lease_numbers());
                replace_the_lease_descriptors();
                assert!(ModuleContext::open(options()).await.is_ok());
                say("up");
            });
        }
        other => panic!("unknown mode {other}"),
    }
}

struct Module {
    child: Child,
    lines: mpsc::Receiver<String>,
    seen: Vec<String>,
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
        Self::start(mode, read, bundle, None)
    }

    /// Start a module whose variable names `pipe` as device and inode.
    fn spawn_naming(mode: &str, read: std::io::PipeReader, pipe: &str) -> Self {
        Self::start(mode, read, None, Some(pipe))
    }

    fn start(
        mode: &str,
        read: std::io::PipeReader,
        bundle: Option<&Path>,
        named: Option<&str>,
    ) -> Self {
        let read = File::from(OwnedFd::from(read));
        let pipe = read.metadata().unwrap();
        let number = read.as_raw_fd();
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
        // SAFETY: `fcntl` is async-signal-safe, and `read` is open until after the spawn.
        unsafe {
            command.pre_exec(move || {
                if libc::fcntl(number, libc::F_SETFD, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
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
            warnings,
        }
    }

    fn wait_for(&mut self, wanted: &str) {
        while !self.seen.iter().any(|line| line.starts_with(wanted)) {
            let line = self
                .lines
                .recv_timeout(PATIENCE)
                .unwrap_or_else(|_| panic!("no {wanted:?}; saw {:?}", self.seen));
            self.seen.push(line);
        }
    }

    fn exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "the module did not exit");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn still_running_after(&mut self, wait: Duration) {
        std::thread::sleep(wait);
        assert_eq!(self.child.try_wait().unwrap(), None, "{:?}", self.seen);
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

#[cfg(target_os = "linux")]
#[test]
fn a_closed_number_does_not_keep_the_module_going() {
    let (mut module, owner) = Module::spawn("number-closed");
    module.wait_for("up");
    drop(owner);
    module.wait_for("shutdown");
    assert!(module.exit().success());
}

#[cfg(target_os = "linux")]
#[test]
fn a_context_is_refused_after_the_owner_is_gone_although_the_number_is_closed() {
    let (mut module, owner) = Module::spawn("number-closed-late-context");
    module.wait_for("up");
    drop(owner);
    module.wait_for("second refused");
    assert!(module.exit().success());
}

/// The same holds for a closed number that another file has taken by the time the owner dies:
/// the module goes on. A limit, so that nothing stops it for the end of another file.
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
fn a_full_stderr_does_not_hold_back_the_forced_exit() {
    let (mut module, owner) = Module::spawn("full-stderr");
    module.wait_for("up");
    // Until it has filled the pipe.
    std::thread::sleep(Duration::from_millis(500));
    let gone = Instant::now();
    drop(owner);
    assert_eq!(module.exit().code(), Some(1));
    assert!(
        gone.elapsed() < Duration::from_secs(5),
        "{:?}",
        gone.elapsed()
    );
}

/// Run as a user other than root, whom the thread limit does not bind.
#[cfg(target_os = "linux")]
#[test]
fn a_loss_is_said_and_acted_on_when_no_thread_can_be_started() {
    let (mut module, owner) = Module::spawn("no-more-threads");
    module.wait_for("up");
    drop(owner);
    module.wait_for("shutdown");
    module.exit();
    let warnings: Vec<_> = module.warnings.iter().collect();
    assert!(
        warnings
            .iter()
            .any(|line| line.contains("the deployment owner is gone")),
        "{warnings:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn a_read_restarted_on_another_file_stops_nothing() {
    let (mut module, _owner) = Module::spawn("number-replaced-then-signalled");
    module.wait_for("up");
    let warning = module.warnings.recv_timeout(PATIENCE).unwrap();
    assert!(warning.contains("replaced the descriptor"), "{warning}");
    module.still_running_after(SETTLED);
}

#[cfg(target_os = "linux")]
#[test]
fn another_file_on_the_number_does_not_fail_an_open() {
    let (mut module, _owner) = Module::spawn("number-replaced-then-opened");
    module.wait_for("up");
    assert!(module.exit().success());
}

#[test]
fn a_pipe_on_another_device_is_not_taken() {
    let (read, owner) = std::io::pipe().unwrap();
    let pipe = File::from(OwnedFd::from(read.try_clone().unwrap()))
        .metadata()
        .unwrap();
    let named = format!("{}:{}", pipe.dev() + 1, pipe.ino());
    let mut module = Module::spawn_naming("two-contexts", read, &named);
    module.wait_for("up");
    drop(owner);
    module.still_running_after(Duration::from_millis(500));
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
         [ \"$found\" = \"${REINY_OWNER_LEASE#*:}\" ] && echo 'LEASE-TEST child-has-it' >&2\n",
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
    let mut module = Module::spawn_in("owned-child", read, Some(bundle.path()));
    module.wait_for("child-has-it");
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
