//! What `run_with` promises around the user's main: signals are caught before it starts, and
//! cooperative shutdown is requested however it ends. Every case runs in a child process (this
//! test binary re-executed with `LIFECYCLE_MODE`), so that a signal or a hang stays there.

#![cfg(unix)]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use reiny::bindings::{MODULE_BINDINGS_VERSION, ModuleBindings};
use reiny::engine::Local;
use reiny::{ModuleContext, RuntimeOptions, run_with};

const MODE: &str = "LIFECYCLE_MODE";
const PATIENCE: Duration = Duration::from_secs(5);
/// Past the 0.5 s after the first signal in which another one is not counted.
const AFTER_WINDOW: Duration = Duration::from_millis(600);
/// Long enough to notice an exit that a signal forced.
const NOTICE: Duration = Duration::from_millis(200);

fn options(id: &str) -> RuntimeOptions {
    RuntimeOptions::new(id, Arc::new(Local::new()))
        .with_domain("lifecycle".into())
        .with_bindings(ModuleBindings {
            version: MODULE_BINDINGS_VERSION,
            namespace: id.into(),
            endpoint_namespace: id.into(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
            children: BTreeMap::new(),
            executables: Vec::new(),
        })
        .without_tracing()
        .without_module_report()
}

fn say(line: &str) {
    eprintln!("LIFECYCLE {line}");
}

/// Wait until the test writes a line, so that it decides when the helper goes on.
async fn gate() {
    tokio::task::spawn_blocking(|| std::io::stdin().read_line(&mut String::new()))
        .await
        .expect("gate thread")
        .expect("gate");
}

/// A blocking worker that runs until cooperative shutdown, as a control loop would.
async fn start_blocking_worker(cloudy: ModuleContext) -> Arc<ModuleContext> {
    let cloudy = Arc::new(cloudy);
    let worker = Arc::clone(&cloudy);
    let handle = tokio::runtime::Handle::current();
    let (started, running) = tokio::sync::oneshot::channel();
    tokio::task::spawn_blocking(move || {
        let _ = started.send(());
        handle.block_on(worker.shutdown());
    });
    running.await.expect("worker started");
    cloudy
}

/// Where the cleanup of [`cleans_up_without_a_log`] says that it got through.
const CLEANED: &str = "LIFECYCLE_CLEANED";

/// A driver with SDK logging whose stdout and stderr take nothing, and that logs before it
/// releases what it holds. Ends the process itself: the harness cannot report either.
fn cleans_up_without_a_log(mode: &str) -> ! {
    use std::os::fd::{AsRawFd, OwnedFd};

    let lost: OwnedFd = if mode == "log-full" {
        let full = std::fs::OpenOptions::new().write(true).open("/dev/full");
        full.expect("/dev/full").into()
    } else {
        let (reader, writer) = std::io::pipe().expect("pipe");
        drop(reader);
        writer.into()
    };
    for stream in [1, 2] {
        // SAFETY: both descriptors are open; the call touches no memory.
        assert_eq!(unsafe { libc::dup2(lost.as_raw_fd(), stream) }, stream);
    }
    let cleaned = std::env::var_os(CLEANED).expect("marker");
    let mut options = options("driver");
    options.install_tracing = true;
    let outcome = run_with(options, |cloudy| async move {
        tracing::info!("releasing");
        drop(cloudy);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        tracing::info!("released");
        std::fs::write(cleaned, "")?;
        Ok(())
    });
    std::process::exit(i32::from(outcome.is_err()));
}

fn a_cleanup_gets_through(mode: &str) {
    let marker = format!("reiny-{mode}-{}", std::process::id());
    let marker = std::env::temp_dir().join(marker);
    let _ = std::fs::remove_file(&marker);
    let status = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "helper", "--nocapture"])
        .env(MODE, mode)
        .env(CLEANED, &marker)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("helper");
    let cleaned = std::fs::remove_file(&marker).is_ok();
    assert!(cleaned, "cut off before the cleanup: {status}");
    assert!(status.success(), "{status}");
}

/// The disk under the log is full.
#[cfg(target_os = "linux")]
#[test]
fn a_full_log_disk_does_not_cut_the_cleanup_short() {
    a_cleanup_gets_through("log-full");
}

/// Whoever read the log is gone.
#[test]
fn a_closed_log_pipe_does_not_cut_the_cleanup_short() {
    a_cleanup_gets_through("log-closed");
}

/// The child-process side. A no-op when the suite runs normally.
#[test]
fn helper() {
    let Ok(mode) = std::env::var(MODE) else {
        return;
    };
    match mode.as_str() {
        "log-full" | "log-closed" => cleans_up_without_a_log(&mode),
        "cooperative" => run_with(options("m"), |cloudy| async move {
            say("ready");
            cloudy.shutdown().await;
            Ok(())
        })
        .expect("clean exit"),
        "main-errors" => {
            let result = run_with(options("m"), |cloudy| async move {
                let _cloudy = start_blocking_worker(cloudy).await;
                say("ready");
                anyhow::bail!("the control loop's supervisor failed")
            });
            assert!(result.is_err());
        }
        "main-panics" => {
            let _ = run_with(options("m"), |cloudy| async move {
                let _cloudy = start_blocking_worker(cloudy).await;
                say("ready");
                panic!("user main panicked");
            });
        }
        "main-requests-shutdown-first" => {
            let result = run_with(options("m"), |cloudy| async move {
                let cloudy = start_blocking_worker(cloudy).await;
                say("ready");
                cloudy.shutdown_now();
                Ok(())
            });
            result.expect("clean exit");
        }
        "handler-at-start" => run_with(options("m"), |_| async {
            // Bits 1 and 14 of SigCgt are SIGINT (2) and SIGTERM (15): caught, as opposed to
            // "kills the process".
            let status = std::fs::read_to_string("/proc/self/status")?;
            let caught = status
                .lines()
                .find_map(|line| line.strip_prefix("SigCgt:"))
                .and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok())
                .is_some_and(|mask| mask & (1 << 1 | 1 << 14) == (1 << 1 | 1 << 14));
            say(if caught { "ready" } else { "uncaught" });
            Ok(())
        })
        .expect("run"),
        _ => signalled(&mode),
    }
}

/// The modes of the cases that signal the helper more than once, or after `run_with`.
fn signalled(mode: &str) {
    match mode {
        // Sees the shutdown and then never returns.
        "stubborn" => run_with(options("m"), |cloudy| async move {
            say("ready");
            cloudy.shutdown().await;
            say("stopping");
            std::future::pending().await
        })
        .expect("never returns"),
        // Returns, and leaves a blocking worker that dropping the runtime waits for.
        "stuck-worker" => run_with(options("m"), |cloudy| async move {
            tokio::task::spawn_blocking(|| {
                loop {
                    std::thread::park();
                }
            });
            say("ready");
            cloudy.shutdown().await;
            say("stopping");
            Ok(())
        })
        .expect("never returns"),
        // Cleans up for as long as the test likes.
        "gated" => run_with(options("m"), |cloudy| async move {
            say("ready");
            cloudy.shutdown().await;
            say("stopping");
            gate().await;
            say("released");
            Ok(())
        })
        .expect("clean exit"),
        // A cleanup that takes a moment, for a parent the test does not talk to.
        "cleans" => run_with(options("m"), |cloudy| async move {
            say("ready");
            cloudy.shutdown().await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            say("released");
            Ok(())
        })
        .expect("clean exit"),
        _ => beyond_one_run(mode),
    }
}

/// The modes about what happens around and after a `run_with`, not only inside one.
fn beyond_one_run(mode: &str) {
    match mode {
        // What follows run_with is cleanup too.
        "cleans-after-run" => {
            run_with(options("m"), |cloudy| async move {
                say("ready");
                cloudy.shutdown().await;
                Ok(())
            })
            .expect("clean exit");
            say("returned");
            std::io::stdin()
                .read_line(&mut String::new())
                .expect("gate");
            say("released");
        }
        // A second run_with that starts while the first one is being stopped.
        "overlap" => run_with(options("m"), |cloudy| async move {
            say("ready");
            cloudy.shutdown().await;
            tokio::task::spawn_blocking(|| {
                run_with(options("n"), |cloudy| async move {
                    cloudy.shutdown().await;
                    say("the second one stopped");
                    Ok(())
                })
            })
            .await?
        })
        .expect("clean exit"),
        // Returns by itself and leaves its cleanup to a blocking worker, which run_with waits
        // for while it drops the runtime.
        "cleans-while-dropping" => run_with(options("m"), |cloudy| async move {
            let handle = tokio::runtime::Handle::current();
            tokio::task::spawn_blocking(move || {
                handle.block_on(cloudy.shutdown());
                say("cleaning");
                std::io::stdin()
                    .read_line(&mut String::new())
                    .expect("gate");
                say("released");
            });
            say("ready");
            Ok(())
        })
        .expect("run"),
        // Its log goes to a pipe that nobody drains.
        "blocked-log" => {
            let mut opts = options("m");
            opts.install_tracing = true;
            run_with(opts, |cloudy| async move {
                std::thread::spawn(|| {
                    let line = [b'.'; 1024];
                    while std::io::stdout().write_all(&line).is_ok() {}
                });
                // Time to fill the pipe; it holds the lock of stdout from then on.
                tokio::time::sleep(Duration::from_millis(300)).await;
                say("ready");
                cloudy.shutdown().await;
                say("stopping");
                std::future::pending().await
            })
            .expect("never returns");
        }
        "returned" => {
            run_with(options("m"), |_| async { Ok(()) }).expect("run");
            say("ready");
            std::thread::sleep(Duration::from_secs(60));
        }
        // Returns by itself; what follows is cleanup too. With the log on stdout.
        "cleans-after-own-return-log" => {
            let mut opts = options("m");
            opts.install_tracing = true;
            run_with(opts, |_| async { Ok(()) }).expect("run");
            say("ready");
            std::io::stdin()
                .read_line(&mut String::new())
                .expect("gate");
            say("released");
        }
        "run-twice" => {
            for _ in 0..2 {
                run_with(options("m"), |cloudy| async move {
                    say("ready");
                    cloudy.shutdown().await;
                    Ok(())
                })
                .expect("clean exit");
            }
        }
        _ => around_the_exit(mode),
    }
}

/// An exit handler that never returns, as one of a C library may.
extern "C" fn hang_at_exit() {
    const LINE: &[u8] = b"LIFECYCLE at exit\n";
    // SAFETY: writes a static buffer to stderr.
    unsafe { libc::write(2, LINE.as_ptr().cast(), LINE.len()) };
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

fn hang_in_the_exit_handlers() {
    // SAFETY: `hang_at_exit` lives as long as the process and does not unwind.
    assert_eq!(unsafe { libc::atexit(hang_at_exit) }, 0);
}

/// The modes about how the process ends.
fn around_the_exit(mode: &str) {
    match mode {
        "hanging-exit-handler" => {
            hang_in_the_exit_handlers();
            signalled("stubborn");
        }
        // The handler is met after main has returned, not by a forced exit.
        "hanging-exit-handler-after-main" => {
            hang_in_the_exit_handlers();
            signalled("cleans");
        }
        // As "stubborn", with the log on stdout.
        "stubborn-log" => {
            let mut opts = options("m");
            opts.install_tracing = true;
            run_with(opts, |cloudy| async move {
                say("ready");
                cloudy.shutdown().await;
                say("stopping");
                std::future::pending().await
            })
            .expect("never returns");
        }
        _ => one_run_after_another(mode),
    }
}

fn wait_for_the_gate() {
    std::io::stdin()
        .read_line(&mut String::new())
        .expect("gate");
}

/// The modes in which a second `run_with` follows one that returned by itself.
fn one_run_after_another(mode: &str) {
    match mode {
        "again" => {
            run_with(options("m"), |_| async { Ok(()) }).expect("run");
            say("ready");
            wait_for_the_gate();
        }
        // The first one is still dropping its runtime, its main function ended.
        "again-while-dropping" => run_with(options("m"), |cloudy| async move {
            let handle = tokio::runtime::Handle::current();
            let (started, begun) = tokio::sync::oneshot::channel();
            tokio::task::spawn_blocking(move || {
                let _ = started.send(());
                handle.block_on(cloudy.shutdown());
                say("ready");
                wait_for_the_gate();
            });
            begun.await.expect("the worker starts");
            Ok(())
        })
        .expect("run"),
        other => panic!("unknown mode {other}"),
    }
    run_with(options("m"), |cloudy| async move {
        cloudy.shutdown().await;
        say("stopping");
        wait_for_the_gate();
        say("released");
        Ok(())
    })
    .expect("the next run");
}

/// What the helper says, line by line, until it closes stderr.
fn said(child: &mut Child) -> mpsc::Receiver<String> {
    let stderr = child.stderr.take().expect("piped");
    let (send, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if let Some(at) = line.find("LIFECYCLE ") {
                let _ = send.send(line[at + 10..].to_string());
            }
        }
    });
    lines
}

struct Helper {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Helper {
    fn spawn(mode: &str) -> Self {
        let mut child = Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", "helper", "--nocapture"])
            .env(MODE, mode)
            .stdin(Stdio::piped())
            .stdout(if mode.ends_with("-log") {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn helper");
        let lines = said(&mut child);
        let helper = Self { child, lines };
        helper.expect_line("ready");
        helper
    }

    fn expect_line(&self, want: &str) {
        let got = self.lines.recv_timeout(PATIENCE).expect("helper output");
        assert_eq!(got, want);
    }

    fn open_gate(&mut self) {
        let stdin = self.child.stdin.as_mut().expect("piped");
        stdin.write_all(b"\n").expect("open the gate");
    }

    fn terminate(&self) {
        self.signal("-TERM");
    }

    fn signal(&self, kind: &str) {
        let status = Command::new("kill")
            .args([kind, &self.child.id().to_string()])
            .status()
            .expect("kill");
        assert!(status.success());
    }

    fn exit_within(&mut self, limit: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + limit;
        while Instant::now() < deadline {
            if let Some(status) = self.child.try_wait().expect("wait") {
                return Some(status);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        None
    }
}

impl Drop for Helper {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Exits by itself, or at least on SIGTERM.
fn assert_process_ends(mode: &str) {
    let mut helper = Helper::spawn(mode);
    let by_itself = helper.exit_within(Duration::from_secs(3));
    if by_itself.is_some() {
        return;
    }
    helper.terminate();
    let after_term = helper.exit_within(Duration::from_secs(3));
    panic!("{mode}: still running 3 s after main ended; after SIGTERM: {after_term:?}");
}

#[test]
fn sigterm_stops_a_cooperative_launch() {
    let mut helper = Helper::spawn("cooperative");
    std::thread::sleep(Duration::from_millis(100));
    helper.terminate();
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert!(status.success(), "{status:?}");
}

#[test]
fn process_ends_when_main_requested_shutdown_before_returning() {
    assert_process_ends("main-requests-shutdown-first");
}

#[test]
fn process_ends_when_main_returns_an_error_with_a_worker_waiting_for_shutdown() {
    assert_process_ends("main-errors");
}

#[test]
fn process_ends_when_main_panics_with_a_worker_waiting_for_shutdown() {
    assert_process_ends("main-panics");
}

/// `run_with` sets up Ctrl+C / SIGTERM and then runs main: main must not start before that.
#[cfg(target_os = "linux")]
#[test]
fn signals_are_caught_when_user_main_starts() {
    let uncaught = (0..100)
        .filter(|_| {
            let output = Command::new(std::env::current_exe().expect("test binary"))
                .args(["--exact", "helper", "--nocapture"])
                .env(MODE, "handler-at-start")
                .output()
                .expect("helper");
            String::from_utf8_lossy(&output.stderr).contains("LIFECYCLE uncaught")
        })
        .count();
    assert_eq!(
        uncaught, 0,
        "main started without signal handlers {uncaught}/100 times"
    );
}

/// The exit code after `first`, which must leave the process running, and then, later than the
/// window, `second`.
fn forced_exit_code(mode: &str, first: &str, second: &str) -> Option<i32> {
    let mut helper = Helper::spawn(mode);
    helper.signal(first);
    helper.expect_line("stopping");
    assert_eq!(helper.exit_within(AFTER_WINDOW), None);
    helper.signal(second);
    helper
        .exit_within(PATIENCE)
        .and_then(|status| status.code())
}

#[test]
fn a_second_sigterm_forces_the_exit() {
    assert_eq!(forced_exit_code("stubborn", "-TERM", "-TERM"), Some(143));
}

#[test]
fn sigint_after_sigterm_forces_the_exit_with_the_code_of_the_second() {
    assert_eq!(forced_exit_code("stubborn", "-TERM", "-INT"), Some(130));
}

#[test]
fn a_second_signal_ends_a_runtime_waiting_for_a_blocking_worker() {
    assert_eq!(
        forced_exit_code("stuck-worker", "-TERM", "-TERM"),
        Some(143)
    );
}

#[test]
fn a_signal_passed_on_at_once_does_not_cut_the_cleanup_short() {
    for (first, copy) in [("-TERM", "-TERM"), ("-INT", "-INT"), ("-INT", "-TERM")] {
        let mut helper = Helper::spawn("gated");
        helper.signal(first);
        helper.expect_line("stopping");
        helper.signal(copy);
        assert_eq!(helper.exit_within(NOTICE), None, "{first} then {copy}");
        helper.open_gate();
        helper.expect_line("released");
        let status = helper.exit_within(PATIENCE).expect("exit");
        assert!(status.success(), "{first} then {copy}: {status:?}");
    }
}

#[test]
fn after_several_quick_signals_a_later_one_still_forces_the_exit() {
    let mut helper = Helper::spawn("stubborn");
    helper.terminate();
    helper.expect_line("stopping");
    for kind in ["-INT", "-TERM", "-INT"] {
        helper.signal(kind);
    }
    assert_eq!(helper.exit_within(AFTER_WINDOW), None);
    helper.signal("-INT");
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert_eq!(status.code(), Some(130));
}

#[test]
fn after_run_with_returned_only_a_later_second_signal_ends_the_process() {
    for (kind, code) in [("-TERM", 143), ("-INT", 130)] {
        let mut helper = Helper::spawn("returned");
        helper.signal(kind);
        assert_eq!(helper.exit_within(AFTER_WINDOW), None, "{kind}");
        helper.signal(kind);
        let status = helper.exit_within(PATIENCE);
        assert_eq!(status.and_then(|s| s.code()), Some(code), "{kind}");
    }
}

#[test]
fn the_first_signal_does_not_cut_off_what_follows_a_run_that_returned_by_itself() {
    let mut helper = Helper::spawn("cleans-after-own-return-log");
    helper.signal("-INT");
    assert_eq!(helper.exit_within(NOTICE), None);
    helper.open_gate();
    helper.expect_line("released");
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert!(status.success(), "{status:?}");
    let mut log = String::new();
    let mut stdout = helper.child.stdout.take().expect("piped");
    stdout.read_to_string(&mut log).expect("log");
    assert!(!log.contains("shutting down"), "{log}");
    assert!(log.contains("another signal"), "{log}");
    assert!(log.contains("asked to shut down"), "{log}");
}

#[test]
fn a_signal_between_two_runs_asks_the_next_one_to_shut_down() {
    for mode in ["again", "again-while-dropping"] {
        for kind in ["-TERM", "-INT"] {
            let mut helper = Helper::spawn(mode);
            helper.signal(kind);
            assert_eq!(helper.exit_within(NOTICE), None, "{mode} {kind}");
            helper.open_gate();
            helper.expect_line("stopping");
            helper.open_gate();
            helper.expect_line("released");
            let status = helper.exit_within(PATIENCE).expect("exit");
            assert!(status.success(), "{mode} {kind}: {status:?}");
        }
    }
}

#[test]
fn one_more_signal_forces_the_exit_of_a_run_asked_by_one_in_between() {
    for mode in ["again", "again-while-dropping"] {
        for (kind, code) in [("-TERM", 143), ("-INT", 130)] {
            let mut helper = Helper::spawn(mode);
            helper.signal(kind);
            assert_eq!(helper.exit_within(NOTICE), None, "{mode} {kind}");
            helper.open_gate();
            helper.expect_line("stopping");
            assert_eq!(helper.exit_within(AFTER_WINDOW), None, "{mode} {kind}");
            helper.signal(kind);
            let status = helper.exit_within(PATIENCE);
            assert_eq!(status.and_then(|s| s.code()), Some(code), "{mode} {kind}");
        }
    }
}

#[test]
fn what_follows_a_stopped_run_is_not_cut_short_by_a_copy_of_the_signal() {
    let mut helper = Helper::spawn("cleans-after-run");
    helper.terminate();
    helper.expect_line("returned");
    helper.terminate();
    assert_eq!(helper.exit_within(NOTICE), None);
    helper.open_gate();
    helper.expect_line("released");
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert!(status.success(), "{status:?}");
}

#[test]
fn a_first_signal_does_not_cut_off_a_cleanup_that_run_with_is_waiting_for() {
    let mut helper = Helper::spawn("cleans-while-dropping");
    helper.expect_line("cleaning");
    helper.terminate();
    assert_eq!(helper.exit_within(NOTICE), None);
    helper.open_gate();
    helper.expect_line("released");
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert!(status.success(), "{status:?}");
}

#[test]
fn what_follows_a_stopped_run_can_still_be_forced() {
    let mut helper = Helper::spawn("cleans-after-run");
    helper.terminate();
    helper.expect_line("returned");
    assert_eq!(helper.exit_within(AFTER_WINDOW), None);
    helper.terminate();
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert_eq!(status.code(), Some(143));
}

#[test]
fn a_run_started_while_the_process_is_stopping_stops_too() {
    let mut helper = Helper::spawn("overlap");
    helper.terminate();
    helper.expect_line("the second one stopped");
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert!(status.success(), "{status:?}");
}

#[test]
fn a_log_that_is_not_drained_does_not_disarm_the_signals() {
    assert_eq!(forced_exit_code("blocked-log", "-TERM", "-TERM"), Some(143));
}

#[test]
fn a_hanging_exit_handler_does_not_hold_up_a_forced_exit() {
    let code = forced_exit_code("hanging-exit-handler", "-TERM", "-TERM");
    assert_eq!(code, Some(143));
}

#[test]
fn a_process_hanging_in_an_exit_handler_after_main_returned_can_be_forced() {
    let mut helper = Helper::spawn("hanging-exit-handler-after-main");
    helper.terminate();
    helper.expect_line("released");
    helper.expect_line("at exit");
    assert_eq!(helper.exit_within(AFTER_WINDOW), None);
    helper.terminate();
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert_eq!(status.code(), Some(143));
}

#[test]
fn a_forced_exit_is_one_warning_in_the_log() {
    let mut helper = Helper::spawn("stubborn-log");
    helper.terminate();
    helper.expect_line("stopping");
    assert_eq!(helper.exit_within(AFTER_WINDOW), None);
    helper.terminate();
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert_eq!(status.code(), Some(143));
    let mut log = String::new();
    let mut stdout = helper.child.stdout.take().expect("piped");
    stdout.read_to_string(&mut log).expect("log");
    assert!(log.contains("shutting down"), "{log}");
    let warnings: Vec<&str> = log.lines().filter(|line| line.contains("WARN")).collect();
    assert_eq!(warnings.len(), 1, "{log}");
    assert!(warnings[0].contains("exiting at once"), "{log}");
}

#[test]
fn each_later_run_starts_again_with_a_cooperative_first_signal() {
    let mut helper = Helper::spawn("run-twice");
    helper.terminate();
    helper.expect_line("ready");
    // The first run answered that signal: the second one is not asked because of it.
    assert_eq!(helper.exit_within(NOTICE), None);
    helper.terminate();
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert!(status.success(), "{status:?}");
}

/// Run the helper under `timeout`, send `kind` to it (or to its group), and report whether the
/// cleanup finished. `SIGALRM` is what `timeout` sends itself when the time is up.
fn cleaned_up_under(timeout: &str, signal: &str, kind: &str, to_group: bool) -> bool {
    let mut child = Command::new(timeout)
        .args(["--signal", signal, "60"])
        .arg(std::env::current_exe().expect("test binary"))
        .args(["--exact", "helper", "--nocapture"])
        .env(MODE, "cleans")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .expect("spawn timeout");
    let lines = said(&mut child);
    assert_eq!(lines.recv_timeout(PATIENCE).expect("ready"), "ready");
    let target = if to_group {
        format!("-{}", child.id())
    } else {
        child.id().to_string()
    };
    let status = Command::new("kill")
        .args([kind, "--", &target])
        .status()
        .expect("kill");
    assert!(status.success());
    // The lines end when the helper does.
    let released = lines
        .recv_timeout(PATIENCE)
        .is_ok_and(|line| line == "released");
    child.wait().expect("wait");
    released
}

/// The `timeout` to test with. `None`: there is none to be had, as on a stock macOS.
fn relay_timeout() -> Option<String> {
    let named = std::env::var("RELAY_TIMEOUT").ok();
    let program = named.clone().unwrap_or_else(|| "timeout".into());
    match Command::new(&program).arg("--version").output() {
        Ok(_) => Some(program),
        Err(error)
            if error.kind() == ErrorKind::NotFound
                && named.is_none()
                && !cfg!(target_os = "linux") =>
        {
            // Not `eprintln!`: the harness swallows that from a test that passes.
            let _ = writeln!(
                std::io::stderr(),
                "SKIPPED under_timeout_the_cleanup_always_runs: no `timeout` in PATH; install \
                 GNU coreutils and set RELAY_TIMEOUT=gtimeout"
            );
            None
        }
        Err(error) => panic!(
            "cannot run `{program}`: {error}; install GNU coreutils or name its `timeout` in \
             RELAY_TIMEOUT"
        ),
    }
}

/// `RELAY_TIMEOUT` names the `timeout` to use (GNU's signals the child twice, others may not) and
/// `RELAY_RUNS` how often each case runs.
#[test]
fn under_timeout_the_cleanup_always_runs() {
    let Some(timeout) = relay_timeout() else {
        return;
    };
    let runs = std::env::var("RELAY_RUNS")
        .ok()
        .and_then(|runs| runs.parse().ok())
        .unwrap_or(5_usize);
    let mut failed = Vec::new();
    for (name, signal, kind, to_group) in [
        ("SIGTERM to timeout", "TERM", "-TERM", false),
        ("SIGINT to timeout", "TERM", "-INT", false),
        ("SIGTERM to the group", "TERM", "-TERM", true),
        ("SIGINT to the group", "TERM", "-INT", true),
        ("time is up, SIGTERM", "TERM", "-ALRM", false),
        ("time is up, SIGINT", "INT", "-ALRM", false),
    ] {
        let lost = (0..runs)
            .filter(|_| !cleaned_up_under(&timeout, signal, kind, to_group))
            .count();
        println!("relay {name}: cleanup lost {lost}/{runs}");
        if lost > 0 {
            failed.push(format!("{name}: {lost}/{runs}"));
        }
    }
    assert!(failed.is_empty(), "cleanup lost: {failed:?}");
}
