//! What `run_with` promises around the user's main: signals are caught before it starts, and
//! cooperative shutdown is requested however it ends. Every case runs in a child process (this
//! test binary re-executed with `LIFECYCLE_MODE`), so that a signal or a hang stays there.

#![cfg(unix)]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use reiny::bindings::{MODULE_BINDINGS_VERSION, ModuleBindings};
use reiny::engine::Local;
use reiny::{ModuleContext, RuntimeOptions, run_with};

const MODE: &str = "LIFECYCLE_MODE";
const PATIENCE: Duration = Duration::from_secs(5);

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

/// The child-process side. A no-op when the suite runs normally.
#[test]
fn helper() {
    let Ok(mode) = std::env::var(MODE) else {
        return;
    };
    match mode.as_str() {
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
        "returned" => {
            run_with(options("m"), |_| async { Ok(()) }).expect("run");
            say("ready");
            std::thread::sleep(Duration::from_secs(60));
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
        other => panic!("unknown mode {other}"),
    }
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
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn helper");
        let stderr = child.stderr.take().expect("piped");
        let (send, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if let Some(at) = line.find("LIFECYCLE ") {
                    let _ = send.send(line[at + 10..].to_string());
                }
            }
        });
        let helper = Self { child, lines };
        helper.expect_line("ready");
        helper
    }

    fn expect_line(&self, want: &str) {
        let got = self.lines.recv_timeout(PATIENCE).expect("helper output");
        assert_eq!(got, want);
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

/// The exit code after `first`, which must leave the process running, and then `second`.
fn forced_exit_code(mode: &str, first: &str, second: &str) -> Option<i32> {
    let mut helper = Helper::spawn(mode);
    helper.signal(first);
    if mode == "returned" {
        // Nothing is printed for it: give the signal time to be taken before the next one.
        assert_eq!(helper.exit_within(Duration::from_millis(300)), None);
    } else {
        helper.expect_line("stopping");
        assert_eq!(helper.exit_within(Duration::from_millis(300)), None);
    }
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
fn two_signals_end_a_process_whose_run_has_returned() {
    assert_eq!(forced_exit_code("returned", "-TERM", "-TERM"), Some(143));
}

#[test]
fn each_later_run_starts_again_with_a_cooperative_first_signal() {
    let mut helper = Helper::spawn("run-twice");
    helper.terminate();
    helper.expect_line("ready");
    helper.terminate();
    let status = helper.exit_within(PATIENCE).expect("exit");
    assert!(status.success(), "{status:?}");
}
