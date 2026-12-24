//! Shutdown with more than one party: two runtimes in one process that share a signal, many
//! waiters and callers of one launch's shutdown, and a main function that looks for a request
//! before it goes on.

#![allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use reiny::bindings::{MODULE_BINDINGS_VERSION, ModuleBindings};
use reiny::engine::Local;
use reiny::{ModuleContext, RuntimeOptions};

const PATIENCE: Duration = Duration::from_secs(5);

fn options(id: &str) -> RuntimeOptions {
    RuntimeOptions::new(id, Arc::new(Local::new()))
        .with_domain("shutdown-concurrency".into())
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

/// The signal is sent to a child process: this test binary re-executed with [`MODE`] set.
#[cfg(unix)]
mod one_signal {
    use std::io::{BufRead, BufReader};
    use std::process::{Child, Command, ExitStatus, Stdio};
    use std::sync::mpsc;
    use std::time::Instant;

    use reiny::run_with;

    use super::{PATIENCE, options};

    const MODE: &str = "CONCURRENCY_TWO_RUNTIMES";

    fn say(line: &str) {
        eprintln!("CONCURRENCY {line}");
    }

    /// The child-process side. A no-op when the suite runs normally.
    #[test]
    fn helper() {
        if std::env::var_os(MODE).is_none() {
            return;
        }
        let (up, ups) = mpsc::channel();
        let threads: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|id| {
                let up = up.clone();
                std::thread::spawn(move || {
                    run_with(options(id), |cloudy| async move {
                        up.send(()).expect("main alive");
                        cloudy.shutdown().await;
                        Ok(())
                    })
                })
            })
            .collect();
        // The signals are subscribed before a main function runs.
        ups.recv_timeout(PATIENCE).expect("first runtime");
        ups.recv_timeout(PATIENCE).expect("second runtime");
        say("ready");
        for thread in threads {
            thread.join().expect("no panic").expect("clean exit");
        }
        say("both returned");
    }

    struct Helper {
        child: Child,
        lines: mpsc::Receiver<String>,
    }

    impl Helper {
        fn spawn() -> Self {
            let mut child = Command::new(std::env::current_exe().expect("test binary"))
                .args(["--exact", "one_signal::helper", "--nocapture"])
                .env(MODE, "1")
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn helper");
            let stderr = child.stderr.take().expect("piped");
            let (send, lines) = mpsc::channel();
            std::thread::spawn(move || {
                for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                    if let Some((_, said)) = line.split_once("CONCURRENCY ") {
                        let _ = send.send(said.to_owned());
                    }
                }
            });
            Self { child, lines }
        }

        fn expect_line(&self, want: &str) {
            let got = self.lines.recv_timeout(PATIENCE).expect("helper output");
            assert_eq!(got, want);
        }

        fn exit_within(&mut self, limit: std::time::Duration) -> Option<ExitStatus> {
            let deadline = Instant::now() + limit;
            while Instant::now() < deadline {
                if let Some(status) = self.child.try_wait().expect("wait") {
                    return Some(status);
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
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

    #[test]
    fn one_sigterm_stops_two_runtimes_in_one_process() {
        let mut helper = Helper::spawn();
        helper.expect_line("ready");
        let status = Command::new("kill")
            .args(["-TERM", &helper.child.id().to_string()])
            .status()
            .expect("kill");
        assert!(status.success());
        helper.expect_line("both returned");
        let status = helper.exit_within(PATIENCE).expect("exit");
        assert!(status.success(), "{status:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_repeated_shutdown_releases_every_waiter() {
    for round in 0..200 {
        let cloudy = Arc::new(ModuleContext::open(options("m")).await.expect("open"));
        let waiters: Vec<_> = (0..8)
            .map(|_| {
                let cloudy = Arc::clone(&cloudy);
                tokio::spawn(async move { cloudy.shutdown().await })
            })
            .collect();
        // Every other round, let them start waiting first; else they race the callers.
        if round % 2 == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let callers: Vec<_> = (0..4)
            .map(|_| {
                let cloudy = Arc::clone(&cloudy);
                tokio::spawn(async move { cloudy.shutdown_now() })
            })
            .collect();
        for task in callers.into_iter().chain(waiters) {
            tokio::time::timeout(PATIENCE, task)
                .await
                .unwrap_or_else(|_| panic!("round {round}: a waiter was not released"))
                .expect("no panic");
        }
    }
}

/// The way `run_with` documents to look before enabling hardware. `biased` matters: without it
/// the other branch is tried first about half of the time.
#[tokio::test]
async fn a_requested_shutdown_is_seen_before_anything_is_enabled() {
    let cloudy = ModuleContext::open(options("m")).await.expect("open");
    for requested in [false, true] {
        if requested {
            cloudy.shutdown_now();
        }
        for round in 0..100 {
            let enables = tokio::select! {
                biased;
                () = cloudy.shutdown() => false,
                () = std::future::ready(()) => true,
            };
            assert_eq!(enables, !requested, "round {round}");
        }
    }
}
