//! What `run_with` and `ModuleContext::open` promise a module whose deployment owner dies: its
//! shutdown is requested, and the process ends two seconds later if it has not. Every case runs
//! in a child process (this test binary re-executed with `LEASE_MODE`); the parent stands for
//! the owner and holds the only write end of the pipe, which the kernel closes when it dies.

#![cfg(unix)]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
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

fn say(line: &str) {
    eprintln!("LEASE-TEST {line}");
}

/// The descriptor number the variable names.
fn named_descriptor() -> i32 {
    let value = std::env::var(LEASE).unwrap();
    value.split(':').next().unwrap().parse().unwrap()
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
        other => panic!("unknown mode {other}"),
    }
}

struct Module {
    child: Child,
    lines: mpsc::Receiver<String>,
    seen: Vec<String>,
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
        let read = File::from(OwnedFd::from(read));
        let pipe = read.metadata().unwrap();
        let number = read.as_raw_fd();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "helper", "--nocapture", "--test-threads=1"])
            .env(MODE, mode)
            .env(LEASE, format!("{number}:{}:{}", pipe.dev(), pipe.ino()))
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
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if let Some(said) = line.strip_prefix("LEASE-TEST ") {
                    let _ = sender.send(said.to_owned());
                }
            }
        });
        Self {
            child,
            lines,
            seen: Vec::new(),
        }
    }

    fn wait_for(&mut self, wanted: &str) {
        while !self.seen.iter().any(|line| line == wanted) {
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
fn an_owner_already_gone_at_the_start_stops_the_module() {
    let (read, write) = std::io::pipe().unwrap();
    drop(write);
    let mut module = Module::spawn_reading("cooperative", read);
    module.wait_for("shutdown");
    assert!(module.exit().success());
}

#[test]
fn a_descriptor_number_that_names_another_file_is_ignored() {
    let (mut module, owner) = Module::spawn("reused-number");
    module.wait_for("up");
    drop(owner);
    module.still_running_after(SETTLED);
}

#[test]
fn an_owned_child_gets_the_lease() {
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
