//! What an owned child gets when its host's main ends, drops the context or kills it. `harness = false`: this binary is the
//! controller, and (re-executed with `OWNED_ROLE`) the host and its owned child.
//! `OWNED_RUNS` repeats every case.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::io::{BufRead, BufReader};
use std::net::TcpListener;
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use reiny::{ModuleContext, OwnedChild, RuntimeOptions, run_with};
use reiny_engine_zenoh::ZenohOptions;

const ROLE: &str = "OWNED_ROLE";
const MARKER: &str = "OWNED_MARKER";
/// Long enough for a supervisor to have sent its cooperative stop, far less than the grace.
const STOP_UNDER_WAY: Duration = Duration::from_millis(50);
/// Half the one second of grace: a kill that waited it out takes longer.
const KILL_AT_ONCE_MS: u128 = 500;

fn main() {
    match std::env::var(ROLE).ok().as_deref() {
        Some("child") => child(),
        Some(variant) => host(variant.to_owned()),
        None if cfg!(unix) => controller(),
        None => println!("owned_shutdown: skipped, needs SIGTERM"),
    }
}

/// Stands for a driver that makes its hardware safe once told to stop (200 ms of the 1 s grace).
fn child() {
    let marker = PathBuf::from(std::env::var_os(MARKER).expect("marker"));
    let options = RuntimeOptions::from_args("driver", ZenohOptions::default()).without_tracing();
    let stubborn = std::env::var_os("OWNED_STUBBORN").is_some();
    std::fs::write(marker.with_extension("pid"), std::process::id().to_string()).expect("pid");
    run_with(options, |cloudy| async move {
        cloudy.ready()?;
        cloudy.shutdown().await;
        if stubborn {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        std::fs::write(marker, "safe")?;
        Ok(())
    })
    .expect("child run");
}

fn host(variant: String) {
    let options = RuntimeOptions::from_args("host", ZenohOptions::default()).without_tracing();
    run_with(options, |cloudy| host_main(cloudy, variant)).expect("host run");
}

async fn host_main(cloudy: ModuleContext, variant: String) -> reiny::Result<()> {
    let runtime = PathBuf::from(std::env::var_os("OWNED_RUNTIME").expect("runtime"));
    let mut command = tokio::process::Command::new(cloudy.artifact("driver")?);
    command.env(ROLE, "child");
    if variant == "stubborn" || variant == "forced" || variant.starts_with("kill") {
        command.env("OWNED_STUBBORN", "1");
    }
    let mut child = cloudy.spawn_owned_child("driver", &mut command, &runtime)?;
    child.wait_ready().await?;
    cloudy.ready()?;
    eprintln!("HOST_READY");
    // These two end on their own, without having asked for shutdown.
    match variant.as_str() {
        "errors" => anyhow::bail!("the host's main failed"),
        "panics" => panic!("the host's main panicked"),
        // The context goes first; the handle outlives it and sees the child end.
        "dropped" => {
            drop(cloudy);
            child.wait().await?;
            return Ok(());
        }
        // Neither a second shutdown request nor the drop after it may cut the stop short.
        "dropped-twice" => {
            cloudy.shutdown_now();
            tokio::time::sleep(STOP_UNDER_WAY).await;
            cloudy.shutdown_now();
            drop(cloudy);
            child.wait().await?;
            return Ok(());
        }
        "kill" => return timed_kill(&mut child).await,
        "kill-after-drop" => {
            drop(cloudy);
            tokio::time::sleep(STOP_UNDER_WAY).await;
            return timed_kill(&mut child).await;
        }
        "kill-after-shutdown" => {
            cloudy.shutdown_now();
            tokio::time::sleep(STOP_UNDER_WAY).await;
            return timed_kill(&mut child).await;
        }
        _ => {}
    }
    cloudy.shutdown().await;
    if variant == "forced" {
        eprintln!("HOST_STOPPING");
        std::future::pending::<()>().await;
    }
    if variant == "waits" || variant == "group" {
        child.wait().await?;
    }
    Ok(())
}

/// Kill a child that ignores the cooperative stop, and report how long that took.
async fn timed_kill(child: &mut OwnedChild) -> reiny::Result<()> {
    let start = Instant::now();
    child.kill().await?;
    eprintln!("KILL_MS {}", start.elapsed().as_millis());
    Ok(())
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("free port")
        .port()
}

/// End the host (by SIGTERM, unless it ends by itself); whether the child got its stop done.
/// A stubborn child never finishes; for it, whether it is gone once the host has exited.
fn attempt(root: &Path, variant: &str, run: usize) -> bool {
    let dir = root.join(format!("{variant}-{run}"));
    let bundle = dir.join("bundle");
    // Not under the target directory: the child's `ready()` syncs its report to disk, and on a
    // network file system that has taken longer than the ten second readiness deadline.
    let memory = Path::new("/dev/shm");
    let runtime = if memory.is_dir() {
        memory.to_path_buf()
    } else {
        std::env::temp_dir()
    }
    .join(format!(
        "reiny-owned-{}-{variant}-{run}",
        std::process::id()
    ));
    std::fs::create_dir_all(&bundle).expect("bundle");
    std::fs::create_dir_all(&runtime).expect("runtime");
    std::fs::hard_link(std::env::current_exe().expect("exe"), bundle.join("driver")).expect("link");
    let config = dir.join("zenoh.json5");
    std::fs::write(
        &config,
        format!(
            r#"{{ mode: "peer", listen: {{ endpoints: ["tcp/127.0.0.1:{}"] }},
                 scouting: {{ multicast: {{ enabled: false }} }} }}"#,
            free_port()
        ),
    )
    .expect("config");
    let bindings = dir.join("bindings.json");
    std::fs::write(
        &bindings,
        format!(
            r#"{{"version":{},"namespace":"host","endpoint_namespace":"host","inputs":{{}},
                "outputs":{{}},"children":{{"driver":{{"inputs":[],"outputs":[]}}}},
                "executables":["driver"]}}"#,
            reiny::bindings::MODULE_BINDINGS_VERSION
        ),
    )
    .expect("bindings");
    let marker = dir.join("marker");
    let mut command = Command::new(std::env::current_exe().expect("exe"));
    command
        .arg("--zenoh-config")
        .arg(&config)
        .args(["--name", "host", "--domain"])
        .arg(format!("owned-{}-{variant}-{run}", std::process::id()))
        .arg("--module-bindings")
        .arg(&bindings)
        .env(ROLE, variant)
        .env(MARKER, &marker)
        .env("OWNED_RUNTIME", &runtime)
        .env("REINY_BUNDLE_DIR", &bundle)
        .stderr(Stdio::piped());
    // A group of its own, so that "group" can signal it as a terminal would.
    #[cfg(unix)]
    command.process_group(0);
    let mut host = command.spawn().expect("spawn host");
    let stderr = host.stderr.take().expect("piped");
    let (send, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if line.starts_with("HOST_") || line.starts_with("KILL_MS ") {
                let _ = send.send(line);
            } else {
                eprintln!("{line}");
            }
        }
    });
    if lines.recv_timeout(Duration::from_secs(20)).is_err() {
        let _ = host.kill();
        let _ = host.wait();
        panic!("host never became ready");
    }
    ask_to_end(variant, host.id(), &lines);
    let deadline = Instant::now() + Duration::from_secs(10);
    while host.try_wait().expect("wait").is_none() {
        if Instant::now() > deadline {
            let _ = host.kill();
            let _ = host.wait();
            panic!("host did not exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(1200));
    // Best effort: a few small files, left behind only when an attempt panics.
    let _ = std::fs::remove_dir_all(&runtime);
    if variant.starts_with("kill") {
        let line = lines
            .recv_timeout(Duration::from_secs(5))
            .expect("the host reports its kill");
        let millis: u128 = line
            .trim_start_matches("KILL_MS ")
            .parse()
            .expect("milliseconds");
        println!("owned child {variant} run {run}: {millis} ms");
        return millis < KILL_AT_ONCE_MS;
    }
    if variant == "forced" {
        return forced_exit(&mut host, &marker, run);
    }
    if variant == "stubborn" {
        let pid = std::fs::read_to_string(marker.with_extension("pid")).expect("child pid");
        return !signal("-0", &pid);
    }
    marker.exists()
}

/// Send the host the signals of this case; the ones ending by themselves get none.
fn ask_to_end(variant: &str, pid: u32, lines: &mpsc::Receiver<String>) {
    match variant {
        "waits" | "returns" | "stubborn" => {
            assert!(signal("-TERM", &pid.to_string()), "SIGTERM");
        }
        // One Ctrl+C: host and child both get it, and the child gets its host's stop too.
        "group" => assert!(signal("-INT", &format!("-{pid}")), "SIGINT"),
        "forced" => {
            assert!(signal("-TERM", &pid.to_string()), "SIGTERM");
            let stopping = lines.recv_timeout(Duration::from_secs(5));
            assert_eq!(stopping.as_deref(), Ok("HOST_STOPPING"));
            // Past the window in which a second signal is not counted.
            std::thread::sleep(Duration::from_millis(600));
            assert!(signal("-TERM", &pid.to_string()), "SIGTERM");
        }
        _ => {}
    }
}

/// Whether the forced exit of an ended host left no child, with the code of SIGTERM.
fn forced_exit(host: &mut Child, marker: &Path, run: usize) -> bool {
    let pid = std::fs::read_to_string(marker.with_extension("pid")).expect("child pid");
    let gone = !signal("-0", &pid) || is_zombie(&pid);
    if !gone {
        signal("-KILL", &pid);
    }
    let code = host.wait().expect("status").code();
    println!("owned child forced run {run}: host exit {code:?}, child gone {gone}");
    gone && code == Some(143)
}

/// A killed process that nobody has reaped still answers `kill -0`, and the forced exit leaves
/// the reaping to init.
fn is_zombie(pid: &str) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        stat.rsplit_once(')')
            .is_some_and(|(_, state)| state.trim_start().starts_with('Z'))
    })
}

fn signal(kind: &str, pid: &str) -> bool {
    Command::new("kill")
        .args([kind, "--", pid])
        .stderr(Stdio::null())
        .status()
        .expect("kill")
        .success()
}

fn controller() {
    let runs: usize = std::env::var("OWNED_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("owned-{}", std::process::id()));
    std::fs::create_dir_all(&root).expect("root");
    let mut lost = Vec::new();
    let variants = [
        "waits",
        "returns",
        "errors",
        "panics",
        "stubborn",
        "dropped",
        "dropped-twice",
        "kill",
        "kill-after-drop",
        "kill-after-shutdown",
        "group",
        "forced",
    ];
    for variant in variants {
        let failed = (0..runs)
            .filter(|run| !attempt(&root, variant, *run))
            .count();
        println!("owned child stop, host {variant}: failed {failed}/{runs}");
        if failed > 0 {
            lost.push(variant);
        }
    }
    assert!(
        lost.is_empty(),
        "an owned child was not stopped or killed as promised in: {lost:?}"
    );
}
