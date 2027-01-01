//! Nothing is started beside what is left of the hosts before.

use std::os::fd::AsRawFd as _;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use reiny_launch::{DeploymentClient, PreparedDeployment};

use super::fixture::{CONSUMER, Deployment, HOSTS, Layout, Net, PRODUCER, STEADY, signal, wait};

/// How many host processes of `deployment` run.
fn hosts_running(deployment: &Path) -> usize {
    std::fs::read_dir("/proc")
        .into_iter()
        .flatten()
        .flatten()
        .filter(|process| {
            std::fs::read_link(process.path().join("exe")).is_ok_and(|exe| {
                exe.starts_with(deployment)
                    && exe.file_name().is_some_and(|name| name == "peer-host")
            })
        })
        .count()
}

fn pid(deployment: &Deployment, host: &str) -> Result<Option<u64>> {
    Ok(deployment.status()?["component_hosts"][host]["pid"].as_u64())
}

/// Take the lock of `host`, as a program that it left behind would hold it.
fn hold(root: &Path, host: &str) -> Result<std::fs::File> {
    let file = std::fs::read_dir(root.join(".reiny/alive"))?
        .flatten()
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with(&format!("{host}-")))
        })
        .context("no lock file")?;
    let file = std::fs::File::options().read(true).write(true).open(file)?;
    wait("the lock to be free", || {
        // SAFETY: `flock` on an open descriptor.
        Ok(unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0)
    })?;
    Ok(file)
}

pub(super) fn a_killed_owner_and_a_held_lock() -> Result<()> {
    let runs = std::env::var("REINY_GATE_RUNS").map_or(Ok(1), |runs| runs.parse::<u32>())?;
    let net = Net::new()?;
    let main = Deployment::new(&net, "gate")?;
    // Parts that take their time to stop, as a driver that parks: the old hosts still have
    // their ports when the next owner starts.
    let mut layout = Layout::new(&HOSTS, false);
    for part in &mut layout.parts {
        part.settings.stop_millis = 1500;
    }
    main.prepare(&net, &layout)?;
    main.apply()?;
    let root = main.root().canonicalize()?;
    a_running_host_holds_its_lock(&main, &root)?;
    for run in 1..=runs {
        let owner = main.status()?["owner_pid"].as_u64().context("owner")?;
        signal(owner, "-KILL")?;
        let done = AtomicBool::new(false);
        let started = Instant::now();
        let (applied, most) = std::thread::scope(|scope| {
            let watch = scope.spawn(|| {
                let mut most = 0;
                while !done.load(Ordering::Acquire) {
                    most = most.max(hosts_running(&root));
                    std::thread::sleep(Duration::from_millis(5));
                }
                most
            });
            let applied = main.apply();
            done.store(true, Ordering::Release);
            (applied, watch.join().unwrap_or(usize::MAX))
        });
        applied.with_context(|| format!("run {run} after {:?}", started.elapsed()))?;
        ensure!(
            most <= HOSTS.len(),
            "run {run}: {most} host processes at once"
        );
    }

    // A replacement: one host is gone, and something still holds its lock.
    let kept = [pid(&main, CONSUMER)?, pid(&main, STEADY)?];
    signal(pid(&main, PRODUCER)?.context("producer")?, "-KILL")?;
    wait("the owner to see the crash", || {
        Ok(pid(&main, PRODUCER)?.is_none())
    })?;
    let held = hold(&root, PRODUCER)?;
    let asked = Instant::now();
    let refused = main.apply().err().context("apply beside a held lock")?;
    ensure!(
        refused.to_string().contains("not started"),
        "after {:?}: {refused:#}",
        asked.elapsed()
    );
    ensure!(pid(&main, PRODUCER)?.is_none(), "the host was started");
    ensure!(
        [pid(&main, CONSUMER)?, pid(&main, STEADY)?] == kept,
        "a host that stays was touched"
    );

    // A stop during the wait.
    let (stopped, took) = std::thread::scope(|scope| {
        let apply = scope.spawn(|| main.apply());
        std::thread::sleep(Duration::from_secs(2));
        let asked = Instant::now();
        let stopped = main.stop();
        let took = asked.elapsed();
        drop(apply.join());
        (stopped, took)
    });
    ensure!(stopped?["phase"] == "stopped");
    ensure!(took < Duration::from_secs(6), "stop took {took:?}");
    ensure!(hosts_running(&root) == 0, "a host was left");
    drop(held);

    a_kept_host_fails_during_the_wait(&net, &main, &root)?;
    a_living_owner_that_refuses_everything(&net, &main, &root)?;
    hosts_that_wait_in_a_full_restart(&net, &main, &root)?;
    a_refusal_names_the_host_that_is_blocked(&net, &main, &root)
}

/// Whether the lock of `host` can be taken, so that a second one would be started.
fn free(root: &Path, host: &str) -> Result<bool> {
    let mut found = false;
    for entry in std::fs::read_dir(root.join(".reiny/alive"))? {
        let path = entry?.path();
        if path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with(&format!("{host}-")))
        {
            found = true;
            let file = std::fs::File::options().read(true).write(true).open(path)?;
            // SAFETY: `flock` on an open descriptor, which closing lets go again.
            if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
                return Ok(true);
            }
        }
    }
    ensure!(found, "{host} has no lock file");
    Ok(false)
}

/// Every running host has its lock, after a first start and after a replacement.
fn a_running_host_holds_its_lock(main: &Deployment, root: &Path) -> Result<()> {
    for host in HOSTS {
        ensure!(!free(root, host)?, "{host} was started without its lock");
    }
    let kept = [pid(main, CONSUMER)?, pid(main, STEADY)?];
    signal(pid(main, PRODUCER)?.context("producer")?, "-KILL")?;
    wait("the owner to see the crash", || {
        Ok(pid(main, PRODUCER)?.is_none())
    })?;
    main.apply()?;
    ensure!(
        [pid(main, CONSUMER)?, pid(main, STEADY)?] == kept,
        "not a replacement of one host"
    );
    for host in HOSTS {
        ensure!(!free(root, host)?, "{host} was replaced without its lock");
    }
    Ok(())
}

/// A host that stays ends the deployment during the wait: nothing is waited for then.
///
/// Where no host is left when the failed `reiny apply` reads the status, it stops the
/// owner as well. A plan sent without the CLI leaves the owner alone, so that it lives on.
fn a_kept_host_fails_during_the_wait(net: &Net, main: &Deployment, root: &Path) -> Result<()> {
    for by_cli in [true, false] {
        kept_host_fails(net, main, root, by_cli)
            .with_context(|| format!("applied by the CLI: {by_cli}"))?;
    }
    Ok(())
}

fn kept_host_fails(net: &Net, main: &Deployment, root: &Path, by_cli: bool) -> Result<()> {
    let mut layout = Layout::new(&HOSTS, false);
    layout.suspend = vec![STEADY];
    for part in &mut layout.parts {
        part.settings.stop_millis = 100;
    }
    main.prepare(net, &layout)?;
    main.apply()?;
    signal(pid(main, PRODUCER)?.context("producer")?, "-KILL")?;
    wait("the owner to see the crash", || {
        Ok(pid(main, PRODUCER)?.is_none())
    })?;
    // The record can lag behind the answers: a `starting` of the first start that is still
    // there would pass for the replacement below.
    let state = root.join(".reiny/state.json");
    let recorded = |phase: &str| {
        let state: serde_json::Value = serde_json::from_slice(&std::fs::read(&state)?)?;
        Ok(state["phase"] == phase)
    };
    wait("the crash to be recorded", || recorded("degraded"))?;
    let held = hold(root, PRODUCER)?;
    // Asked before: the owner answers nothing while it replaces hosts.
    let steady = pid(main, STEADY)?.context("steady")?;
    let client = DeploymentClient::find(root)?.context("no live owner")?;
    let plan = PreparedDeployment::from_slice(&std::fs::read(root.join("prepared.json"))?)?;
    let took = std::thread::scope(|scope| {
        let apply = scope.spawn(|| {
            let asked = Instant::now();
            let applied = if by_cli {
                main.apply().map(drop)
            } else {
                client.apply(&plan).map(drop)
            };
            (
                applied.err().map(|error| format!("{error:#}")),
                asked.elapsed(),
            )
        });
        // The owner answers nothing meanwhile: its record says where it is.
        wait("the replacement to wait at the gate", || {
            recorded("starting")
        })?;
        std::thread::sleep(Duration::from_millis(500));
        ensure!(!apply.is_finished(), "did not wait");
        signal(steady, "-KILL")?;
        let killed = Instant::now();
        let (refused, _) = apply
            .join()
            .map_err(|_| anyhow::anyhow!("apply panicked"))?;
        let why = refused.context("the apply succeeded")?;
        ensure!(
            why.contains("stopped while its hosts were being replaced"),
            "{why}"
        );
        Ok::<_, anyhow::Error>(killed.elapsed())
    })?;
    ensure!(took < Duration::from_secs(6), "waited {took:?}");
    // `suspended` while the owner lives, `stopped` once the `apply` has ended it.
    let mut status = serde_json::Value::Null;
    wait("the suspension", || {
        status = main.status()?;
        let ended = match status["phase"].as_str() {
            Some("suspended") => status["owner_alive"] == true,
            Some("stopped") => status["owner_alive"] == false,
            _ => false,
        };
        Ok(ended && hosts_running(root) == 0)
    })
    .with_context(|| format!("{status:#}"))?;
    ensure!(
        status["error"]
            .as_str()
            .is_some_and(|error| error.starts_with(&format!("{STEADY}: "))),
        "{status:#}"
    );
    let lives = status["owner_alive"] == true;
    ensure!(lives || by_cli, "nobody asked the owner to end: {status:#}");
    drop(held);
    // The wait that ended early has left nothing behind that takes the lock now: an
    // owner that lives on would hold it itself.
    std::thread::sleep(Duration::from_secs(1));
    drop(hold(root, PRODUCER)?);
    if lives {
        main.stop()?;
    }
    Ok(())
}

/// Every host changes, so all are stopped and started anew, and one lock is held: the
/// `apply` that is told so stops the owner, and only another `apply` starts anything.
fn a_living_owner_that_refuses_everything(net: &Net, main: &Deployment, root: &Path) -> Result<()> {
    let layout = Layout::new(&HOSTS, false);
    for round in ["apply", "stop"] {
        main.prepare(net, &layout)?;
        main.apply()?;
        signal(pid(main, PRODUCER)?.context("producer")?, "-KILL")?;
        wait("the owner to see the crash", || {
            Ok(pid(main, PRODUCER)?.is_none())
        })?;
        let held = hold(root, PRODUCER)?;
        net.rebuild()?;
        main.prepare(net, &layout)?;
        let refused = main.apply().err().context("apply beside a held lock")?;
        let status = main.status()?;
        ensure!(
            status["phase"] == "stopped" && status["owner_alive"] == false,
            "after the refusal {refused:#}: {status:#}"
        );
        ensure!(hosts_running(root) == 0, "a host runs");
        // Refused again while the lock is held.
        ensure!(main.apply().is_err(), "a second apply beside the lock");
        if round == "stop" {
            // Nothing is left to stop.
            ensure!(main.stop().is_err(), "a stop without an owner");
        }
        drop(held);
        std::thread::sleep(Duration::from_secs(3));
        ensure!(hosts_running(root) == 0, "started by itself");
        main.apply()?;
        ensure!(main.status()?["phase"] == "ready");
        main.stop()?;
    }
    Ok(())
}

/// Every host changes and one lock is held for a while: they all start when it is let go,
/// and none when a `stop` comes during the wait.
fn hosts_that_wait_in_a_full_restart(net: &Net, main: &Deployment, root: &Path) -> Result<()> {
    let layout = Layout::new(&HOSTS, false);
    for stop in [false, true] {
        main.prepare(net, &layout)?;
        main.apply()?;
        signal(pid(main, PRODUCER)?.context("producer")?, "-KILL")?;
        wait("the owner to see the crash", || {
            Ok(pid(main, PRODUCER)?.is_none())
        })?;
        let held = hold(root, PRODUCER)?;
        net.rebuild()?;
        main.prepare(net, &layout)?;
        std::thread::scope(|scope| -> Result<()> {
            let apply = scope.spawn(|| main.apply());
            // Into the wait: every old host is gone and no new one is there.
            wait("the old hosts to end", || Ok(hosts_running(root) == 0))?;
            std::thread::sleep(Duration::from_secs(2));
            ensure!(!apply.is_finished(), "did not wait");
            ensure!(hosts_running(root) == 0, "started beside the lock");
            if stop {
                let asked = Instant::now();
                main.stop()?;
                ensure!(
                    asked.elapsed() < Duration::from_secs(6),
                    "{:?}",
                    asked.elapsed()
                );
                drop(held);
                ensure!(
                    apply.join().map_err(|_| anyhow::anyhow!("panic"))?.is_err(),
                    "the apply succeeded"
                );
                std::thread::sleep(Duration::from_secs(2));
                ensure!(hosts_running(root) == 0, "started after the stop");
            } else {
                drop(held);
                apply.join().map_err(|_| anyhow::anyhow!("panic"))??;
                ensure!(main.status()?["phase"] == "ready");
                ensure!(hosts_running(root) == HOSTS.len());
                main.stop()?;
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// Two hosts are replaced and the second of them is blocked.
fn a_refusal_names_the_host_that_is_blocked(
    net: &Net,
    main: &Deployment,
    root: &Path,
) -> Result<()> {
    main.prepare(net, &Layout::new(&HOSTS, false))?;
    main.apply()?;
    for host in [CONSUMER, PRODUCER] {
        signal(pid(main, host)?.context("pid")?, "-KILL")?;
    }
    wait("the owner to see both", || {
        Ok(pid(main, CONSUMER)?.is_none() && pid(main, PRODUCER)?.is_none())
    })?;
    let held = hold(root, PRODUCER)?;
    ensure!(main.apply().is_err(), "apply beside a held lock");
    let status = main.status()?;
    let error = |host: &str| status["component_hosts"][host]["error"].to_string();
    ensure!(
        error(PRODUCER).contains("not started"),
        "{}",
        error(PRODUCER)
    );
    ensure!(
        !error(CONSUMER).contains("not started"),
        "{}",
        error(CONSUMER)
    );
    drop(held);
    main.stop()?;
    Ok(())
}
