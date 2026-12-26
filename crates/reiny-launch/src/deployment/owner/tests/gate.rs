//! What a module that the gate holds back does not hold up.

use std::os::fd::AsRawFd as _;

use super::failed_starts::one_module;
use super::*;

const RUNS: &str = "exec sleep 30";

/// Two modules, the first of which something of an earlier process still holds.
fn one_held() -> Result<(
    tempfile::TempDir,
    Owner<'static>,
    std::fs::File,
    [String; 2],
)> {
    static NOBODY: NoProcesses = NoProcesses;
    let root = tempfile::tempdir()?;
    let mut prepared = one_module(root.path(), RUNS, |run| {
        run.restart = RestartPolicy::OnFailure;
    })?;
    let mut second = prepared.nodes[0].clone();
    let first = second.namespace.clone();
    second.namespace = format!("{first}-second");
    second.bindings.namespace.clone_from(&second.namespace);
    second
        .bindings
        .endpoint_namespace
        .clone_from(&second.namespace);
    let second_name = second.namespace.clone();
    prepared.nodes.push(second);
    let mut owner = Owner::new(prepared, &NOBODY, BTreeMap::new())?;
    // A first start and stop, so that the lock files are there.
    owner.reconcile()?;
    owner.stop_all()?;
    let directory = owner.cache.join("alive");
    let file = std::fs::read_dir(directory)?
        .filter_map(std::result::Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .is_some_and(|name| !name.to_string_lossy().contains("-second-"))
        })
        .context("lock file")?;
    let held = std::fs::File::options().read(true).write(true).open(file)?;
    let deadline = Instant::now() + Duration::from_secs(10);
    // SAFETY: `flock` on an open descriptor.
    while unsafe { libc::flock(held.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        ensure!(Instant::now() < deadline, "the lock stays");
        std::thread::sleep(Duration::from_millis(5));
    }
    owner.status.phase = DeploymentPhase::Starting;
    owner.reconcile()?;
    ensure!(owner.held.contains_key(&first), "not held");
    ensure!(owner.children.contains_key(&second_name), "not started");
    Ok((root, owner, held, [first, second_name]))
}

#[test]
fn another_module_is_restarted_while_one_is_held() -> Result<()> {
    let (_root, mut owner, held, [first, second]) = one_held()?;
    let pid = owner.status.modules[&second].pid.context("pid")?;
    ensure!(
        std::process::Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status()?
            .success(),
        "kill"
    );

    let deadline = Instant::now() + Duration::from_secs(6);
    while owner.status.modules[&second]
        .pid
        .is_none_or(|now| now == pid)
    {
        ensure!(Instant::now() < deadline, "no restart: {:#?}", owner.status);
        std::thread::sleep(Duration::from_millis(10));
        owner.observe()?;
    }

    assert!(owner.held.contains_key(&first));
    let asked = Instant::now();
    owner.stop_all()?;
    assert!(
        asked.elapsed() < Duration::from_secs(4),
        "{:?}",
        asked.elapsed()
    );
    assert!(owner.held.is_empty());
    assert_eq!(owner.status.modules[&first].phase, DeploymentPhase::Stopped);
    drop(held);
    Ok(())
}

#[test]
fn what_is_held_back_is_not_started_after_a_suspension() -> Result<()> {
    let (_root, mut owner, held, [first, second]) = one_held()?;

    owner.suspend(&second, "a fault");
    drop(held);
    for _ in 0..20 {
        owner.observe()?;
        std::thread::sleep(Duration::from_millis(10));
    }

    assert!(!owner.children.contains_key(&first), "started");
    assert!(owner.held.is_empty());
    Ok(())
}

/// Without an `apply` that waits for the answer, the owner stays and starts nothing by
/// itself; a `stop` ends nothing and another look, as an `apply` makes, starts.
#[test]
fn an_owner_that_refused_everything_stays_until_it_is_asked_again() -> Result<()> {
    let root = tempfile::tempdir()?;
    let prepared = one_module(root.path(), RUNS, |_| {})?;
    let mut owner = Owner::new(prepared, &NoProcesses, BTreeMap::new())?;
    let directory = owner.cache.join("alive");
    std::fs::create_dir_all(&directory)?;
    let held = std::fs::File::create(directory.join("left-0.lock"))?;
    // SAFETY: `flock` on an open descriptor.
    let locked = unsafe { libc::flock(held.as_raw_fd(), libc::LOCK_EX) };
    ensure!(locked == 0, "flock");
    owner.gate.limit = Duration::from_millis(300);

    owner.status.phase = DeploymentPhase::Starting;
    owner.reconcile()?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while owner.status.phase != DeploymentPhase::Failed {
        ensure!(
            Instant::now() < deadline,
            "not refused: {:#?}",
            owner.status
        );
        std::thread::sleep(Duration::from_millis(10));
        owner.observe()?;
    }
    let error = owner.status.error.clone().context("error")?;
    assert!(error.starts_with("nothing was started: "), "{error}");
    assert!(error.contains("left"), "{error}");

    drop(held);
    for _ in 0..30 {
        std::thread::sleep(Duration::from_millis(10));
        owner.observe()?;
    }
    assert!(owner.children.is_empty(), "started by itself");
    assert_eq!(owner.status.phase, DeploymentPhase::Failed);

    // What an `apply` does with a plan it takes over.
    owner.status.phase = DeploymentPhase::Starting;
    owner.status.error = None;
    owner.reconcile()?;
    assert_eq!(owner.children.len(), 1);
    owner.stop_all()?;
    Ok(())
}
