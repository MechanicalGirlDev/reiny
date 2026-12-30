//! The owner's lease: every module gets it, and no live owner ends it.
//!
//! A reader outside the module's process group watches for its end, as the SDK does in the
//! module; it survives the stop of the module, so that it can tell whether the owner ended it.

use std::path::Path;

use super::failed_starts::one_module;
use super::*;

/// A module that leaves behind one reader of its lease, in a session of its own, which creates
/// `gone-<pid>` when the pipe ends.
const WATCHED: &str = "fd=${REINY_OWNER_LEASE%%:*}; \
     setsid -f bash -c 'for f in /proc/$$/fd/*; do case $(readlink $f) in \
     *.lock) n=${f##*/}; exec {n}>&-;; esac; done; exec sh -c \"$0\"' \"cat /proc/self/fd/$fd >/dev/null && : >gone-$$\" </dev/null >/dev/null 2>&1; \
     : >up-$$; \
     while [ ! -e exit-code ]; do sleep 0.01; done; read code < exit-code; rm exit-code; exit $code";

fn files(root: &Path, prefix: &str) -> Result<usize> {
    Ok(std::fs::read_dir(root)?
        .filter_map(std::result::Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(prefix))
        .count())
}

fn eventually(mut done: impl FnMut() -> Result<bool>) -> Result<bool> {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done()? {
        if Instant::now() >= deadline {
            return Ok(false);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(true)
}

#[test]
fn the_lease_ends_with_the_owner_and_never_before() -> Result<()> {
    let root = tempfile::tempdir()?;
    let prepared = one_module(root.path(), WATCHED, |run| {
        run.restart = RestartPolicy::OnFailure;
    })?;
    let at = prepared.root.clone();
    let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
    owner.reconcile()?;
    let started = |count: usize| eventually(|| Ok(files(&at, "up-")? == count));
    let still_held = || -> Result<()> {
        std::thread::sleep(Duration::from_millis(300));
        ensure!(files(&at, "gone-")? == 0, "a live owner ended the lease");
        Ok(())
    };
    assert!(started(1)?);
    still_held()?;

    // A repeated apply, then one that replaces the module.
    owner.apply(prepared.clone())?;
    still_held()?;
    let mut changed = prepared.clone();
    changed.nodes[0].fingerprint.push('2');
    owner.apply(changed)?;
    assert!(started(2)?, "the replacement did not start");
    still_held()?;

    // A restart after a crash.
    std::fs::write(at.join("exit-code"), "7\n")?;
    assert!(eventually(|| {
        owner.observe()?;
        if let Some(due) = owner.retries.values_mut().next() {
            *due = Instant::now();
        }
        Ok(files(&at, "up-")? == 3)
    })?);
    still_held()?;

    // `suspend_deployment` and `stop` end every module, and the owner keeps the pipe.
    owner.stop_all()?;
    owner.status.phase = DeploymentPhase::Suspended;
    still_held()?;
    owner.apply(owner.desired.clone())?;
    assert!(started(4)?, "no module after the deployment was suspended");
    still_held()?;

    drop(owner);
    assert!(
        eventually(|| Ok(files(&at, "gone-")? == 4))?,
        "every reader sees the end once the owner is gone"
    );
    Ok(())
}

/// A pipe for each process must not become a descriptor for each restart.
#[test]
fn restarts_do_not_pile_up_leases() -> Result<()> {
    let root = tempfile::tempdir()?;
    let prepared = one_module(
        root.path(),
        ": >up-$$; while [ ! -e exit-code ]; do sleep 0.01; done; read code < exit-code; \
         rm exit-code; exit $code",
        |run| run.restart = RestartPolicy::OnFailure,
    )?;
    let at = prepared.root.clone();
    let mut owner = Owner::new(prepared, &NoProcesses, BTreeMap::new())?;
    owner.reconcile()?;
    // Two restarts: without a readiness report the owner gives up after three starts.
    for count in 2..=3 {
        assert!(eventually(|| Ok(files(&at, "up-")? == count - 1))?);
        std::fs::write(at.join("exit-code"), "7\n")?;
        assert!(eventually(|| {
            owner.observe()?;
            if let Some(due) = owner.retries.values_mut().next() {
                *due = Instant::now();
            }
            Ok(files(&at, "up-")? == count)
        })?);
    }
    ensure!(
        owner.launcher.earlier_leases() <= 1,
        "{} leases of processes that are gone",
        owner.launcher.earlier_leases()
    );
    owner.stop_all()
}

/// Nor for each name that a module has ever had.
#[test]
fn modules_that_are_gone_leave_no_leases() -> Result<()> {
    let root = tempfile::tempdir()?;
    let prepared = one_module(root.path(), "while :; do sleep 0.01; done", |_| {})?;
    let mut owner = Owner::new(prepared, &NoProcesses, BTreeMap::new())?;
    let mut node = owner.desired.nodes[0].clone();
    for count in 0..20 {
        node.namespace = format!("plan-{count}");
        let (_, mut process) = owner.launcher.launch_module(
            &node,
            &owner.desired.domain,
            None,
            "owner",
            &crate::deployment::gate::Locks::default(),
        )?;
        process.terminate()?;
    }
    // One of them may still be going.
    ensure!(
        owner.launcher.leases_held() < 4,
        "{} leases of modules that are gone",
        owner.launcher.leases_held()
    );
    Ok(())
}

#[test]
fn a_request_without_an_answer_ends_the_lease_itself() -> Result<()> {
    struct Silent;
    impl crate::deployment::ModuleObserver for Silent {
        fn ready(&self, _: &str) -> Result<bool> {
            Ok(true)
        }

        fn request_stop(&self, _: &str) -> Result<()> {
            Err(std::io::Error::other("no answer").into())
        }
    }
    let (lease, _read) = crate::deployment::lease::OwnerLease::hand_to(
        &mut crate::deployment::Command::new("true"),
    )?;
    let unanswered = std::sync::atomic::AtomicBool::new(false);
    super::super::retiring::request(&Silent, "module", Some(&lease), &unanswered);
    assert!(!lease.is_read(), "still open");
    Ok(())
}
