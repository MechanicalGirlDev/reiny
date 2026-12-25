//! A withdrawal whose mark cannot be created: the module does what the owner would have done.

use super::*;

/// A mark that cannot be created, whoever runs the test: a link into a directory that is not
/// there. To the owner there is no mark. Out of the way again when this is dropped.
struct Unmarkable(PathBuf);

impl Unmarkable {
    fn of(deployment: &Deployment, mode: &str) -> Result<Self> {
        let status = deployment.status()?;
        let module = deployment.module(&status, mode)?;
        let directory = deployment
            .root
            .path()
            .join(".reiny/generations")
            .join(&status.owner_generation)
            .join(module.generation.to_string());
        let mark = directory.join("report.json.withdrawn");
        std::os::unix::fs::symlink(directory.join("absent/mark"), &mark)?;
        ensure!(
            std::fs::File::create(&mark).is_err(),
            "the mark can be created after all"
        );
        Ok(Self(mark))
    }
}

impl Drop for Unmarkable {
    fn drop(&mut self) {
        if std::fs::symlink_metadata(&self.0).is_ok_and(|found| found.is_symlink())
            && let Err(error) = std::fs::remove_file(&self.0)
        {
            eprintln!("{}: {error}", self.0.display());
        }
    }
}

fn fails_once_withdrawn(mode: &str) -> Result<(Deployment, ModuleStatus)> {
    let deployment = Deployment::start(&[mode], "report")?;
    let _unmarkable = Unmarkable::of(&deployment, mode)?;
    std::fs::write(deployment.root.path().join("fail"), "")?;
    let deadline = Instant::now() + PATIENCE;
    loop {
        let status = deployment.status()?;
        let module = deployment.module(&status, mode)?;
        if module.phase == DeploymentPhase::Failed {
            return Ok((deployment, module.clone()));
        }
        ensure!(Instant::now() < deadline, "still {:?}", module.phase);
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_deaf_module_that_cannot_mark_its_withdrawal_is_ended() -> Result<()> {
    let (_deployment, module) = fails_once_withdrawn("port-dropped")?;

    let error = module.error.context("no reason")?;
    assert!(error.contains("process exited: exit status: 1"), "{error}");
    Ok(())
}

#[test]
fn a_module_that_cannot_mark_its_withdrawal_is_asked_to_stop_first() -> Result<()> {
    let (deployment, module) = fails_once_withdrawn("port-dropped-heeds")?;

    // `run_with` returned an error, on which this program panics: it did not end as after
    // any stop, and was not cut off either.
    let error = module.error.context("no reason")?;
    assert!(error.contains("exit status: 101"), "{error}");

    assert!(
        deployment
            .root
            .path()
            .join("port-dropped-heeds.cleaned")
            .exists()
    );
    Ok(())
}

/// The disk is back before the SDK ends the module: the owner stops it, and does not restart it.
#[test]
fn a_module_that_can_be_marked_at_its_end_is_stopped_by_the_owner() -> Result<()> {
    let deployment = Deployment::start(&["port-dropped"], "report")?;
    let unmarkable = Unmarkable::of(&deployment, "port-dropped")?;
    std::fs::write(deployment.root.path().join("fail"), "")?;
    std::thread::sleep(Duration::from_secs(3));
    drop(unmarkable);

    let deadline = Instant::now() + PATIENCE;
    let error = loop {
        let status = deployment.status()?;
        let module = deployment.module(&status, "port-dropped")?;
        if module.phase == DeploymentPhase::Failed {
            break module.error.clone().context("no reason")?;
        }
        ensure!(Instant::now() < deadline, "still {:?}", module.phase);
        std::thread::sleep(Duration::from_millis(50));
    };

    assert!(
        error.contains("application withdrew its readiness"),
        "{error}"
    );
    Ok(())
}

/// Its one thread is busy, so nothing of the SDK stops the child for it.
#[cfg(target_os = "linux")]
#[test]
fn an_owned_child_goes_with_a_module_that_ends_itself() -> Result<()> {
    let (deployment, _module) = fails_once_withdrawn("blocked-host")?;

    let child = deployment.pid("child")?;
    let deadline = Instant::now() + PATIENCE;
    while alive(child) {
        if Instant::now() >= deadline {
            kill(child)?;
            anyhow::bail!("the child is left running");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn alive(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| !stat.contains(") Z "))
}
