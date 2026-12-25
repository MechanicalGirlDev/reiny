//! A withdrawal whose mark cannot be created: the module does what the owner would have done.

use super::*;

/// The directory of the module report takes no new file, as after a remount or with a
/// quota. Writable again when this is dropped, for the deployment to be removed.
struct ReadOnly(PathBuf);

impl ReadOnly {
    fn reports_of(deployment: &Deployment, mode: &str) -> Result<Self> {
        let status = deployment.status()?;
        let module = deployment.module(&status, mode)?;
        let directory = deployment
            .root
            .path()
            .join(".reiny/generations")
            .join(&status.owner_generation)
            .join(module.generation.to_string());
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o500))?;
        ensure!(
            std::fs::File::create(directory.join("probe")).is_err(),
            "the permissions do not keep this user from creating files"
        );
        Ok(Self(directory))
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        let writable = std::fs::Permissions::from_mode(0o700);
        if let Err(error) = std::fs::set_permissions(&self.0, writable) {
            eprintln!("{}: {error}", self.0.display());
        }
    }
}

fn fails_once_withdrawn(mode: &str) -> Result<(Deployment, ModuleStatus)> {
    let deployment = Deployment::start(&[mode], "report")?;
    let _reports = ReadOnly::reports_of(&deployment, mode)?;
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
