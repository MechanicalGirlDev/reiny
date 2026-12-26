//! An output that cannot be written, because its reader has gone or the disk is full, changes
//! neither what happens to the deployment nor how a command ends.

use std::fs::OpenOptions;
use std::process::{Command, Stdio};

use super::*;

#[derive(Clone, Copy, Debug)]
pub(super) enum Sink {
    /// A pipe nobody reads any more, as after `| head -1`.
    Gone,
    /// Every write fails with "no space left on device".
    Full,
}

impl Sink {
    #[cfg(target_os = "linux")]
    const ALL: [Self; 2] = [Self::Gone, Self::Full];
    #[cfg(not(target_os = "linux"))]
    const ALL: [Self; 1] = [Self::Gone];

    fn stdio(self) -> Result<Stdio> {
        Ok(match self {
            Self::Gone => std::io::pipe()?.1.into(),
            Self::Full => OpenOptions::new().write(true).open("/dev/full")?.into(),
        })
    }

    /// `command` with neither standard output nor standard error taking anything.
    fn take(self, mut command: Command) -> Result<Command> {
        command.stdout(self.stdio()?).stderr(self.stdio()?);
        Ok(command)
    }

    pub(super) fn code(self, command: Command) -> Result<Option<i32>> {
        Ok(self.take(command)?.status()?.code())
    }
}

/// A command whose output is its result keeps its code when the reader has gone, and does not
/// end with 0 when the result could not be written for another reason.
fn ends_as_a_result(sink: Sink, command: impl Fn() -> Command) -> Result<()> {
    let usual = command().output()?.status.code();
    let output = command().stdout(sink.stdio()?).output()?;
    let said = stderr(&output);
    let expected = match sink {
        Sink::Full if usual == Some(0) => Some(1),
        Sink::Gone | Sink::Full => usual,
    };
    assert_eq!(
        output.status.code(),
        expected,
        "{:?} {sink:?}: {said}",
        command()
    );
    if matches!(sink, Sink::Full) && usual == Some(0) {
        assert!(
            said.contains("writing to standard output"),
            "{:?}: {said}",
            command()
        );
    }
    Ok(())
}

#[test]
fn a_result_that_cannot_be_written_is_not_a_success() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let nowhere = deployment.root.path().join("nowhere");
    for sink in Sink::ALL {
        for arguments in [&["capabilities"][..], &["capabilities", "--json"][..]] {
            ends_as_a_result(sink, || {
                let mut command = Command::new(BIN);
                command.args(arguments);
                command
            })?;
        }
        for arguments in [&["check"][..], &["plan"][..], &["plan", "--json"][..]] {
            ends_as_a_result(sink, || deployment.command(arguments))?;
        }
        // An error message that cannot be written leaves the failure what it is.
        let mut command = Command::new(BIN);
        command.arg("status").arg(&nowhere);
        assert_eq!(sink.code(command)?, Some(1), "status nowhere {sink:?}");
    }
    Ok(())
}

#[test]
fn a_deployment_is_applied_shown_and_stopped_without_an_output() -> Result<()> {
    for sink in Sink::ALL {
        let mut deployment = Deployment::new()?;
        deployment.describe(&[("healthy", Behaviour::Healthy)])?;
        let apply = deployment.command(&["apply", "--detach", "--ready-timeout", READY]);
        assert_eq!(sink.code(apply)?, Some(0), "apply {sink:?}");
        let pid = deployment.pid(&deployment.status()?, "healthy")?;
        for arguments in [&["status"][..], &["status", "--json"][..]] {
            ends_as_a_result(sink, || deployment.command(arguments))?;
        }
        let owner = deployment.status()?.owner_pid;
        let stop = sink.code(deployment.command(&["stop"]))?;
        assert_eq!(stop, Some(0), "stop {sink:?}");
        wait_gone(pid)?;
        wait_gone(owner)?;
    }
    Ok(())
}

/// A foreground `run` whose reader has gone goes on until it is stopped, and ends with the
/// code it ends with when somebody reads.
#[test]
fn a_foreground_run_goes_on_without_a_reader() -> Result<()> {
    let ran = |sink: Option<Sink>| -> Result<Option<i32>> {
        let mut deployment = Deployment::new()?;
        deployment.describe(&[("healthy", Behaviour::Healthy)])?;
        let mut command = deployment.command(&["run", "--ready-timeout", READY]);
        match sink {
            Some(sink) => command = sink.take(command)?,
            None => {
                command.stdout(Stdio::null()).stderr(Stdio::null());
            }
        }
        let mut run = Running(command.spawn()?);
        wait_until("the deployment", || {
            ensure!(run.0.try_wait()?.is_none(), "run ended by itself, {sink:?}");
            Ok(deployment
                .status()
                .is_ok_and(|status| status.phase == DeploymentPhase::Ready))
        })?;
        let pid = deployment.pid(&deployment.status()?, "healthy")?;
        std::thread::sleep(Duration::from_secs(1));
        assert!(run.0.try_wait()?.is_none(), "run ended by itself, {sink:?}");
        assert!(alive(pid)?);
        let stopped = deployment.command(&["stop"]).output()?;
        ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
        wait_until("the end of run", || Ok(run.0.try_wait()?.is_some()))?;
        wait_gone(pid)?;
        Ok(run.0.wait()?.code())
    };
    let usual = ran(None)?;
    for sink in Sink::ALL {
        assert_eq!(ran(Some(sink))?, usual, "{sink:?}");
    }
    Ok(())
}

/// An `apply` that fails says why on standard error: the code stays that of the failure.
#[test]
fn a_failed_apply_fails_the_same_way_without_an_output() -> Result<()> {
    for sink in Sink::ALL {
        let mut deployment = Deployment::new()?;
        deployment.describe(&[("broken", Behaviour::Broken)])?;
        let apply = deployment.command(&["apply", "--detach", "--ready-timeout", NEVER_READY]);
        assert_eq!(sink.code(apply)?, Some(1), "{sink:?}");
    }
    Ok(())
}
