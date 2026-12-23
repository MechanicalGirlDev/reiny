use std::fs::File;
use std::process::Stdio;

use super::{
    Arc, ChildWrapper, Command, CommandWrap, Context, Instant, PathBuf, PreparedModule, Result,
    atomic_json,
};

/// Allocates one monotonic generation sequence for both process modes.
pub(super) struct ProcessLauncher {
    generation: u64,
    directory: PathBuf,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl ProcessLauncher {
    pub(super) fn new(directory: PathBuf) -> Result<Self> {
        Ok(Self {
            generation: 0,
            directory,
            runtime: Arc::new(
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?,
            ),
        })
    }

    pub(super) fn next_generation(&mut self) -> Option<u64> {
        self.generation = self.generation.checked_add(1)?;
        Some(self.generation)
    }

    pub(super) fn directory(&self, generation: u64) -> PathBuf {
        self.directory.join(generation.to_string())
    }

    pub(super) fn launch_module(
        &mut self,
        node: &PreparedModule,
        domain: &str,
    ) -> Result<(u64, OwnedProcess)> {
        let generation = self
            .next_generation()
            .context("process generation exhausted")?;
        let directory = self.directory(generation);
        std::fs::create_dir_all(&directory)?;
        let bindings_path = directory.join("bindings.json");
        let report_path = directory.join("report.json");
        atomic_json(&bindings_path, &node.bindings)?;
        let stdout = File::create(directory.join("stdout.log"))?;
        let stderr = File::create(directory.join("stderr.log"))?;
        // A `--` of the module's own ends what reiny reads, so the flags go in front of it.
        let (own, application) = split_at_double_dash(&node.run.args);
        let mut command = Command::new(&node.executable);
        command
            .current_dir(&node.module_dir)
            .args(own)
            .arg("--name")
            .arg(&node.namespace)
            .arg("--domain")
            .arg(domain)
            .arg("--module-bindings")
            .arg(&bindings_path)
            .env("REINY_MODULE_REPORT", &report_path)
            .env("REINY_BUNDLE_DIR", &node.bundle_dir)
            .env_remove("REINY_CONFIG_DIR")
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr);
        if let Some(directory) = &node.config_dir {
            command.env("REINY_CONFIG_DIR", directory);
        }
        if let Some(config) = &node.run.config {
            command.arg("--config").arg(config);
        }
        if let Some(config) = &node.provider.zenoh_config {
            command.arg("--zenoh-config").arg(config);
        }
        for endpoint in &node.provider.connect {
            command.arg("--connect").arg(endpoint);
        }
        command.args(application);
        let process = self
            .spawn(
                command,
                ProcessObservation::Module {
                    report_path,
                    started: Instant::now(),
                },
            )
            .with_context(|| format!("spawning module {}", node.namespace))?;
        Ok((generation, process))
    }

    pub(super) fn spawn(
        &self,
        command: Command,
        observation: ProcessObservation,
    ) -> Result<OwnedProcess> {
        OwnedProcess::spawn(command, observation, Arc::clone(&self.runtime))
    }
}

pub(super) struct OwnedProcess {
    child: Box<dyn ChildWrapper>,
    observation: ProcessObservation,
    reaped: bool,
    runtime: Arc<tokio::runtime::Runtime>,
}

pub(super) enum ProcessObservation {
    Module {
        report_path: PathBuf,
        started: Instant,
    },
    Hosted,
}

impl OwnedProcess {
    fn spawn(
        command: Command,
        observation: ProcessObservation,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Result<Self> {
        let mut command = CommandWrap::from(tokio::process::Command::from(command));
        command.wrap(process_wrap::tokio::KillOnDrop);
        #[cfg(unix)]
        command.wrap(process_wrap::tokio::ProcessGroup::leader());
        #[cfg(windows)]
        {
            command.wrap(process_wrap::tokio::JobObject);
            command.wrap(crate::WindowsJobCompletion::default());
        }
        let child = {
            let _entered = runtime.enter();
            command.spawn()?
        };
        Ok(Self {
            child,
            observation,
            reaped: false,
            runtime,
        })
    }

    pub(super) fn id(&self) -> Option<u32> {
        self.child.id()
    }

    pub(super) fn poll_leader(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        // Bypass the completion and job wrappers: the process tree can outlive its leader.
        // On Unix the native child returns itself at the second layer.
        self.child.inner_mut().inner_mut().try_wait()
    }

    pub(super) fn module_readiness(&self) -> Result<(&std::path::Path, Instant)> {
        match &self.observation {
            ProcessObservation::Module {
                report_path,
                started,
            } => Ok((report_path, *started)),
            ProcessObservation::Hosted => {
                anyhow::bail!("hosted process entered legacy observation")
            }
        }
    }

    pub(super) fn terminate(&mut self) -> Result<()> {
        let killed = match self.child.start_kill() {
            Ok(()) => Ok(()),
            // ESRCH means the owned Unix process group no longer exists.
            #[cfg(unix)]
            Err(error) if error.raw_os_error() == Some(3) => Ok(()),
            Err(error) => Err(error).context("terminating owned process tree"),
        };
        let waited = self
            .runtime
            .block_on(self.child.wait())
            .context("reaping owned process tree");
        self.reaped = waited.is_ok();
        killed.and(waited.map(|_| ()))
    }
}

impl Drop for OwnedProcess {
    fn drop(&mut self) {
        if !self.reaped
            && let Err(error) = self.terminate()
        {
            tracing::error!(%error, "could not reap owned process tree");
        }
    }
}

fn split_at_double_dash(args: &[String]) -> (&[String], &[String]) {
    let end = args.iter().position(|arg| arg == "--");
    args.split_at(end.unwrap_or(args.len()))
}

#[cfg(test)]
mod tests {
    use super::split_at_double_dash;

    /// reiny reads nothing behind a `--`, so the launcher's flags must stand in front of it.
    #[test]
    fn launcher_flags_go_in_front_of_a_double_dash() {
        let args = ["run", "--", "x", "--"].map(String::from);
        let (own, application) = split_at_double_dash(&args);
        assert_eq!(own, ["run"]);
        assert_eq!(application, ["--", "x", "--"]);
        assert_eq!(split_at_double_dash(&args[..1]).0, ["run"]);
    }
}
