use std::fs::File;
use std::process::Stdio;

use super::gate::Locks;
use super::lease::OwnerLease;
use super::{
    Arc, BTreeMap, ChildWrapper, Command, CommandWrap, Context, Duration, Instant, PathBuf,
    PreparedModule, Result, replace_json,
};

const ROS_MODULE_ENV: &str = "REINY_ROS_MODULE";
const RMW_IMPLEMENTATION_ENV: &str = "RMW_IMPLEMENTATION";

/// Read by the SDK, as `<owner>:<nanoseconds>` on the owner's monotonic clock: a stop request of
/// this owner that is older was meant for an earlier process.
const SPAWNED_ENV: &str = "REINY_SPAWNED";

/// The value of [`SPAWNED_ENV`] for a process started now.
#[cfg(unix)]
fn spawned(owner: &str) -> Option<String> {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: the clock is written into one live `timespec`.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut now) } != 0 {
        return None;
    }
    let seconds = u64::try_from(now.tv_sec).ok()?;
    let nanos = u64::try_from(now.tv_nsec).ok()?;
    let now = seconds.checked_mul(1_000_000_000)?.checked_add(nanos)?;
    Some(format!("{owner}:{now}"))
}

/// Without the value every stop request is obeyed.
#[cfg(not(unix))]
fn spawned(_owner: &str) -> Option<String> {
    None
}

/// Allocates one monotonic generation sequence for both process modes.
pub(super) struct ProcessLauncher {
    generation: u64,
    directory: PathBuf,
    runtime: Arc<tokio::runtime::Runtime>,
    /// The lease of each module's latest process, by namespace.
    leases: BTreeMap<String, OwnerLease>,
    /// Those of earlier processes that something still reads: as before, only the end of the
    /// owner ends them.
    earlier: Vec<OwnerLease>,
}

impl ProcessLauncher {
    pub(super) fn new(directory: PathBuf) -> Result<Self> {
        Ok(Self {
            generation: 0,
            directory,
            leases: BTreeMap::new(),
            earlier: Vec::new(),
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
        engine: Option<&str>,
        owner: &str,
        locks: &Locks,
    ) -> Result<(u64, OwnedProcess)> {
        let generation = self
            .next_generation()
            .context("process generation exhausted")?;
        let directory = self.directory(generation);
        std::fs::create_dir_all(&directory)?;
        let bindings_path = directory.join("bindings.json");
        let report_path = directory.join("report.json");
        replace_json(&bindings_path, &node.bindings)?;
        let stdout = File::create(directory.join("stdout.log"))?;
        let stderr = File::create(directory.join("stderr.log"))?;
        let mut command = Command::new(&node.executable);
        command
            .current_dir(&node.module_dir)
            .args(&node.run.args)
            .env("REINY_MODULE_REPORT", &report_path)
            .env("REINY_BUNDLE_DIR", &node.bundle_dir)
            .env_remove("REINY_CONFIG_DIR")
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr);
        if let Some(directory) = &node.config_dir {
            command.env("REINY_CONFIG_DIR", directory);
        }
        module_startup(&mut command, node, domain, engine, &bindings_path)?;
        // The owner may itself have been started by a process that has one.
        match spawned(owner) {
            Some(spawned) => command.env(SPAWNED_ENV, spawned),
            None => command.env_remove(SPAWNED_ENV),
        };
        let (lease, _read_end) = OwnerLease::hand_to(&mut command)?;
        locks.hand_to(&node.namespace, &mut command);
        let process = self
            .spawn(
                command,
                ProcessObservation::Module {
                    report_path,
                    started: Instant::now(),
                    withdrawn_since: None,
                },
            )
            .with_context(|| format!("spawning module {}", node.namespace))?;
        if let Some(replaced) = self.leases.insert(node.namespace.clone(), lease) {
            self.earlier.push(replaced);
        }
        self.earlier.retain(OwnerLease::is_read);
        // A module that is gone from the plan leaves its lease here, which nothing reads.
        self.leases.retain(|_, lease| lease.is_read());
        Ok((generation, process))
    }

    /// The lease of the latest process of the module `name`. To end it tells that process,
    /// and no later one, to stop without being asked over the bus.
    pub(super) fn lease(&self, name: &str) -> Option<OwnerLease> {
        self.leases.get(name).cloned()
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn earlier_leases(&self) -> usize {
        self.earlier.len()
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn leases_held(&self) -> usize {
        self.leases.len() + self.earlier.len()
    }

    pub(super) fn spawn(
        &self,
        command: Command,
        observation: ProcessObservation,
    ) -> Result<OwnedProcess> {
        OwnedProcess::spawn(command, observation, Arc::clone(&self.runtime))
    }
}

fn module_startup(
    command: &mut Command,
    node: &PreparedModule,
    domain: &str,
    engine: Option<&str>,
    bindings: &std::path::Path,
) -> Result<()> {
    use std::path::Path;

    withhold_ros_module(command);
    if let Some(ros) = &node.run.ros {
        #[derive(serde::Serialize)]
        struct Settings<'a> {
            version: u32,
            domain: &'a str,
            name: &'a str,
            bindings: &'a Path,
            engine: &'a str,
            engine_config: Option<&'a Path>,
            #[serde(flatten)]
            ros: &'a crate::modules::RosModule,
        }
        let path = bindings.with_file_name("ros.json");
        let settings = Settings {
            version: 1,
            domain,
            name: &node.namespace,
            bindings,
            engine: engine.context("a ROS leaf needs a deployment engine")?,
            engine_config: node.engine_config.as_deref(),
            ros,
        };
        replace_json(&path, &settings)?;
        command
            .env(RMW_IMPLEMENTATION_ENV, "rmw_reiny")
            .env(ROS_MODULE_ENV, path);
        return Ok(());
    }
    command
        .arg("--name")
        .arg(&node.namespace)
        .arg("--domain")
        .arg(domain)
        .arg("--module-bindings")
        .arg(bindings);
    if let Some(config) = &node.run.config {
        command.arg("--config").arg(config);
    }
    if let Some(engine) = engine {
        command.arg("--engine").arg(engine);
    }
    if let Some(config) = &node.engine_config {
        command.arg("--engine-config").arg(config);
    }
    Ok(())
}

/// The settings of a ROS leaf are for that process only; the owner may have been started by one.
/// `RMW_IMPLEMENTATION` stays: it is the user's choice for modules that use ROS themselves.
pub(in crate::deployment) fn withhold_ros_module(command: &mut Command) {
    command.env_remove(ROS_MODULE_ENV);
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
        /// Since when every observation has found that the process withdrew its readiness.
        withdrawn_since: Option<Instant>,
    },
    Hosted,
}

impl OwnedProcess {
    fn spawn(
        command: Command,
        observation: ProcessObservation,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Result<Self> {
        // Every process that the owner starts is started here.
        #[cfg(unix)]
        let command = {
            let mut command = command;
            super::file_limit::keep_for(&mut command);
            command
        };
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
                ..
            } => Ok((report_path, *started)),
            ProcessObservation::Hosted => {
                anyhow::bail!("hosted process entered legacy observation")
            }
        }
    }

    /// Whether the last observation found that the process withdrew its readiness.
    pub(super) fn has_withdrawn(&self) -> bool {
        matches!(
            self.observation,
            ProcessObservation::Module {
                withdrawn_since: Some(_),
                ..
            }
        )
    }

    /// Note whether this observation found that the process withdrew its readiness, and
    /// return for how long every one has.
    pub(super) fn withdrawn_for(&mut self, withdrawn: bool) -> Option<Duration> {
        let ProcessObservation::Module {
            withdrawn_since, ..
        } = &mut self.observation
        else {
            return None;
        };
        if withdrawn {
            Some(withdrawn_since.get_or_insert_with(Instant::now).elapsed())
        } else {
            *withdrawn_since = None;
            None
        }
    }

    /// Make the process, and what has been seen of it, `by` older.
    #[cfg(test)]
    pub(super) fn age(&mut self, by: Duration) -> Result<()> {
        if let ProcessObservation::Module {
            started,
            withdrawn_since,
            ..
        } = &mut self.observation
        {
            for instant in std::iter::once(started).chain(withdrawn_since) {
                *instant = instant.checked_sub(by).context("clock too young")?;
            }
        }
        Ok(())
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

/// The last lines that a process wrote to the log at `path`, to say why it ended. Empty
/// when there is nothing to read.
pub(super) fn last_words(path: &std::path::Path) -> String {
    use std::io::{Read, Seek, SeekFrom};
    let read = || -> std::io::Result<Vec<u8>> {
        let mut file = std::fs::File::open(path)?;
        let length = file.metadata()?.len();
        file.seek(SeekFrom::Start(length.saturating_sub(2048)))?;
        let mut bytes = Vec::new();
        file.take(2048).read_to_end(&mut bytes)?;
        Ok(bytes)
    };
    let bytes = read().unwrap_or_default();
    let text = String::from_utf8_lossy(&bytes);
    let mut lines: Vec<_> = text
        .lines()
        .rev()
        .filter(|line| !line.trim().is_empty())
        .take(5)
        .collect();
    lines.reverse();
    lines.join(" | ")
}
