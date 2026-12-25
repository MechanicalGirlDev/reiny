use std::fs::File;
use std::process::Stdio;

use super::lease::OwnerLease;
use super::{
    Arc, BTreeMap, ChildWrapper, Command, CommandWrap, Context, Duration, Instant, PathBuf,
    PreparedModule, Result, replace_json,
};

/// Allocates one monotonic generation sequence for both process modes.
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
        owner: &str,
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
        // The owner may itself have been started by a process that has one.
        match spawned(owner) {
            Some(spawned) => command.env(SPAWNED_ENV, spawned),
            None => command.env_remove(SPAWNED_ENV),
        };
        let (lease, _read_end) = OwnerLease::hand_to(&mut command)?;
        let process = self
            .spawn(
                command,
                ProcessObservation::Module {
                    report_path,
                    started: Instant::now(),
                    withdrawn_since: None,
                    unmarked: false,
                    reported: false,
                },
            )
            .with_context(|| format!("spawning module {}", node.namespace))?;
        if let Some(replaced) = self.leases.insert(node.namespace.clone(), lease) {
            self.earlier.push(replaced);
        }
        self.earlier.retain(OwnerLease::is_read);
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
        /// Since when every observation has found that the process withdrew its readiness.
        withdrawn_since: Option<Instant>,
        /// No mark was there when the bus last said ready.
        unmarked: bool,
        /// The bus said not ready beside a mark, and has not said ready since.
        reported: bool,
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

    /// Note what the bus says. `marked` is what a look for the mark, made before that, found;
    /// `withdrawn` whether there is a mark beside a module that is not ready.
    pub(super) fn note_answer(&mut self, ready: bool, marked: Option<bool>, withdrawn: bool) {
        if let ProcessObservation::Module {
            unmarked, reported, ..
        } = &mut self.observation
        {
            if ready {
                *unmarked = marked == Some(false);
                *reported = false;
            } else if withdrawn {
                *reported = true;
            }
        }
    }

    /// Whether the bus has borne out that the process withdrew its readiness.
    pub(super) fn has_reported(&self) -> bool {
        matches!(
            self.observation,
            ProcessObservation::Module { reported: true, .. }
        )
    }

    /// Whether a mark beside the report says nothing new: it may have been there while the
    /// bus said ready, as one of a context that was closed while another is ready. `false`
    /// only if a look found none before the bus last said ready.
    pub(super) fn has_left_mark(&self) -> bool {
        !matches!(
            self.observation,
            ProcessObservation::Module { unmarked: true, .. }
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
