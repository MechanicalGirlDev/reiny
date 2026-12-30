//! The failed-start limit, driven through the owner with every retry delay skipped.
//!
//! Each module is a shell script, so these tests are Unix only.

use std::path::Path;

use reiny_core::bindings::{MODULE_BINDINGS_VERSION, MODULE_REPORT_VERSION, ModuleBindings};
use tempfile::TempDir;

use super::*;
use crate::{FailurePolicy, ProviderKind, ProviderSpec, RunSpec};

const EXIT_AT_ONCE: &str = "exit 7";
pub(super) const STAY_UP: &str = "exec sleep 60";
pub(super) const EXIT_WHEN_TOLD: &str = "while [ ! -e exit-code ]; do sleep 0.01; done; \
     read code < exit-code; rm exit-code; exit $code";
/// How long a test waits for a script to exit.
const EXIT_PATIENCE: Duration = Duration::from_secs(10);
/// Time one observation may take between scheduling a retry and the test reading it.
const SCHEDULING_SLACK: Duration = Duration::from_secs(1);

/// An owner of running modules; the helpers act on the one named `module`.
pub(super) struct Deployment {
    root: TempDir,
    pub(super) owner: Owner<'static>,
    name: String,
}

impl Deployment {
    fn start(script: &str, restart: RestartPolicy) -> Result<Self> {
        Self::start_with(script, |run| run.restart = restart)
    }

    fn start_with(script: &str, configure: impl FnOnce(&mut RunSpec)) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let prepared = one_module(root.path(), script, configure)?;
        Self::own(root, prepared, &NoProcesses)
    }

    /// Start `module` running `script` and one more module per `(name, script)`.
    pub(super) fn start_beside(script: &str, others: &[(&str, &str)]) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let mut prepared = one_module(root.path(), script, |_| {})?;
        add_modules(&mut prepared, others);
        Self::own(root, prepared, &NoProcesses)
    }

    pub(super) fn observed(
        script: &str,
        observer: &'static dyn ModuleObserver,
        configure: impl FnOnce(&mut RunSpec),
    ) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let prepared = one_module(root.path(), script, configure)?;
        Self::own(root, prepared, observer)
    }

    /// Let what the owner is stopping run out of its time.
    pub(super) fn settle(&mut self) -> Result<()> {
        let mut now = Instant::now();
        while self.owner.retiring.busy() {
            now += 2 * STOP_GRACE;
            self.owner.advance(now)?;
        }
        Ok(())
    }

    /// Make the running process as old as if it had been started `by` earlier.
    pub(super) fn age(&mut self, by: Duration) -> Result<()> {
        let name = self.name.clone();
        self.age_of(&name, by)
    }

    pub(super) fn age_of(&mut self, name: &str, by: Duration) -> Result<()> {
        self.owner
            .children
            .get_mut(name)
            .context("no running process")?
            .age(by)
    }

    /// The namespace of the module `name` started beside `module`.
    pub(super) fn sibling(&self, name: &str) -> String {
        self.name.replace("/module", &format!("/{name}"))
    }

    /// Like [`Self::start_beside`] with an observer of the test's own.
    pub(super) fn observed_beside(
        script: &str,
        observer: &'static dyn ModuleObserver,
        others: &[(&str, &str)],
    ) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let mut prepared = one_module(root.path(), script, |_| {})?;
        add_modules(&mut prepared, others);
        Self::own(root, prepared, observer)
    }

    /// Deliver every module's readiness report and let the owner accept them.
    pub(super) fn accept_reports(&mut self) -> Result<()> {
        for node in &self.owner.desired.nodes {
            let report = ModuleReport {
                version: MODULE_REPORT_VERSION,
                engine: Some("zenoh".into()),
                fingerprint_version: reiny_core::SCHEMA_FINGERPRINT_VERSION,
                namespace: node.bindings.namespace.clone(),
                endpoint_namespace: node.bindings.endpoint_namespace.clone(),
                inputs: BTreeMap::new(),
                outputs: BTreeMap::new(),
            };
            let generation = self.owner.status.modules[&node.namespace].generation;
            let directory = self.owner.launcher.directory(generation);
            atomic_json(&directory.join("report.json"), &report)?;
        }
        self.owner.observe()
    }

    fn own(
        root: TempDir,
        prepared: PreparedDeployment,
        observer: &'static dyn ModuleObserver,
    ) -> Result<Self> {
        let name = prepared.nodes[0].namespace.clone();
        let mut owner = Owner::new(prepared, observer, BTreeMap::new())?;
        owner.reconcile()?;
        Ok(Self { root, owner, name })
    }

    pub(super) fn module(&self) -> &crate::ModuleStatus {
        &self.owner.status.modules[&self.name]
    }

    /// The delay of the scheduled retry, measured from just before it was scheduled.
    fn retry_delay_since(&self, since: Instant) -> Option<Duration> {
        let due = self.owner.retries.get(&self.name)?;
        Some(due.duration_since(since))
    }

    /// Observe until the running process is gone and return the delay of the retry, if any.
    fn observe_exit(&mut self) -> Result<Option<Duration>> {
        self.observe_exit_since(Instant::now())
    }

    /// Like [`Self::observe_exit`] after a call that already observes, such as `apply`:
    /// `since` is from before that call, which may have scheduled the retry itself.
    fn observe_exit_since(&mut self, mut since: Instant) -> Result<Option<Duration>> {
        let deadline = Instant::now() + EXIT_PATIENCE;
        while self.owner.children.contains_key(&self.name) {
            ensure!(Instant::now() < deadline, "the module did not exit");
            std::thread::sleep(Duration::from_millis(5));
            since = Instant::now();
            self.owner.observe()?;
        }
        Ok(self.retry_delay_since(since))
    }

    /// Start the scheduled retry. A start that fails at once schedules the next one here.
    pub(super) fn retry_now(&mut self) -> Result<Option<Duration>> {
        let due = self.owner.retries.get_mut(&self.name).context("no retry")?;
        *due = Instant::now();
        self.owner.writer.wait(Duration::from_secs(10));
        let mut observed = Instant::now();
        self.owner.observe()?;
        // Held for a moment where a child that another test starts still has a copy.
        let deadline = Instant::now() + EXIT_PATIENCE;
        while self.owner.held.contains_key(&self.name) {
            ensure!(Instant::now() < deadline, "the module stays held back");
            std::thread::sleep(Duration::from_millis(5));
            observed = Instant::now();
            self.owner.observe()?;
        }
        Ok(self.retry_delay_since(observed))
    }

    /// Deliver the running process's readiness report and let the owner accept it.
    pub(super) fn accept_report(&mut self) -> Result<()> {
        let bindings = &self.owner.desired.nodes[0].bindings;
        let report = ModuleReport {
            version: MODULE_REPORT_VERSION,
            engine: Some("zenoh".into()),
            fingerprint_version: reiny_core::SCHEMA_FINGERPRINT_VERSION,
            namespace: bindings.namespace.clone(),
            endpoint_namespace: bindings.endpoint_namespace.clone(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
        };
        let generation = self.module().generation;
        let directory = self.owner.launcher.directory(generation);
        atomic_json(&directory.join("report.json"), &report)?;
        self.owner.observe()?;
        ensure!(self.module().report.is_some(), "report was not accepted");
        Ok(())
    }

    /// Tell the script of [`EXIT_WHEN_TOLD`] to end with `code`.
    pub(super) fn tell_to_exit(&self, code: u8) -> Result<()> {
        std::fs::write(self.root.path().join("exit-code.tmp"), format!("{code}\n"))?;
        std::fs::rename(
            self.root.path().join("exit-code.tmp"),
            self.root.path().join("exit-code"),
        )?;
        Ok(())
    }

    pub(super) fn exit_with(&mut self, code: u8) -> Result<Option<Duration>> {
        self.tell_to_exit(code)?;
        self.observe_exit()
    }
}

pub(in crate::deployment::owner) fn one_module(
    root: &Path,
    script: &str,
    configure: impl FnOnce(&mut RunSpec),
) -> Result<PreparedDeployment> {
    let root = std::fs::canonicalize(root)?;
    let shell = std::fs::canonicalize("/bin/sh")?;
    let deployment = format!(
        "failed-starts-{}",
        root.file_name()
            .context("temp directory")?
            .to_string_lossy()
    );
    let namespace = format!("{deployment}/module");
    let mut run = RunSpec {
        kind: RunKind::Service,
        provider: "process".into(),
        bin: "sh".into(),
        config: None,
        args: vec!["-c".into(), script.into()],
        companions: Vec::new(),
        config_assets: Vec::new(),
        restart: RestartPolicy::OnFailure,
        on_failure: FailurePolicy::Report,
    };
    configure(&mut run);
    let node = PreparedModule {
        engine_config: None,
        namespace: namespace.clone(),
        module_dir: root.clone(),
        bundle_dir: shell.parent().context("shell directory")?.to_owned(),
        executable: shell,
        config_dir: None,
        config_bundle_dir: None,
        run,
        provider: ProviderSpec {
            kind: ProviderKind::Process,
            bin_dir: root.clone(),
            zenoh_config: None,
            connect: Vec::new(),
        },
        bindings: ModuleBindings {
            version: MODULE_BINDINGS_VERSION,
            namespace: namespace.clone(),
            endpoint_namespace: namespace,
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
            children: BTreeMap::new(),
            executables: vec!["sh".into()],
        },
        fingerprint: "unchanged".into(),
    };
    Ok(PreparedDeployment {
        engine: None,
        root,
        deployment,
        domain: "failed-start-tests".into(),
        nodes: vec![node],
        components: Vec::new(),
        component_hosts: BTreeMap::new(),
        resources: BTreeMap::new(),
    })
}

/// One more module per `(name, script)`, otherwise like the first one.
pub(super) fn add_modules(prepared: &mut PreparedDeployment, others: &[(&str, &str)]) {
    for (name, script) in others {
        let mut node = prepared.nodes[0].clone();
        node.namespace = format!("{}/{name}", prepared.deployment);
        node.bindings.namespace.clone_from(&node.namespace);
        node.bindings.endpoint_namespace.clone_from(&node.namespace);
        node.run.args = vec!["-c".into(), (*script).into()];
        prepared.nodes.push(node);
    }
}

#[track_caller]
pub(super) fn assert_delay(actual: Option<Duration>, expected: Duration) {
    assert!(
        actual.is_some_and(|actual| actual >= expected && actual < expected + SCHEDULING_SLACK),
        "delay {actual:?}, expected {expected:?}"
    );
}

/// Let the running process and its retries fail until the owner stops restarting.
fn assert_gives_up_after_three_starts(deployment: &mut Deployment, started: Instant) -> Result<()> {
    assert_delay(
        deployment.observe_exit_since(started)?,
        Duration::from_secs(2),
    );
    deployment.retry_now()?;
    assert_delay(deployment.observe_exit()?, Duration::from_secs(8));
    deployment.retry_now()?;
    assert_eq!(deployment.observe_exit()?, None);
    assert_eq!(deployment.module().phase, DeploymentPhase::Failed);
    Ok(())
}

#[test]
fn a_module_that_never_reports_is_started_three_times() -> Result<()> {
    for restart in [RestartPolicy::OnFailure, RestartPolicy::Always] {
        for code in [7, 0] {
            let mut deployment = Deployment::start(&format!("exit {code}"), restart)?;
            assert_gives_up_after_three_starts(&mut deployment, Instant::now())?;
            assert_eq!(deployment.module().generation, 3);
            let log = deployment.owner.launcher.directory(3).join("stderr.log");
            assert!(log.is_file());
            let message = format!(
                "process exited: exit status: {code}; gave up after 3 starts without a \
                 readiness report; see {}",
                log.display()
            );
            assert_eq!(deployment.module().error.as_deref(), Some(message.as_str()));
            assert_eq!(deployment.owner.status.phase, DeploymentPhase::Failed);
            assert_eq!(deployment.owner.status.error, Some(message));
        }
    }
    Ok(())
}

#[test]
fn a_spawn_error_during_a_retry_is_a_failed_start() -> Result<()> {
    let mut deployment = Deployment::start(EXIT_AT_ONCE, RestartPolicy::OnFailure)?;
    assert_delay(deployment.observe_exit()?, Duration::from_secs(2));
    deployment.owner.desired.nodes[0].executable = deployment.root.path().join("missing");
    assert_delay(deployment.retry_now()?, Duration::from_secs(8));
    deployment.retry_now()?;
    assert_eq!(deployment.owner.retries.len(), 0);
    let error = deployment.module().error.clone().context("error")?;
    assert!(error.contains("gave up after 3 starts"), "{error}");
    Ok(())
}

#[test]
fn an_accepted_report_resets_the_failed_starts() -> Result<()> {
    let mut deployment = Deployment::start(EXIT_WHEN_TOLD, RestartPolicy::OnFailure)?;
    for delay in [2, 8] {
        assert_delay(deployment.exit_with(7)?, Duration::from_secs(delay));
        deployment.retry_now()?;
    }
    deployment.accept_report()?;
    // Both scheduled retries advanced the crash backoff: 200, 400, then 800 ms.
    assert_delay(deployment.exit_with(7)?, Duration::from_millis(800));
    deployment.retry_now()?;
    for delay in [2, 8] {
        assert_delay(deployment.exit_with(7)?, Duration::from_secs(delay));
        deployment.retry_now()?;
    }
    assert_eq!(deployment.exit_with(7)?, None);
    Ok(())
}

#[test]
fn a_crash_after_a_report_keeps_restarting_with_the_backoff() -> Result<()> {
    let mut deployment = Deployment::start(EXIT_WHEN_TOLD, RestartPolicy::OnFailure)?;
    for delay in [200, 400, 800, 1600, 3200] {
        deployment.accept_report()?;
        assert_delay(deployment.exit_with(7)?, Duration::from_millis(delay));
        deployment.retry_now()?;
    }
    Ok(())
}

/// Ask the owner for a readiness wait whose deadline has already passed.
fn expired_wait_error(deployment: &Deployment) -> Result<String> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let waiter = Waiter {
        stream: TcpStream::connect(listener.local_addr()?)?,
        action: Action::WaitReady { timeout_ms: 0 },
        deadline: Some(Instant::now()),
    };
    match deployment.owner.wait_outcome(&waiter) {
        Some(Err(error)) => Ok(error.to_string()),
        outcome => anyhow::bail!("the wait did not time out: {outcome:?}"),
    }
}

#[test]
fn a_wait_timeout_names_every_failed_module() -> Result<()> {
    let mut deployment =
        Deployment::start_beside(EXIT_AT_ONCE, &[("camera", "exit 3"), ("healthy", STAY_UP)])?;
    let camera = deployment.name.replace("/module", "/camera");
    deployment.observe_exit()?;
    let failed_by = Instant::now() + EXIT_PATIENCE;
    while deployment.owner.children.contains_key(&camera) {
        ensure!(Instant::now() < failed_by, "the camera did not exit");
        std::thread::sleep(Duration::from_millis(5));
        deployment.owner.observe()?;
    }
    assert_eq!(
        expired_wait_error(&deployment)?,
        format!(
            "deployment wait timed out; failed modules:\n  \
             {camera}: process exited: exit status: 3\n  \
             {}: process exited: exit status: 7",
            deployment.name
        )
    );
    deployment.owner.stop_all()
}

#[test]
fn a_wait_timeout_without_failed_modules_is_unchanged() -> Result<()> {
    let mut deployment = Deployment::start(STAY_UP, RestartPolicy::OnFailure)?;
    assert_eq!(
        expired_wait_error(&deployment)?,
        "deployment wait timed out"
    );
    deployment.owner.stop_all()
}

#[test]
fn stopping_during_a_restart_delay_leaves_no_retry() -> Result<()> {
    let mut deployment = Deployment::start(EXIT_AT_ONCE, RestartPolicy::OnFailure)?;
    assert_delay(deployment.observe_exit()?, Duration::from_secs(2));
    deployment.owner.stop_all()?;
    assert!(deployment.owner.retries.is_empty());
    Ok(())
}

#[test]
fn giving_up_on_a_module_leaves_the_others_running() -> Result<()> {
    let mut deployment = Deployment::start_beside(EXIT_AT_ONCE, &[("healthy", STAY_UP)])?;
    let healthy = deployment.name.replace("/module", "/healthy");
    let pid = deployment.owner.status.modules[&healthy].pid;
    assert!(pid.is_some());
    assert_gives_up_after_three_starts(&mut deployment, Instant::now())?;
    assert_eq!(deployment.owner.status.modules[&healthy].pid, pid);
    assert!(deployment.owner.children.contains_key(&healthy));
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Degraded);
    deployment.owner.stop_all()
}

#[test]
fn a_successful_task_is_completed_without_a_report() -> Result<()> {
    let mut deployment = Deployment::start_with("exit 0", |run| run.kind = RunKind::Task)?;
    assert_eq!(deployment.observe_exit()?, None);
    assert_eq!(deployment.module().phase, DeploymentPhase::Completed);
    assert_eq!(deployment.module().error, None);
    assert!(deployment.owner.attempts.is_empty());
    Ok(())
}

#[test]
fn suspend_deployment_acts_on_the_first_failed_start() -> Result<()> {
    let mut deployment = Deployment::start_with(EXIT_AT_ONCE, |run| {
        run.on_failure = FailurePolicy::SuspendDeployment;
    })?;
    assert_eq!(deployment.observe_exit()?, None);
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Suspended);
    assert_eq!(deployment.module().generation, 1);
    Ok(())
}

#[test]
fn apply_retries_a_given_up_module_with_a_fresh_count() -> Result<()> {
    let mut deployment = Deployment::start(EXIT_AT_ONCE, RestartPolicy::OnFailure)?;
    assert_gives_up_after_three_starts(&mut deployment, Instant::now())?;
    let unchanged = deployment.owner.desired.clone();
    let applied = Instant::now();
    deployment.owner.apply(unchanged)?;
    assert_eq!(deployment.module().generation, 4);
    assert_gives_up_after_three_starts(&mut deployment, applied)
}

/// A module may be started by a wrapper that runs what follows its `--` (`uv run -- python
/// main.py`). The launcher's flags reach the module only because they are appended at the end.
#[test]
fn a_module_behind_a_wrapper_gets_the_launcher_flags() -> Result<()> {
    const WRAPPER: &str = r#"while [ "$1" != -- ]; do shift; done; shift; exec "$@""#;
    const MODULE: &str = r#"printf '%s\n' "$@" > seen.tmp; mv seen.tmp seen; exec sleep 60"#;
    let deployment = Deployment::start_with(STAY_UP, |run| {
        run.args = [
            "-c", WRAPPER, "wrapper", "run", "--", "/bin/sh", "-c", MODULE, "module",
        ]
        .map(String::from)
        .to_vec();
    })?;
    let seen = deployment.root.path().join("seen");
    let deadline = Instant::now() + EXIT_PATIENCE;
    while !seen.exists() {
        ensure!(
            Instant::now() < deadline,
            "the wrapped module did not start"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let seen = std::fs::read_to_string(seen)?;
    for flag in ["--name", "--domain", "--module-bindings"] {
        ensure!(
            seen.lines().any(|line| line == flag),
            "the wrapped module did not get {flag}, only: {seen:?}"
        );
    }
    Ok(())
}
