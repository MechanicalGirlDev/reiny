//! The deployment owner with a bus that hangs: a stub stands for the bus, the owner and the
//! module process are real.
#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)] // tests may fail by panicking

#[path = "../src/modulecmd/observer/bounded.rs"]
mod bounded;

use std::collections::BTreeMap;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use bounded::{Bounded, Bus, LIMITS, Limits};
use reiny::bindings::{
    MODULE_BINDINGS_VERSION, MODULE_REPORT_VERSION, ModuleBindings, ModuleReport,
};
use reiny_launch::{
    DeploymentClient, DeploymentPhase, DeploymentStatus, FailurePolicy, ModuleObserver,
    PreparedDeployment, PreparedModule, ProviderKind, ProviderSpec, RestartPolicy, RunKind,
    RunSpec, serve,
};

/// What a call on the stub does.
#[derive(Clone, Copy)]
enum Act {
    Say(bool),
    /// `true`, after this long.
    Slow(Duration),
    /// Not until the test releases this one call.
    Hang,
    Panic,
}

struct Script {
    open: Act,
    ready: Act,
    stop: Act,
    opened: usize,
    installed: usize,
    /// How many sessions an opening has, each taking `open`.
    sessions: usize,
    asked_ready: usize,
    asked_stop: usize,
    held: Vec<Sender<bool>>,
}

#[derive(Clone)]
struct Stub(Arc<Mutex<Script>>);

impl Stub {
    fn new(ready: Act, stop: Act) -> Self {
        Self(Arc::new(Mutex::new(Script {
            open: Act::Say(true),
            ready,
            stop,
            opened: 0,
            installed: 0,
            sessions: 1,
            asked_ready: 0,
            asked_stop: 0,
            held: Vec::new(),
        })))
    }

    fn script(&self) -> MutexGuard<'_, Script> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn act(&self, act: Act) -> bool {
        match act {
            Act::Say(answer) => answer,
            Act::Slow(wait) => {
                std::thread::sleep(wait);
                true
            }
            Act::Hang => {
                let (release, released) = channel();
                self.script().held.push(release);
                released.recv().unwrap_or(false)
            }
            Act::Panic => panic!("the stub panics"),
        }
    }

    /// Let the oldest held call return `answer`.
    fn release(&self, answer: bool) {
        let held = self.script().held.remove(0);
        held.send(answer).expect("the held call is waiting");
        std::thread::sleep(Duration::from_millis(100));
    }
}

impl Bus for Stub {
    type Plan = ();

    fn open(&self, _: &PreparedDeployment, opened: &dyn Fn()) -> Result<()> {
        let (act, sessions) = {
            let mut script = self.script();
            script.opened += 1;
            (script.open, script.sessions)
        };
        for _ in 0..sessions {
            self.act(act);
            opened();
        }
        Ok(())
    }

    fn install(&self, (): ()) -> Result<()> {
        self.script().installed += 1;
        Ok(())
    }

    fn ready(&self, _: &str) -> Result<bool> {
        let act = {
            let mut script = self.script();
            script.asked_ready += 1;
            script.ready
        };
        Ok(self.act(act))
    }

    fn request_stop(&self, _: &str, _: Vec<u8>) -> Result<()> {
        let act = {
            let mut script = self.script();
            script.asked_stop += 1;
            script.stop
        };
        ensure!(self.act(act), "the stub refused to stop");
        Ok(())
    }
}

/// `call` on a thread of its own, so that a test fails instead of hanging.
fn within<T: Send + 'static>(
    limit: Duration,
    what: &str,
    call: impl FnOnce() -> T + Send + 'static,
) -> Result<T> {
    let (answer, answers) = channel();
    std::thread::spawn(move || answer.send(call()));
    answers
        .recv_timeout(limit)
        .with_context(|| format!("{what}: nothing after {limit:?}"))
}

/// A module that writes its report, ignores every signal it can and ends by itself only long
/// after the test.
const MODULE: &str = r#"#!/bin/sh
trap '' TERM INT HUP
printf '%s' "$REINY_MODULE_REPORT" > "$2.tmp" && mv "$2.tmp" "$2"
printf '%s' "$1" > "$REINY_MODULE_REPORT.tmp" && mv "$REINY_MODULE_REPORT.tmp" "$REINY_MODULE_REPORT"
exec sleep 90
"#;

fn prepared(directory: &Path) -> Result<PreparedDeployment> {
    let root = std::fs::canonicalize(directory)?;
    let bundle = root.join("bundle");
    std::fs::create_dir(&bundle)?;
    // Copied by another process: a script this one still holds open for writing cannot start.
    let source = root.join("module.source");
    std::fs::File::create(&source)?.write_all(MODULE.as_bytes())?;
    let executable = bundle.join("module");
    ensure!(
        std::process::Command::new("cp")
            .args([&source, &executable])
            .status()?
            .success(),
        "copying the module"
    );
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755))?;
    let deployment = format!(
        "test-{}",
        directory
            .file_name()
            .context("temp name")?
            .to_string_lossy()
    );
    let namespace = format!("{deployment}/node");
    let report = ModuleReport {
        version: MODULE_REPORT_VERSION,
        engine: Some("zenoh".into()),
        fingerprint_version: reiny::SCHEMA_FINGERPRINT_VERSION,
        namespace: namespace.clone(),
        endpoint_namespace: namespace.clone(),
        inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
    };
    let node = PreparedModule {
        engine_config: None,
        namespace: namespace.clone(),
        module_dir: root.clone(),
        executable,
        bundle_dir: bundle,
        config_dir: None,
        config_bundle_dir: None,
        run: RunSpec {
            kind: RunKind::Service,
            provider: "process".into(),
            bin: "module".into(),
            config: None,
            args: vec![
                serde_json::to_string(&report)?,
                root.join("report-path").display().to_string(),
            ],
            companions: Vec::new(),
            config_assets: Vec::new(),
            restart: RestartPolicy::Manual,
            on_failure: FailurePolicy::Report,
        },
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
            executables: vec!["module".into()],
        },
        fingerprint: "initial".into(),
    };
    Ok(PreparedDeployment {
        engine: None,
        root,
        deployment,
        domain: "deployment-tests".into(),
        nodes: vec![node],
        components: Vec::new(),
        component_hosts: BTreeMap::new(),
        resources: BTreeMap::new(),
    })
}

struct Running {
    directory: tempfile::TempDir,
    stub: Stub,
    stop: Arc<AtomicBool>,
    owner: Option<JoinHandle<Result<()>>>,
    client: DeploymentClient,
    /// How long the owner took to answer its first request.
    first_answer: Duration,
}

impl Running {
    fn start(ready: Act, stop_request: Act) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let plan = prepared(directory.path())?;
        Self::serving(directory, plan, Stub::new(ready, stop_request))
    }

    fn serving(directory: tempfile::TempDir, plan: PreparedDeployment, stub: Stub) -> Result<Self> {
        Self::serving_with(directory, plan, stub, LIMITS)
    }

    fn serving_with(
        directory: tempfile::TempDir,
        plan: PreparedDeployment,
        stub: Stub,
        limits: Limits,
    ) -> Result<Self> {
        let root = plan.root.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let observer = Bounded::new(stub.clone(), limits, Arc::clone(&stop));
        let (listening, listens) = channel();
        let flag = Arc::clone(&stop);
        let owner = std::thread::spawn(move || {
            serve(plan, &observer, &flag, &|| {
                listening.send(()).context("nobody waits for the owner")
            })
        });
        listens.recv_timeout(Duration::from_secs(15))?;
        let asked = Instant::now();
        let client = within(Duration::from_secs(12), "finding the owner", move || {
            DeploymentClient::find(&root)
        })??
        .context("no owner")?;
        let first_answer = asked.elapsed();
        Ok(Self {
            directory,
            stub,
            stop,
            owner: Some(owner),
            client,
            first_answer,
        })
    }

    fn status(&self, limit: Duration) -> Result<DeploymentStatus> {
        let client = self.client.clone();
        within(limit, "status", move || client.status())?
    }

    /// The first status in which the module is `phase`.
    fn module_in(&self, phase: DeploymentPhase, limit: Duration) -> Result<DeploymentStatus> {
        let deadline = Instant::now() + limit;
        loop {
            let status = self.status(Duration::from_secs(12))?;
            if status.modules.values().any(|module| module.phase == phase) {
                return Ok(status);
            }
            ensure!(
                Instant::now() < deadline,
                "the module is not {phase:?}: {:?}",
                status
                    .modules
                    .values()
                    .map(|module| module.phase)
                    .collect::<Vec<_>>()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn pid(&self) -> Result<u32> {
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            let status = self.status(Duration::from_secs(12))?;
            if let Some(pid) = status.modules.values().find_map(|module| module.pid) {
                return Ok(pid);
            }
            ensure!(Instant::now() < deadline, "the module never ran");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn report_path(&self) -> Result<PathBuf> {
        Ok(std::fs::read_to_string(self.directory.path().join("report-path"))?.into())
    }

    fn joined(&mut self, limit: Duration) -> Result<()> {
        let owner = self.owner.take().context("owner already joined")?;
        within(limit, "the owner's end", move || owner.join())?
            .map_err(|_| anyhow::anyhow!("the owner panicked"))?
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if self.owner.is_some()
            && let Err(error) = self.joined(Duration::from_secs(20))
        {
            eprintln!("the owner did not end: {error:#}");
        }
    }
}

fn alive(pid: u32) -> bool {
    Path::new(&format!("/proc/{pid}")).exists()
}

const HANG: Act = Act::Hang;
const YES: Act = Act::Say(true);

#[test]
fn status_and_stop_work_while_readiness_never_returns() -> Result<()> {
    let mut running = Running::start(HANG, YES)?;
    let pid = running.pid()?;
    let asked = Instant::now();
    running.status(Duration::from_secs(12))?;
    let status_after = asked.elapsed();
    let client = running.client.clone();
    let asked = Instant::now();
    let stopped = within(Duration::from_secs(12), "stop", move || client.stop())??;
    println!(
        "TABLE ready-never-returns: first status {:.1?}, then {status_after:.1?}, stop {:.1?}",
        running.first_answer,
        asked.elapsed()
    );
    ensure!(
        stopped.phase == DeploymentPhase::Stopped,
        "{:?}",
        stopped.phase
    );
    ensure!(!alive(pid), "the module survived the stop");
    ensure!(
        running.stub.script().asked_ready == 1,
        "a second query was started"
    );
    running.joined(Duration::from_secs(5))
}

#[test]
fn a_stop_request_that_never_returns_ends_in_the_kill() -> Result<()> {
    let mut running = Running::start(YES, HANG)?;
    running.module_in(DeploymentPhase::Ready, Duration::from_secs(12))?;
    let pid = running.pid()?;
    let client = running.client.clone();
    let asked = Instant::now();
    within(Duration::from_secs(12), "stop", move || client.stop())??;
    let took = asked.elapsed();
    println!("TABLE request_stop-never-returns: stop {took:.1?}");
    ensure!(!alive(pid), "the module survived the stop");
    // 2 s for the answer and 2 s of grace. No upper bound: that would measure the host.
    ensure!(took >= Duration::from_millis(3800), "killed after {took:?}");
    running.joined(Duration::from_secs(5))
}

/// SIGTERM and Ctrl+C set the flag that is set here.
#[test]
fn a_signalled_owner_ends_while_no_call_returns() -> Result<()> {
    let mut running = Running::start(HANG, HANG)?;
    let pid = running.pid()?;
    let asked = Instant::now();
    running.stop.store(true, Ordering::Release);
    running.joined(Duration::from_secs(15))?;
    println!(
        "TABLE signal-while-nothing-returns: owner ends {:.1?}",
        asked.elapsed()
    );
    ensure!(!alive(pid), "the module survived the owner");
    Ok(())
}

#[test]
fn a_ready_module_is_degraded_while_the_bus_is_silent_and_ready_again() -> Result<()> {
    let running = Running::start(YES, YES)?;
    running.module_in(DeploymentPhase::Ready, Duration::from_secs(12))?;
    let pid = running.pid()?;
    let silent = Instant::now();
    running.stub.script().ready = HANG;
    running.module_in(DeploymentPhase::Degraded, Duration::from_secs(12))?;
    println!(
        "TABLE bus-silent-while-ready: Degraded after {:.1?}",
        silent.elapsed()
    );
    // Longer than the grace of a module that withdrew its readiness.
    std::thread::sleep(Duration::from_secs(4));
    let status = running.module_in(DeploymentPhase::Degraded, Duration::from_secs(1))?;
    ensure!(status.phase == DeploymentPhase::Degraded && alive(pid));
    running.stub.script().ready = YES;
    running.stub.release(false);
    running.module_in(DeploymentPhase::Ready, Duration::from_secs(5))?;
    ensure!(running.pid()? == pid, "the module was replaced");
    Ok(())
}

/// `reiny status` says after 5 s that the owner does not answer; a query that hangs must not
/// use that up.
#[test]
fn status_is_answered_while_the_first_query_hangs() -> Result<()> {
    let running = Running::start(YES, YES)?;
    running.module_in(DeploymentPhase::Ready, Duration::from_secs(12))?;
    running.stub.script().ready = HANG;
    let until = Instant::now() + Duration::from_secs(6);
    let mut slowest = Duration::ZERO;
    while Instant::now() < until {
        let asked = Instant::now();
        running.status(Duration::from_secs(12))?;
        slowest = slowest.max(asked.elapsed());
        std::thread::sleep(Duration::from_millis(50));
    }
    println!("TABLE status-while-first-query-hangs: slowest {slowest:.1?}");
    ensure!(slowest < Duration::from_secs(4), "status took {slowest:?}");
    Ok(())
}

/// Without an answer nothing new is concluded: a mark alone may be of one context of several.
#[test]
fn a_fault_marked_while_the_bus_is_silent_is_acted_on_once_it_answers() -> Result<()> {
    let running = Running::start(YES, YES)?;
    running.module_in(DeploymentPhase::Ready, Duration::from_secs(12))?;
    let pid = running.pid()?;
    running.stub.script().ready = HANG;
    running.module_in(DeploymentPhase::Degraded, Duration::from_secs(12))?;
    let mut mark = running.report_path()?.into_os_string();
    mark.push(".withdrawn");
    std::fs::write(mark, b"")?;
    std::thread::sleep(Duration::from_secs(4));
    ensure!(alive(pid), "stopped without an answer");
    running.stub.script().ready = Act::Say(false);
    running.stub.release(false);
    running.module_in(DeploymentPhase::Failed, Duration::from_secs(12))?;
    ensure!(!alive(pid), "the faulty module still runs");
    Ok(())
}

#[test]
fn answers_that_take_1_1_s_leave_the_deployment_ready() -> Result<()> {
    let running = Running::start(YES, YES)?;
    running.module_in(DeploymentPhase::Ready, Duration::from_secs(12))?;
    running.stub.script().ready = Act::Slow(Duration::from_millis(1100));
    let until = Instant::now() + Duration::from_secs(8);
    let (mut looks, mut other) = (0, 0);
    while Instant::now() < until {
        looks += 1;
        if running.status(Duration::from_secs(12))?.phase != DeploymentPhase::Ready {
            other += 1;
        }
    }
    println!("TABLE answers-take-1.1s: {looks} status answers, {other} not Ready");
    ensure!(looks >= 5 && other == 0, "{other} of {looks} not Ready");
    Ok(())
}

#[test]
fn a_start_the_bus_never_answers_fails_at_the_start_deadline() -> Result<()> {
    let started = Instant::now();
    let running = Running::start(HANG, YES)?;
    let pid = running.pid()?;
    running.module_in(DeploymentPhase::Failed, Duration::from_secs(45))?;
    println!(
        "TABLE start-never-answered: Failed after {:.1?}",
        started.elapsed()
    );
    ensure!(!alive(pid), "the module survived its failed start");
    Ok(())
}

const SHORT: Limits = Limits {
    ready: Duration::from_millis(200),
    stop: Duration::from_millis(200),
    open: Duration::from_millis(400),
};

fn bounded(stub: &Stub, limits: Limits) -> Arc<Bounded<Stub>> {
    Arc::new(Bounded::new(stub.clone(), limits, Arc::default()))
}

fn unanswered(observer: &Arc<Bounded<Stub>>) -> bool {
    ready(observer).is_err_and(|error| {
        error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|it| it.kind() == std::io::ErrorKind::TimedOut)
    })
}

fn ready(observer: &Arc<Bounded<Stub>>) -> Result<bool> {
    let observer = Arc::clone(observer);
    within(Duration::from_secs(5), "ready", move || {
        observer.ready("node")
    })?
}

fn request_stop(observer: &Arc<Bounded<Stub>>) -> Result<Result<()>> {
    let observer = Arc::clone(observer);
    within(Duration::from_secs(5), "request_stop", move || {
        observer.request_stop("node")
    })
}

#[test]
fn a_late_readiness_answer_is_never_used() -> Result<()> {
    let stub = Stub::new(HANG, YES);
    let observer = bounded(&stub, SHORT);
    ensure!(unanswered(&observer), "no answer");
    let asked = Instant::now();
    for _ in 0..100 {
        ensure!(unanswered(&observer));
    }
    ensure!(
        asked.elapsed() < Duration::from_secs(1),
        "calls waited again"
    );
    ensure!(stub.script().asked_ready == 1, "a second query was started");
    // The process that was asked about is gone; the next one is not ready yet.
    stub.script().ready = Act::Say(false);
    stub.release(true);
    ensure!(
        !ready(&observer)?,
        "the late `true` was taken for a new process"
    );
    ensure!(stub.script().asked_ready == 2);
    Ok(())
}

#[test]
fn a_hung_stop_request_does_not_keep_the_next_one_back() -> Result<()> {
    let stub = Stub::new(YES, HANG);
    let observer = bounded(&stub, SHORT);
    ensure!(
        request_stop(&observer)?.is_err(),
        "the old process did not answer"
    );
    stub.script().stop = YES;
    request_stop(&observer)??;
    ensure!(
        stub.script().asked_stop == 2,
        "the new process was not asked"
    );
    // The answer to the old request comes while a later one gets none.
    stub.script().stop = HANG;
    stub.release(true);
    ensure!(
        request_stop(&observer)?.is_err(),
        "the late answer was taken"
    );
    Ok(())
}

#[test]
fn hung_stop_requests_are_bounded_per_module() -> Result<()> {
    let stub = Stub::new(YES, HANG);
    let observer = bounded(&stub, SHORT);
    for _ in 0..12 {
        ensure!(request_stop(&observer)?.is_err());
    }
    ensure!(
        stub.script().asked_stop == 8,
        "asked {}",
        stub.script().asked_stop
    );
    // One that comes back makes room again.
    stub.release(true);
    ensure!(request_stop(&observer)?.is_err());
    ensure!(stub.script().asked_stop == 9);
    Ok(())
}

#[test]
fn an_answer_is_handed_on_while_other_calls_hang() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let plan = prepared(directory.path())?;
    let stub = Stub::new(HANG, HANG);
    stub.script().open = HANG;
    let observer = bounded(&stub, LIMITS);
    // One call of each kind waits for the bus.
    let (asking, stopping, opening) = (
        Arc::clone(&observer),
        Arc::clone(&observer),
        Arc::clone(&observer),
    );
    let waiting = [
        std::thread::spawn(move || drop(asking.ready("node"))),
        std::thread::spawn(move || drop(stopping.request_stop("node"))),
        std::thread::spawn(move || drop(opening.configure(&plan))),
    ];
    let deadline = Instant::now() + Duration::from_secs(2);
    while stub.script().held.len() < waiting.len() {
        ensure!(Instant::now() < deadline, "the calls did not start");
        std::thread::sleep(Duration::from_millis(10));
    }
    stub.script().stop = YES;
    let asked = Instant::now();
    request_stop(&observer)??;
    let took = asked.elapsed();
    println!("TABLE answered-while-others-hang: {took:.1?}");
    ensure!(
        took < Duration::from_millis(500),
        "the answer waited {took:?}"
    );
    ensure!(
        waiting.iter().all(|call| !call.is_finished()),
        "the answer came after another call"
    );
    for _ in &waiting {
        stub.release(true);
    }
    for call in waiting {
        call.join()
            .map_err(|_| anyhow::anyhow!("a call panicked"))?;
    }
    Ok(())
}

/// The owner gives a module that has answered longer to end, so `Ok` must mean that it has.
#[test]
fn no_answer_is_never_ok() -> Result<()> {
    let stub = Stub::new(YES, Act::Say(false));
    let observer = bounded(&stub, SHORT);
    ensure!(request_stop(&observer)?.is_err(), "the bus's own error");
    stub.script().stop = Act::Panic;
    ensure!(request_stop(&observer)?.is_err(), "a call that panicked");
    stub.script().stop = HANG;
    for _ in 0..8 {
        ensure!(request_stop(&observer)?.is_err(), "a call over its limit");
    }
    let asked = stub.script().asked_stop;
    stub.script().stop = YES;
    ensure!(
        request_stop(&observer)?.is_err(),
        "a request that was not sent"
    );
    ensure!(stub.script().asked_stop == asked);
    Ok(())
}

fn configure(observer: &Arc<Bounded<Stub>>, plan: &PreparedDeployment) -> Result<Result<()>> {
    let (observer, plan) = (Arc::clone(observer), plan.clone());
    within(Duration::from_secs(5), "configure", move || {
        observer.configure(&plan)
    })
}

fn refusal(result: Result<()>) -> Result<String> {
    match result {
        Ok(()) => bail!("configure succeeded"),
        Err(error) => Ok(error.to_string()),
    }
}

#[test]
fn opening_sessions_ends_at_its_limit_and_what_comes_late_is_not_installed() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let plan = prepared(directory.path())?;
    let stub = Stub::new(YES, YES);
    stub.script().open = HANG;
    let observer = bounded(&stub, SHORT);
    let error = refusal(configure(&observer, &plan)?)?;
    ensure!(error.contains("does not answer"), "{error}");
    let error = refusal(configure(&observer, &plan)?)?;
    ensure!(error.contains("still being opened"), "{error}");
    ensure!(stub.script().opened == 1, "a second open was started");
    stub.release(true);
    ensure!(stub.script().installed == 0, "a late plan was installed");
    stub.script().open = YES;
    configure(&observer, &plan)??;
    ensure!(stub.script().installed == 1);
    Ok(())
}

#[test]
fn opening_sessions_is_given_up_for_a_stop() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let plan = prepared(directory.path())?;
    std::fs::create_dir(plan.root.join(".reiny"))?;
    // Nothing to open, and a stop already asked for: the plan is taken.
    let stopping_stub = Stub::new(YES, YES);
    stopping_stub.script().open = Act::Slow(Duration::from_millis(300));
    let stopping = Arc::new(Bounded::new(
        stopping_stub,
        LIMITS,
        Arc::new(AtomicBool::new(true)),
    ));
    configure(&stopping, &plan)??;
    for signalled in [true, false] {
        let stub = Stub::new(YES, YES);
        stub.script().open = HANG;
        let flag = Arc::new(AtomicBool::new(false));
        let observer = Arc::new(Bounded::new(stub.clone(), LIMITS, Arc::clone(&flag)));
        let root = plan.root.clone();
        let asked = Instant::now();
        let asking = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            if signalled {
                flag.store(true, Ordering::Release);
            } else {
                // There is no owner to answer; the note of the stop is what counts.
                assert!(reiny_launch::stop(&root).is_err());
            }
        });
        let error = refusal(configure(&observer, &plan)?)?;
        println!(
            "TABLE open-never-returns, stop by {}: given up after {:.1?}",
            if signalled { "signal" } else { "reiny stop" },
            asked.elapsed()
        );
        ensure!(error.contains("a stop was asked for"), "{error}");
        asking
            .join()
            .map_err(|_| anyhow::anyhow!("asking panicked"))?;
    }
    Ok(())
}

/// A stop can come while the owner still ends the modules that a new plan replaces, before
/// the sessions of that plan are asked for.
#[test]
fn a_stop_before_the_sessions_are_asked_for_cuts_the_opening_short() -> Result<()> {
    let running = Running::start(YES, YES)?;
    running.module_in(DeploymentPhase::Ready, Duration::from_secs(12))?;
    let root = std::fs::canonicalize(running.directory.path())?;
    let mut next: PreparedDeployment =
        serde_json::from_slice(&std::fs::read(root.join(".reiny/prepared.json"))?)?;
    for node in &mut next.nodes {
        node.fingerprint = "next".into();
    }
    running.stub.script().open = HANG;
    let client = running.client.clone();
    let applying = std::thread::spawn(move || client.apply(&next));
    let deadline = Instant::now() + Duration::from_secs(12);
    while running.stub.script().asked_stop == 0 {
        ensure!(Instant::now() < deadline, "nothing was replaced");
        std::thread::sleep(Duration::from_millis(10));
    }
    ensure!(
        running.stub.script().opened == 1,
        "the new sessions are asked for already"
    );
    let asked = Instant::now();
    let stopped = within(Duration::from_secs(60), "stop", move || {
        reiny_launch::stop(&root)
    })??;
    let took = asked.elapsed();
    println!("TABLE stop-before-the-opening: stop {took:.1?}");
    ensure!(took < Duration::from_secs(10), "stop took {took:?}");
    ensure!(stopped.phase == DeploymentPhase::Stopped);
    ensure!(
        applying
            .join()
            .map_err(|_| anyhow::anyhow!("apply"))?
            .is_err()
    );
    Ok(())
}

/// An `Err` from `ready` ends the whole deployment, which a bus call that cannot be made
/// must not.
#[test]
fn without_a_thread_there_is_no_answer() -> Result<()> {
    let observer = Bounded::new(Stub::new(YES, YES), LIMITS, Arc::default());
    ensure!(observer.ready("node")?, "with a thread");
    observer.no_threads.store(true, Ordering::Relaxed);
    ensure!(observer.ready("node").is_err(), "ready without a thread");
    ensure!(
        observer.request_stop("node").is_err(),
        "a stop is not answered"
    );
    observer.no_threads.store(false, Ordering::Relaxed);
    ensure!(observer.ready("node")?, "with a thread again");
    Ok(())
}

/// One line when the bus stops answering and one when it answers again, not one per query.
#[test]
fn a_silent_bus_is_logged_once_per_change() -> Result<()> {
    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);
    impl Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .finish();
    // With a single subscriber alive a callsite first reached elsewhere stays disabled.
    let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    tracing::subscriber::with_default(subscriber, || {
        let stub = Stub::new(HANG, YES);
        let observer = Bounded::new(stub.clone(), SHORT, Arc::default());
        for _ in 0..3 {
            observer.ready("node").ok();
        }
        // The next query gets no answer either.
        stub.release(false);
        observer.ready("node").ok();
        stub.script().ready = YES;
        stub.release(false);
        for _ in 0..3 {
            observer.ready("node").ok();
        }
        anyhow::Ok(())
    })?;
    let text = String::from_utf8(log.0.lock().unwrap().clone())?;
    let lines = |needle: &str| text.lines().filter(|line| line.contains(needle)).count();
    ensure!(lines("the bus does not answer") == 1, "{text}");
    ensure!(lines("the bus answers again") == 1, "{text}");
    Ok(())
}

/// A module that cleans up when the lease of its owner ends, as one built on the SDK does,
/// and notes that it did. It takes no notice of anything else.
const CLEANS: &str = r#"#!/bin/sh
trap '' TERM INT HUP
printf '%s' "$1" > "$REINY_MODULE_REPORT.tmp" && mv "$REINY_MODULE_REPORT.tmp" "$REINY_MODULE_REPORT"
cat "/proc/self/fd/${REINY_OWNER_LEASE%%:*}" > /dev/null
sleep "${3:-0}"
: > "$2"
"#;

/// A module that fails once `<mark>.go` exists.
const FAILS: &str = r#"#!/bin/sh
printf '%s' "$1" > "$REINY_MODULE_REPORT.tmp" && mv "$REINY_MODULE_REPORT.tmp" "$REINY_MODULE_REPORT"
while [ ! -e "$2.go" ]; do sleep 0.05; done
exit 1
"#;

fn script(root: &Path, name: &str, text: &str) -> Result<PathBuf> {
    let source = root.join(format!("{name}.source"));
    std::fs::File::create(&source)?.write_all(text.as_bytes())?;
    let executable = root.join("bundle").join(name);
    ensure!(
        std::process::Command::new("cp")
            .args([&source, &executable])
            .status()?
            .success(),
        "copying the module"
    );
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755))?;
    Ok(executable)
}

/// The modules `names`, each running `CLEANS`, and with `failing` one more that can be made
/// to fail and then suspends the deployment.
fn cleaning(directory: &Path, names: &[&str], failing: bool) -> Result<PreparedDeployment> {
    let mut plan = prepared(directory)?;
    let template = plan.nodes.pop().context("the template")?;
    let cleans = script(&plan.root, "cleans", CLEANS)?;
    let fails = script(&plan.root, "fails", FAILS)?;
    for name in names.iter().copied().chain(failing.then_some("failing")) {
        let mut node = template.clone();
        node.namespace = format!("{}/{name}", plan.deployment);
        node.bindings.namespace.clone_from(&node.namespace);
        node.bindings.endpoint_namespace.clone_from(&node.namespace);
        let report = ModuleReport {
            version: MODULE_REPORT_VERSION,
            engine: Some("zenoh".into()),
            fingerprint_version: reiny::SCHEMA_FINGERPRINT_VERSION,
            namespace: node.namespace.clone(),
            endpoint_namespace: node.namespace.clone(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
        };
        node.run.args = vec![
            serde_json::to_string(&report)?,
            plan.root.join(name).display().to_string(),
        ];
        if name == "failing" {
            node.executable.clone_from(&fails);
            node.run.on_failure = FailurePolicy::SuspendDeployment;
        } else {
            node.executable.clone_from(&cleans);
        }
        plan.nodes.push(node);
    }
    Ok(plan)
}

/// The process of each module, once all of them are ready.
fn all_ready(running: &Running) -> Result<BTreeMap<String, u32>> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let status = running.status(Duration::from_secs(12))?;
        if status
            .modules
            .values()
            .all(|module| module.phase == DeploymentPhase::Ready)
        {
            return status
                .modules
                .iter()
                .map(|(name, module)| {
                    let name = name.rsplit('/').next().context("name")?.to_owned();
                    Ok((name, module.pid.context("no process")?))
                })
                .collect();
        }
        ensure!(Instant::now() < deadline, "not ready: {:?}", status.phase);
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn gone(pids: &[u32]) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    while pids.iter().any(|pid| alive(*pid)) {
        ensure!(Instant::now() < deadline, "the modules still run");
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

const THREE: [&str; 3] = ["a", "b", "c"];

#[derive(Clone, Copy, Debug)]
enum Way {
    /// `reiny stop`, and Ctrl+C at a foreground `apply`, which sends the same request.
    Stop,
    /// What the signal handlers of the owner do.
    Signal,
    Suspend,
}

/// How many of the three modules have cleaned up, when the owner stopped them `way` and no
/// request was answered as `stop_request` says.
fn cleaned_up(way: Way, stop_request: Act) -> Result<usize> {
    let directory = tempfile::tempdir()?;
    let plan = cleaning(directory.path(), &THREE, matches!(way, Way::Suspend))?;
    let root = plan.root.clone();
    let running = Running::serving(directory, plan, Stub::new(YES, stop_request))?;
    let pids = all_ready(&running)?;
    match way {
        Way::Stop => {
            let at = root.clone();
            within(Duration::from_secs(60), "stop", move || {
                reiny_launch::stop(&at)
            })??;
        }
        Way::Signal => running.stop.store(true, Ordering::Release),
        Way::Suspend => std::fs::write(root.join("failing.go"), "")?,
    }
    gone(&pids.values().copied().collect::<Vec<_>>())?;
    Ok(THREE.iter().filter(|name| root.join(name).exists()).count())
}

fn cleans_up_without_an_answer(way: Way) -> Result<()> {
    let cleaned = cleaned_up(way, HANG)?;
    println!("TABLE cleanup-{way:?}-without-an-answer: {cleaned} of 3");
    ensure!(cleaned == 3, "{cleaned} of 3 cleaned up");
    Ok(())
}

#[test]
fn a_stop_that_the_bus_swallows_still_lets_modules_clean_up() -> Result<()> {
    cleans_up_without_an_answer(Way::Stop)
}

#[test]
fn a_signal_to_the_owner_of_a_hanging_bus_still_lets_modules_clean_up() -> Result<()> {
    cleans_up_without_an_answer(Way::Signal)
}

#[test]
fn a_suspension_with_a_hanging_bus_still_lets_modules_clean_up() -> Result<()> {
    cleans_up_without_an_answer(Way::Suspend)
}

/// With the 2 s of grace that follow, a module whose request is never answered is gone 4 s
/// after it. That its lease ends then, and that it cleans up, the tests below show; a bound on
/// the time of a whole stop would measure the host.
#[test]
fn a_stop_request_is_given_up_after_2_s() {
    assert_eq!(LIMITS.stop, Duration::from_secs(2));
}

/// The SDK of the module `pid` reports a fault: it marks its report and is no longer ready.
/// Returns once the owner has asked it to stop.
fn fault(stub: &Stub, pid: u32) -> Result<Instant> {
    let environment = std::fs::read(format!("/proc/{pid}/environ"))?;
    let mut mark = environment
        .split(|byte| *byte == 0)
        .find_map(|it| it.strip_prefix(b"REINY_MODULE_REPORT="))
        .map(|it| String::from_utf8_lossy(it).into_owned())
        .context("the report of the module")?;
    mark.push_str(".withdrawn");
    std::fs::write(mark, b"")?;
    stub.script().ready = Act::Say(false);
    let deadline = Instant::now() + Duration::from_secs(20);
    while stub.script().asked_stop == 0 {
        ensure!(Instant::now() < deadline, "never asked to stop");
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(Instant::now())
}

/// A module that takes no notice of anything.
const DEAF: &str = r#"#!/bin/sh
trap '' TERM INT HUP
printf '%s' "$1" > "$REINY_MODULE_REPORT.tmp" && mv "$REINY_MODULE_REPORT.tmp" "$REINY_MODULE_REPORT"
exec sleep 100
"#;

#[test]
fn a_module_that_does_not_end_is_killed_on_time_on_a_silent_bus() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let mut plan = cleaning(directory.path(), &["a", "b"], false)?;
    plan.nodes[0].executable = script(&plan.root, "deaf", DEAF)?;
    let stub = Stub::new(YES, HANG);
    let limits = Limits {
        ready: Duration::from_secs(60),
        ..LIMITS
    };
    let running = Running::serving_with(directory, plan, stub.clone(), limits)?;
    let pids = all_ready(&running)?;
    let asked = fault(&stub, pids["a"])?;
    std::thread::sleep(Duration::from_millis(1500));
    stub.script().ready = HANG;
    let deadline = Instant::now() + Duration::from_secs(20);
    while alive(pids["a"]) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let killed = (!alive(pids["a"])).then(|| asked.elapsed());
    stub.script().ready = YES;
    for held in std::mem::take(&mut stub.script().held) {
        // A call that was given up has no receiver left.
        let _ = held.send(true);
    }
    println!("TABLE silent bus, a module that does not end: gone after {killed:.1?}");
    ensure!(killed.is_some(), "not killed while the bus was silent");
    Ok(())
}

/// The module `a` is stopped for a fault, its request is never answered, and `silent` after
/// the request the readiness queries stop returning. The limit of a query is long, so that
/// nothing that waits for one can happen meanwhile. With `replace_b` an `apply` that replaces
/// `b`, and whose sessions never open, comes then: the limit is the real one, or the `apply`
/// would not be heard.
fn cleans_up_while_the_loop_waits(silent: Duration, replace_b: bool) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let plan = cleaning(directory.path(), &["a", "b"], false)?;
    let root = plan.root.clone();
    // The cleanup takes 0.3 s.
    script(
        &root,
        "cleans",
        &CLEANS.replace(": > \"$2\"", "sleep 0.3\n: > \"$2\""),
    )?;
    let stub = Stub::new(YES, HANG);
    let limits = Limits {
        ready: if replace_b {
            LIMITS.ready
        } else {
            Duration::from_secs(60)
        },
        ..LIMITS
    };
    let mut next = plan.clone();
    next.nodes[1].fingerprint = "next".into();
    let running = Running::serving_with(directory, plan, stub.clone(), limits)?;
    let pids = all_ready(&running)?;
    let asked = fault(&stub, pids["a"])?;
    std::thread::sleep(silent);
    stub.script().ready = HANG;
    let apply = replace_b.then(|| {
        stub.script().open = HANG;
        let client = running.client.clone();
        std::thread::spawn(move || client.apply(&next))
    });
    let expected: &[&str] = if replace_b { &["a", "b"] } else { &["a"] };
    let all = || expected.iter().all(|name| root.join(name).exists());
    let deadline = Instant::now() + Duration::from_secs(20);
    while !all() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let cleaned = all().then(|| asked.elapsed());
    // Let the loop go on.
    stub.script().ready = YES;
    stub.script().open = YES;
    for held in std::mem::take(&mut stub.script().held) {
        // A stop request that was given up has no receiver left.
        let _ = held.send(true);
    }
    if let Some(apply) = apply {
        // How it ends is not the matter here.
        drop(apply.join());
    }
    println!("TABLE silent {silent:?} after the request: cleaned up after {cleaned:.1?}");
    ensure!(cleaned.is_some(), "no cleanup while the loop waited");
    Ok(())
}

#[test]
fn a_bus_silent_0_5_s_after_the_request_keeps_no_cleanup_back() -> Result<()> {
    cleans_up_while_the_loop_waits(Duration::from_millis(500), false)
}

#[test]
fn a_bus_silent_1_5_s_after_the_request_keeps_no_cleanup_back() -> Result<()> {
    cleans_up_while_the_loop_waits(Duration::from_millis(1500), false)
}

#[test]
fn a_bus_silent_1_9_s_after_the_request_keeps_no_cleanup_back() -> Result<()> {
    cleans_up_while_the_loop_waits(Duration::from_millis(1900), false)
}

#[test]
fn a_bus_silent_during_an_apply_keeps_no_cleanup_back() -> Result<()> {
    cleans_up_while_the_loop_waits(Duration::from_millis(1500), true)
}

/// A module that has just reported a fault is asked first by a stop. Without an answer its
/// lease ends as any other's, and the healthy one is asked only after it.
#[test]
fn a_stop_without_answers_lets_a_reported_module_clean_up_first() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let mut plan = cleaning(directory.path(), &["a", "b"], false)?;
    // `a` takes its time: asked together with it, `b` would note its cleanup first.
    plan.nodes[0].run.args.push("1".into());
    let root = plan.root.clone();
    let stub = Stub::new(YES, HANG);
    let running = Running::serving(directory, plan, stub.clone())?;
    let pids = all_ready(&running)?;
    let environment = std::fs::read(format!("/proc/{}/environ", pids["a"]))?;
    let mut mark = environment
        .split(|byte| *byte == 0)
        .find_map(|it| it.strip_prefix(b"REINY_MODULE_REPORT="))
        .map(|it| String::from_utf8_lossy(it).into_owned())
        .context("the report of a")?;
    mark.push_str(".withdrawn");
    std::fs::write(mark, b"")?;
    stub.script().ready = Act::Say(false);
    running.module_in(DeploymentPhase::Degraded, Duration::from_secs(20))?;
    // Within the grace of the fault: the owner has not asked it to stop yet.
    ensure!(stub.script().asked_stop == 0, "asked already");
    let at = root.clone();
    within(Duration::from_secs(60), "stop", move || {
        reiny_launch::stop(&at)
    })??;
    let cleaned = |name: &str| std::fs::metadata(root.join(name))?.modified();
    let (first, second) = (cleaned("a")?, cleaned("b")?);
    let between = second.duration_since(first).context("b before a")?;
    // The bus has kept the request to `a` for nothing: `b` does not wait another 2 s.
    ensure!(between < Duration::from_secs(1), "{between:?} between them");
    Ok(())
}

/// A module that answered is ending on its own account: nothing else is done to it.
#[test]
fn a_module_that_answered_keeps_its_lease() -> Result<()> {
    let cleaned = cleaned_up(Way::Stop, YES)?;
    ensure!(cleaned == 0, "the lease of {cleaned} of 3 ended");
    Ok(())
}

#[test]
fn the_lease_of_one_module_ends_without_that_of_another() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let plan = cleaning(directory.path(), &["a", "b"], false)?;
    let root = plan.root.clone();
    let mut next = plan.clone();
    next.nodes[0].fingerprint = "next".into();
    let running = Running::serving(directory, plan, Stub::new(YES, HANG))?;
    let before = all_ready(&running)?;
    let client = running.client.clone();
    within(Duration::from_secs(60), "apply", move || {
        client.apply(&next)
    })??;
    let after = all_ready(&running)?;
    ensure!(
        root.join("a").exists(),
        "the replaced module did not clean up"
    );
    ensure!(
        !root.join("b").exists(),
        "the lease of the other module ended"
    );
    ensure!(after["b"] == before["b"] && alive(after["b"]));
    ensure!(after["a"] != before["a"] && alive(after["a"]));
    Ok(())
}

/// The limit is for each session: several slow ones are not a hanging bus.
#[test]
fn each_session_has_the_whole_time_to_open() -> Result<()> {
    let stub = Stub::new(YES, YES);
    {
        let mut script = stub.script();
        script.open = Act::Slow(Duration::from_millis(150));
        script.sessions = 4;
    }
    let directory = tempfile::tempdir()?;
    let plan = prepared(directory.path())?;
    configure(&bounded(&stub, SHORT), &plan)??;
    ensure!(stub.script().installed == 1);
    Ok(())
}

/// Far beyond what these tests wait, so that only a stop can end a query.
const SILENT: Limits = Limits {
    ready: Duration::from_secs(60),
    ..LIMITS
};

/// An owner whose readiness queries have just stopped returning is asked to stop by `ask`.
fn stops_while_a_query_is_waited_for(ask: fn(&Running) -> Result<()>) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let plan = prepared(directory.path())?;
    let mut running = Running::serving_with(directory, plan, Stub::new(YES, YES), SILENT)?;
    let pids = all_ready(&running)?;
    running.stub.script().ready = HANG;
    std::thread::sleep(Duration::from_millis(500));
    let asked = Instant::now();
    ask(&running)?;
    gone(&[pids["node"]])?;
    let owner = running.owner.take().context("owner")?;
    within(Duration::from_secs(20), "the owner", move || owner.join())?
        .map_err(|_| anyhow::anyhow!("the owner panicked"))??;
    // The request is answered, so the module has its grace of 2 s.
    let took = asked.elapsed();
    ensure!(took < Duration::from_secs(4), "stopped after {took:?}");
    Ok(())
}

#[test]
fn a_stop_does_not_wait_for_a_readiness_answer() -> Result<()> {
    stops_while_a_query_is_waited_for(|running| {
        let root = std::fs::canonicalize(running.directory.path())?;
        std::thread::spawn(move || reiny_launch::stop(&root));
        Ok(())
    })
}

#[test]
fn a_signal_does_not_wait_for_a_readiness_answer() -> Result<()> {
    stops_while_a_query_is_waited_for(|running| {
        running.stop.store(true, Ordering::Release);
        Ok(())
    })
}

#[test]
fn a_query_a_stop_cuts_short_leaves_nothing_behind() -> Result<()> {
    let stub = Stub::new(HANG, YES);
    let stop = Arc::new(AtomicBool::new(true));
    let observer = Arc::new(Bounded::new(stub.clone(), SILENT, stop));
    assert!(unanswered(&observer), "cut short");
    assert!(unanswered(&observer), "while that one is late");
    assert_eq!(stub.script().asked_ready, 1, "no second thread");
    // What it says late counts for nothing: the next query is a new one.
    stub.release(true);
    stub.script().ready = Act::Slow(Duration::from_millis(100));
    assert!(ready(&observer)?, "a prompt answer counts during a stop");
    assert_eq!(stub.script().asked_ready, 2);
    Ok(())
}

#[test]
fn a_stop_noted_before_a_query_does_not_cut_it_short() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let plan = prepared(directory.path())?;
    std::fs::create_dir(plan.root.join(".reiny"))?;
    let stub = Stub::new(Act::Slow(Duration::from_millis(600)), YES);
    let observer = bounded(&stub, LIMITS);
    configure(&observer, &plan)??;
    // No owner hears this one.
    assert!(reiny_launch::stop(&plan.root).is_err(), "an owner");
    assert!(plan.root.join(".reiny/stop-request").is_file(), "no note");
    assert!(ready(&observer)?, "a slow answer counts");
    Ok(())
}

/// Each module has its own slot: the others are still asked, if briefly, while one is late.
#[test]
fn a_query_that_hangs_for_one_module_leaves_the_others_answered() -> Result<()> {
    let stub = Stub::new(HANG, YES);
    let observer = bounded(&stub, SHORT);
    ensure!(unanswered(&observer), "no answer");
    stub.script().ready = YES;
    ensure!(observer.ready("another")?, "held up by the first");
    ensure!(unanswered(&observer), "while its own is late");
    stub.release(false);
    Ok(())
}

/// Eighteen modules whose bus then falls silent, and the owner half a second into its first
/// wait.
fn eighteen_on_a_bus_that_falls_silent() -> Result<(Running, BTreeMap<String, u32>)> {
    let directory = tempfile::tempdir()?;
    let names: Vec<String> = (1..=18).map(|it| format!("m{it:02}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let plan = cleaning(directory.path(), &names, false)?;
    let running = Running::serving(directory, plan, Stub::new(YES, YES))?;
    let pids = all_ready(&running)?;
    running.stub.script().ready = HANG;
    std::thread::sleep(Duration::from_millis(500));
    Ok((running, pids))
}

#[test]
fn a_silent_bus_holds_eighteen_modules_for_one_wait() -> Result<()> {
    let (running, _pids) = eighteen_on_a_bus_that_falls_silent()?;
    let asked = Instant::now();
    running.status(Duration::from_secs(20))?;
    // One wait of 3 s, half a second of it gone. Waiting for each took 7 s.
    ensure!(
        asked.elapsed() < Duration::from_millis(4500),
        "{:?}",
        asked.elapsed()
    );
    running.stub.release(false);
    Ok(())
}

#[test]
fn a_stop_on_a_silent_bus_does_not_wait_for_each_of_eighteen_modules() -> Result<()> {
    let (running, pids) = eighteen_on_a_bus_that_falls_silent()?;
    let asked = Instant::now();
    running.stop.store(true, Ordering::Release);
    while running.stub.script().asked_stop == 0 {
        ensure!(
            asked.elapsed() < Duration::from_secs(20),
            "never asked to stop"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    // Waiting for each took 4 s.
    ensure!(
        asked.elapsed() < Duration::from_secs(2),
        "{:?}",
        asked.elapsed()
    );
    println!("first stop request after {:?}", asked.elapsed());
    running.stub.release(false);
    gone(&pids.values().copied().collect::<Vec<_>>())
}
