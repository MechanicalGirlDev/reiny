//! A disk that does not answer: the `fsync` of the state never returns. Modules are asked
//! and killed all the same.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, sync_channel};
use std::thread::JoinHandle;

use reiny_core::bindings::{MODULE_BINDINGS_VERSION, MODULE_REPORT_VERSION};
use tempfile::TempDir;

use super::failed_starts::{add_modules, one_module};
use super::*;
use crate::deployment::io::held::{Hold, Refusal, hold, refuse};
use crate::deployment::lock_file;
use crate::deployment::{DeploymentClient, last_status};
use crate::{FailurePolicy, RunSpec};

/// What the stop of a module that does not listen takes: its grace, and some slack.
const USUAL: Duration = Duration::from_secs(5);
const PATIENCE: Duration = Duration::from_secs(20);
/// For an owner to get ready, which on a loaded machine takes its time: it syncs files, and
/// does not answer while it does.
const START: Duration = Duration::from_mins(2);

/// Every module stays ready, except that `module` loses it when the test says so.
#[derive(Default)]
struct Observed {
    lost: AtomicBool,
}

impl ModuleObserver for Observed {
    fn ready(&self, namespace: &str) -> Result<bool> {
        Ok(!(namespace.ends_with("/module") && self.lost.load(Ordering::Acquire)))
    }

    fn request_stop(&self, _namespace: &str) -> Result<()> {
        Ok(())
    }
}

/// A script that reports its readiness, as the SDK does, and then runs `body`.
fn reporting(body: &str) -> Result<String> {
    let report = serde_json::to_string(&ModuleReport {
        version: MODULE_REPORT_VERSION,
        engine: Some("zenoh".into()),
        fingerprint_version: reiny_core::SCHEMA_FINGERPRINT_VERSION,
        namespace: "%s".into(),
        endpoint_namespace: "%s".into(),
        inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
    })?;
    ensure!(MODULE_BINDINGS_VERSION > 0, "launcher flags");
    // The launcher's first flag is `--name`, so `$1` is the namespace.
    Ok(format!(
        "printf '{report}' \"$1\" \"$1\" > \"$REINY_MODULE_REPORT.tmp\" && \
         mv \"$REINY_MODULE_REPORT.tmp\" \"$REINY_MODULE_REPORT\"; {body}"
    ))
}

/// An owner serving `module`, which ends once a file `die` exists, and two others.
struct Served {
    root: TempDir,
    prepared: PreparedDeployment,
    stop: Arc<AtomicBool>,
    observed: &'static Observed,
    ended: Receiver<()>,
    owner: Option<JoinHandle<Result<()>>>,
    client: DeploymentClient,
    /// `module` first.
    pids: Vec<u32>,
    held: Option<Hold>,
    refused: Option<Refusal>,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.held = None;
        self.stop.store(true, Ordering::Release);
        if let Some(owner) = self.owner.take() {
            drop(owner.join());
        }
    }
}

impl Served {
    fn start(configure: impl FnOnce(&mut RunSpec)) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let waiting = reporting("while [ ! -e die ]; do sleep 0.02; done; exit 1")?;
        let sleeping = reporting("exec sleep 600")?;
        let mut prepared = one_module(root.path(), &waiting, configure)?;
        add_modules(&mut prepared, &[("one", &sleeping), ("two", &sleeping)]);
        prepared.nodes[1].run.on_failure = FailurePolicy::Report;
        prepared.nodes[2].run.on_failure = FailurePolicy::Report;
        let observed: &'static Observed = Box::leak(Box::default());
        let stop = Arc::new(AtomicBool::new(false));
        let (sender, ended) = sync_channel(1);
        let owner = {
            let (prepared, stop) = (prepared.clone(), Arc::clone(&stop));
            std::thread::spawn(move || {
                let result = crate::deployment::serve(prepared, observed, &stop, &|| Ok(()));
                sender.send(()).ok();
                result
            })
        };
        let deadline = Instant::now() + START;
        let (client, pids) = loop {
            ensure!(
                Instant::now() < deadline,
                "the deployment did not get ready"
            );
            std::thread::sleep(Duration::from_millis(10));
            let Some(client) = DeploymentClient::find(&prepared.root)? else {
                continue;
            };
            let Ok(status) = client.status() else {
                continue;
            };
            let recorded = last_status(&prepared.root)?;
            if recorded.is_none_or(|it| it.phase != DeploymentPhase::Ready) {
                continue;
            }
            let pids: Vec<_> = prepared
                .nodes
                .iter()
                .filter_map(|node| status.modules[&node.namespace].pid)
                .collect();
            break (client, pids);
        };
        Ok(Self {
            root,
            prepared,
            stop,
            observed,
            ended,
            owner: Some(owner),
            client,
            pids,
            held: None,
            refused: None,
        })
    }

    /// From here on no `fsync` of the deployment's files returns.
    fn disk_stops_answering(&mut self) {
        self.held = Some(hold(&self.prepared.root));
    }

    /// From here on every `fsync` of the deployment's files fails.
    fn disk_refuses_writes(&mut self) {
        self.refused = Some(refuse(&self.prepared.root));
    }

    /// An `apply` of `plan` fails, saying `reason`, and nothing else changes.
    fn refuses(&self, plan: &PreparedDeployment, reason: &str) -> Result<()> {
        let answer = self.client.apply(plan);
        let error = format!("{:#}", answer.err().context("applied")?);
        // Time for the owner to go round its loop, where a failure of its own would end it.
        std::thread::sleep(Duration::from_millis(500));
        ensure!(
            self.pids.iter().all(|pid| alive(*pid)),
            "a module was stopped after: {error}"
        );
        assert_eq!(self.client.status()?.phase, DeploymentPhase::Ready);
        assert!(error.contains(reason), "{error}");
        Ok(())
    }

    /// The record of the plan that runs.
    fn record(&self) -> PathBuf {
        self.prepared.root.join(".reiny/prepared.json")
    }

    /// Where a new plan is written in full before anything is stopped for it.
    fn staged(&self) -> PathBuf {
        self.prepared.root.join(".reiny/prepared.json.next")
    }

    /// What to refuse or hold for its rename into place.
    fn rename(&self) -> PathBuf {
        self.record().with_extension("rename")
    }

    /// `client.apply` on a thread of its own.
    fn apply_in_background(
        &self,
        plan: PreparedDeployment,
    ) -> Result<Receiver<Result<DeploymentStatus>>> {
        let client = self.client.clone();
        let (sender, answer) = sync_channel(1);
        std::thread::Builder::new().spawn(move || drop(sender.send(client.apply(&plan))))?;
        Ok(answer)
    }

    /// The plan without the two modules beside `module`.
    fn smaller(&self) -> PreparedDeployment {
        let mut plan = self.prepared.clone();
        plan.nodes.truncate(1);
        plan
    }

    fn die(&self) -> Result<()> {
        Ok(std::fs::write(self.root.path().join("die"), "")?)
    }

    fn stop_in_background(&self) -> Result<Receiver<Result<DeploymentStatus>>> {
        let client = self.client.clone();
        let (sender, answer) = sync_channel(1);
        std::thread::Builder::new().spawn(move || drop(sender.send(client.stop())))?;
        Ok(answer)
    }

    /// `reiny stop`, which ends the modules and says that it could not record that.
    fn stops_without_a_record(&self) -> Result<()> {
        let answer = self.stop_in_background()?;
        gone(&self.pids, USUAL)?;
        let answer = answer.recv_timeout(PATIENCE).context("no answer")?;
        let error = format!("{:#}", answer.err().context("told that it is recorded")?);
        assert!(
            error.starts_with("stopped, but the state could not be saved"),
            "{error}"
        );
        // Its locks are free for the next `apply` soon after.
        self.ended.recv_timeout(USUAL).context("the owner")?;
        Ok(())
    }
}

fn alive(pid: u32) -> bool {
    Path::new("/proc").join(pid.to_string()).exists()
}

fn gone(pids: &[u32], within: Duration) -> Result<()> {
    let deadline = Instant::now() + within;
    while pids.iter().any(|pid| alive(*pid)) {
        let left: Vec<_> = pids.iter().filter(|pid| alive(**pid)).collect();
        ensure!(Instant::now() < deadline, "still alive: {left:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

#[test]
fn a_stop_ends_the_modules_while_the_disk_does_not_answer() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.disk_stops_answering();
    served.stops_without_a_record()
}

#[test]
fn a_termination_ends_the_modules_while_the_disk_does_not_answer() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.disk_stops_answering();

    served.stop.store(true, Ordering::Release);

    gone(&served.pids, USUAL)?;
    served.ended.recv_timeout(PATIENCE).context("the owner")?;
    Ok(())
}

#[test]
fn a_reported_fault_and_then_a_stop_work_while_the_disk_does_not_answer() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    let status = served.client.status()?;
    let module = &status.modules[&served.prepared.nodes[0].namespace];
    let mark = served
        .prepared
        .root
        .join(".reiny/generations")
        .join(&status.owner_generation)
        .join(module.generation.to_string())
        .join("report.json.withdrawn");
    served.disk_stops_answering();

    served.observed.lost.store(true, Ordering::Release);
    std::fs::write(mark, "")?;

    gone(&served.pids[..1], USUAL)?;
    served.stops_without_a_record()
}

#[test]
fn a_suspending_failure_ends_every_module_while_the_disk_does_not_answer() -> Result<()> {
    let mut served = Served::start(|run| run.on_failure = FailurePolicy::SuspendDeployment)?;
    served.disk_stops_answering();

    served.die()?;

    gone(&served.pids, USUAL)
}

/// A start writes files too, and the loop that did it would not hear a stop again.
#[test]
fn a_restart_that_falls_due_while_the_disk_does_not_answer_keeps_a_stop_working() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.disk_stops_answering();

    served.die()?;
    gone(&served.pids[..1], USUAL)?;
    // A module started now would stay.
    std::fs::remove_file(served.root.path().join("die"))?;
    // Longer than the first restart waits.
    std::thread::sleep(Duration::from_secs(3));

    let namespace = &served.prepared.nodes[0].namespace;
    assert_eq!(served.client.status()?.modules[namespace].pid, None);
    served.stops_without_a_record()
}

#[test]
fn an_apply_is_refused_while_the_disk_does_not_answer() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.disk_stops_answering();

    let answer = served.client.apply(&served.prepared);

    let error = format!("{:#}", answer.err().context("apply accepted")?);
    assert!(error.contains("cannot be saved"), "{error}");
    assert!(served.pids.iter().all(|pid| alive(*pid)));
    served.stops_without_a_record()
}

/// A disk that is only slow: whoever is told that the deployment stopped finds it recorded.
#[test]
fn a_stop_is_recorded_before_it_is_answered_when_the_disk_is_slow() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    // A foreground `apply` waits for the end this way.
    let subscription = served.client.watch_terminal()?;
    let (sender, told) = sync_channel(1);
    std::thread::Builder::new().spawn(move || sender.send(subscription.wait()).ok())?;
    served.disk_stops_answering();
    let answer = served.stop_in_background()?;
    gone(&served.pids, USUAL)?;
    assert!(
        answer.recv_timeout(Duration::from_secs(1)).is_err(),
        "answered before the state was saved"
    );
    assert!(told.try_recv().is_err(), "told before the state was saved");

    served.held = None;

    let status = answer.recv_timeout(PATIENCE).context("no answer")??;
    assert_eq!(status.error, None);
    let recorded = last_status(&served.prepared.root)?.context("no record")?;
    assert_eq!(recorded.phase, DeploymentPhase::Stopped);
    told.recv_timeout(PATIENCE).context("not told")??;
    Ok(())
}

/// A disk that answers with an error, as when it is full or was remounted read-only: a
/// directory in the place of the state file makes every write of it fail.
fn state_cannot_be_written(served: &Served) -> Result<()> {
    let state = served.prepared.root.join(".reiny/state.json");
    std::fs::remove_file(&state)?;
    Ok(std::fs::create_dir(state)?)
}

#[test]
fn a_stop_that_cannot_be_recorded_says_that_everything_stopped() -> Result<()> {
    let served = Served::start(|_| {})?;
    state_cannot_be_written(&served)?;

    served.stops_without_a_record()
}

/// A `.reiny` that takes no changes keeps the endpoint file, too. A directory in its place
/// cannot be removed either, and the client has read it already.
#[test]
fn a_stop_that_cannot_remove_the_endpoint_says_that_everything_stopped() -> Result<()> {
    let served = Served::start(|_| {})?;
    let endpoint = served.prepared.root.join(".reiny/control.json");
    std::fs::remove_file(&endpoint)?;
    std::fs::create_dir(&endpoint)?;

    served.stops_without_a_record()
}

/// While nothing is being stopped, a state that cannot be written still ends the deployment.
#[test]
fn a_state_that_cannot_be_written_ends_the_deployment() -> Result<()> {
    let served = Served::start(|_| {})?;
    state_cannot_be_written(&served)?;

    served.die()?;

    gone(&served.pids, USUAL)?;
    served.ended.recv_timeout(PATIENCE).context("the owner")?;
    Ok(())
}

/// Starting a module writes files on the owner's loop: none of them is synced there.
#[test]
fn a_restart_whose_files_are_not_synced_keeps_a_stop_working() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    // The state is still saved; only the files of a new generation are never synced.
    served.held = Some(hold(&served.prepared.root.join(".reiny/generations")));
    served.die()?;
    gone(&served.pids[..1], USUAL)?;
    std::fs::remove_file(served.root.path().join("die"))?;
    let namespace = served.prepared.nodes[0].namespace.clone();
    let deadline = Instant::now() + PATIENCE;
    served.pids[0] = loop {
        ensure!(Instant::now() < deadline, "not restarted");
        std::thread::sleep(Duration::from_millis(10));
        if let Some(pid) = served.client.status()?.modules[&namespace].pid {
            break pid;
        }
    };

    let answer = served.stop_in_background()?;

    gone(&served.pids, USUAL)?;
    let status = answer.recv_timeout(PATIENCE).context("no answer")??;
    assert_eq!(status.phase, DeploymentPhase::Stopped);
    Ok(())
}

/// Taking over a plan saves it on the owner's loop, which must not wait for a sync either.
#[test]
fn an_apply_whose_plan_is_not_synced_keeps_a_stop_working() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.held = Some(hold(&served.prepared.root.join(".reiny/prepared.json")));

    let (client, plan) = (served.client.clone(), served.prepared.clone());
    let (sender, applied) = sync_channel(1);
    std::thread::Builder::new().spawn(move || sender.send(client.apply(&plan)).ok())?;

    applied.recv_timeout(PATIENCE).context("apply")??;
    let answer = served.stop_in_background()?;
    gone(&served.pids, USUAL)?;
    let status = answer.recv_timeout(PATIENCE).context("no answer")??;
    assert_eq!(status.phase, DeploymentPhase::Stopped);
    Ok(())
}

/// The owner does not end before the record of its end is written.
#[test]
fn a_termination_is_recorded_before_the_owner_ends_when_the_disk_is_slow() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.disk_stops_answering();
    served.stop.store(true, Ordering::Release);
    gone(&served.pids, USUAL)?;
    assert!(
        served.ended.recv_timeout(Duration::from_secs(1)).is_err(),
        "ended before the state was saved"
    );

    served.held = None;

    served.ended.recv_timeout(PATIENCE).context("the owner")?;
    let recorded = last_status(&served.prepared.root)?.context("no record")?;
    assert_eq!(recorded.phase, DeploymentPhase::Stopped);
    Ok(())
}

const UNSAVABLE: &str = "the state cannot be saved, so nothing was changed";

/// A failed `apply` leaves the running deployment alone, also when the disk fails it.
#[test]
fn an_apply_on_a_disk_that_cannot_be_written_leaves_the_modules_running() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    let plan = served.prepared.clone();
    served.disk_refuses_writes();

    served.refuses(&plan, UNSAVABLE)?;

    // Nothing is left of it once the disk takes writes again.
    served.refused = None;
    served.client.apply(&plan)?;
    served.disk_refuses_writes();
    served.stops_without_a_record()
}

#[test]
fn a_changed_plan_replaces_nothing_while_the_disk_cannot_be_written() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    let mut plan = served.prepared.clone();
    plan.nodes[1].fingerprint = "changed".into();
    served.disk_refuses_writes();

    served.refuses(&plan, UNSAVABLE)?;

    served.stops_without_a_record()
}

#[test]
fn a_refused_plan_stops_nothing_while_the_disk_cannot_be_written() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    let mut plan = served.prepared.clone();
    plan.nodes[1].executable = served.root.path().join("missing");
    served.disk_refuses_writes();

    // Refused for what is wrong with it: the disk is not asked about a plan like this.
    served.refuses(&plan, "missing")?;

    served.stops_without_a_record()
}

#[test]
fn an_apply_over_a_state_file_that_cannot_be_written_stops_nothing() -> Result<()> {
    let served = Served::start(|_| {})?;
    let plan = served.prepared.clone();
    state_cannot_be_written(&served)?;

    served.refuses(&plan, UNSAVABLE)?;

    served.stops_without_a_record()
}

/// The write the disk still holds would land on whatever a new owner has saved meanwhile.
#[test]
fn no_new_owner_starts_while_a_write_of_the_last_one_is_held() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.disk_stops_answering();
    served.stops_without_a_record()?;
    let lock = served.prepared.root.join(".reiny/owner.lock");
    assert!(lock_file(&lock).is_err(), "a new owner may start");

    served.held = None;

    let deadline = Instant::now() + PATIENCE;
    while lock_file(&lock).is_err() {
        ensure!(Instant::now() < deadline, "the lock is kept");
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

/// The endpoint is published after the record of the new owner, so that no client reads
/// the record of the one before.
#[test]
fn an_owner_does_not_listen_before_its_first_record_is_saved() -> Result<()> {
    let root = tempfile::tempdir()?;
    let prepared = one_module(root.path(), &reporting("exec sleep 600")?, |_| {})?;
    let held = hold(&prepared.root.join(".reiny/state.json"));
    let observed: &'static Observed = Box::leak(Box::default());
    let stop = Arc::new(AtomicBool::new(false));
    let owner = {
        let (prepared, stop) = (prepared.clone(), Arc::clone(&stop));
        std::thread::spawn(move || crate::deployment::serve(prepared, observed, &stop, &|| Ok(())))
    };
    let endpoint = prepared.root.join(".reiny/control.json");
    std::thread::sleep(Duration::from_millis(500));
    let early = endpoint.exists();

    drop(held);

    let deadline = Instant::now() + PATIENCE;
    while !endpoint.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let listened = endpoint.exists();
    stop.store(true, Ordering::Release);
    owner
        .join()
        .map_err(|_| anyhow::anyhow!("the owner panicked"))??;
    assert!(!early, "listening before the record is saved");
    assert!(listened, "never listened");
    Ok(())
}

#[test]
fn that_the_deployment_has_stopped_is_told_once_it_is_recorded() -> Result<()> {
    for writable in [true, false] {
        let root = tempfile::tempdir()?;
        let prepared = one_module(root.path(), "exec sleep 600", |_| {})?;
        let observed: &'static Observed = Box::leak(Box::default());
        let mut owner = Owner::new(prepared, observed, BTreeMap::new())?;
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let _client = TcpStream::connect(listener.local_addr()?)?;
        owner.waiters.push(Waiter {
            stream: listener.accept()?.0,
            action: Action::WaitTerminal,
            deadline: None,
        });
        let state = owner.desired.root.join(".reiny/state.json");
        let held = writable.then(|| hold(&state));
        let refused = (!writable).then(|| refuse(&owner.desired.root));

        // As on the way to a stop, and as the loop does in each pass after it.
        owner.status.phase = DeploymentPhase::Stopped;
        owner.note()?;
        std::thread::sleep(Duration::from_millis(200));
        owner.notify_waiters();
        assert_eq!(owner.waiters.len(), 1, "told without a record, {writable}");

        drop((held, refused));
        if writable {
            ensure!(owner.writer.wait(PATIENCE), "not written");
            owner.notify_waiters();
            assert!(owner.waiters.is_empty(), "not told once recorded");
        }
    }
    Ok(())
}

/// An `apply` that a stop interrupts gets the error of the record to itself. Those who wait
/// for the end must not take an error that is gone for a record that is there.
#[test]
fn an_interrupted_apply_whose_record_fails_tells_no_waiter_that_it_stopped() -> Result<()> {
    let root = tempfile::tempdir()?;
    let prepared = one_module(root.path(), "exec sleep 600", |_| {})?;
    let observed: &'static Observed = Box::leak(Box::default());
    let mut owner = Owner::new(prepared, observed, BTreeMap::new())?;
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let _client = TcpStream::connect(listener.local_addr()?)?;
    owner.waiters.push(Waiter {
        stream: listener.accept()?.0,
        action: Action::WaitTerminal,
        deadline: None,
    });
    let state = owner.desired.root.join(".reiny/state.json");
    std::fs::remove_file(&state)?;
    std::fs::create_dir(&state)?;

    let staged = owner.stage_plan(&owner.desired).recv()??;
    let since = applying::Since {
        interrupted: &|| true,
        failed: false,
        ran_at: None,
    };
    let adopted = owner.adopt(owner.desired.clone(), &staged, &since);
    // As the loop does right after it.
    owner.notify_waiters();

    assert!(adopted.is_err());
    assert_eq!(owner.status.phase, DeploymentPhase::Stopped);
    assert_eq!(owner.waiters.len(), 1, "told without a record");
    Ok(())
}

/// The plan is recorded before anything is stopped for it: a disk that is full refuses the
/// `apply` while every module still runs.
#[test]
fn an_apply_whose_plan_finds_the_disk_full_stops_nothing() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.refused = Some(refuse(&served.staged()));
    served.refuses(&served.smaller(), "nothing was changed")
}

#[test]
fn an_apply_whose_record_cannot_be_written_stops_nothing() -> Result<()> {
    let served = Served::start(|_| {})?;
    std::fs::create_dir(served.staged())?;
    served.refuses(&served.smaller(), "nothing was changed")
}

#[test]
fn a_record_that_hangs_holds_back_no_stop() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    let before = std::fs::read(served.record())?;
    served.held = Some(hold(&served.staged()));
    let applied = served.apply_in_background(served.smaller())?;
    // Nothing is stopped for a plan that is not on the disk yet.
    // A module takes 2 s to end.
    ensure!(
        applied.recv_timeout(Duration::from_secs(4)).is_err(),
        "answered while the plan is being written"
    );
    ensure!(
        served.pids.iter().all(|pid| alive(*pid)),
        "a module was stopped"
    );

    let answer = served.stop_in_background()?;

    // While the plan still waits for the disk.
    gone(&served.pids, USUAL)?;
    served.held = None;
    let refused = applied.recv_timeout(PATIENCE).context("apply")?;
    let error = format!("{:#}", refused.err().context("applied")?);
    assert!(error.contains("nothing was started"), "{error}");
    answer.recv_timeout(PATIENCE).context("stop")??;
    served.ended.recv_timeout(USUAL).context("the owner")?;
    // The plan that was never taken over is not what is on record.
    assert_eq!(std::fs::read(served.record())?, before);
    Ok(())
}

/// Once the modules are stopped, all a disk can refuse of the plan is its rename. It does:
/// everything stops.
#[test]
fn a_plan_that_cannot_be_renamed_into_place_stops_everything() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    let before = std::fs::read(served.record())?;
    served.refused = Some(refuse(&served.rename()));

    let answer = served.client.apply(&served.smaller());

    let error = format!("{:#}", answer.err().context("applied")?);
    assert!(error.contains("the new plan cannot be recorded"), "{error}");
    gone(&served.pids, USUAL)?;
    assert_eq!(std::fs::read(served.record())?, before);
    Ok(())
}

#[test]
fn a_rename_that_hangs_holds_back_no_stop() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.held = Some(hold(&served.rename()));
    let applied = served.apply_in_background(served.smaller())?;
    // The two modules that the plan leaves out end before the rename.
    gone(&served.pids[1..], USUAL)?;

    let answer = served.stop_in_background()?;

    gone(&served.pids, USUAL)?;
    served.held = None;
    let refused = applied.recv_timeout(PATIENCE).context("apply")?;
    let error = format!("{:#}", refused.err().context("applied")?);
    assert!(error.contains("nothing was started"), "{error}");
    answer.recv_timeout(PATIENCE).context("stop")??;
    Ok(())
}

#[test]
fn a_rename_that_never_answers_stops_everything() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.held = Some(hold(&served.rename()));

    let applied = served.apply_in_background(served.smaller())?;

    let refused = applied.recv_timeout(PATIENCE).context("apply")?;
    let error = format!("{:#}", refused.err().context("applied")?);
    assert!(error.contains("the disk does not answer"), "{error}");
    gone(&served.pids, USUAL)?;
    Ok(())
}

/// The plan that keeps `module` and replaces the two others by a new one.
fn replacing(served: &Served) -> Result<PreparedDeployment> {
    let mut plan = served.smaller();
    add_modules(&mut plan, &[("three", &reporting("exec sleep 600")?)]);
    Ok(plan)
}

/// A file where the next starts would make their directory refuses them, and nothing that
/// runs.
fn refuse_starts(served: &Served) -> Result<()> {
    let generations = served.prepared.root.join(".reiny/generations");
    let owner = std::fs::read_dir(generations)?.next().context("owner")??;
    for generation in 4..8 {
        std::fs::write(owner.path().join(generation.to_string()), "")?;
    }
    Ok(())
}

#[test]
fn a_disk_that_takes_neither_a_start_nor_the_state_stops_everything() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.held = Some(hold(&served.rename()));
    let applied = served.apply_in_background(replacing(&served)?)?;
    gone(&served.pids[1..], USUAL)?;
    // The disk fills while the old modules clean up.
    refuse_starts(&served)?;
    served.refused = Some(refuse(&served.prepared.root.join(".reiny/state.json")));
    served.held = None;

    let refused = applied.recv_timeout(PATIENCE).context("apply")?;

    let error = format!("{:#}", refused.err().context("applied")?);
    assert!(error.contains("cannot be started"), "{error}");
    gone(&served.pids, USUAL)?;
    Ok(())
}

#[test]
fn a_start_that_fails_on_a_disk_that_takes_the_state_stops_nothing_else() -> Result<()> {
    let served = Served::start(|_| {})?;
    let plan = replacing(&served)?;
    refuse_starts(&served)?;

    let status = served.client.apply(&plan)?;

    let new = format!("{}/three", served.prepared.deployment);
    assert_eq!(status.modules[&new].phase, DeploymentPhase::Failed);
    ensure!(alive(served.pids[0]), "the module that stays was stopped");
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    /// The same plan again.
    Same,
    /// The same plan and one more module.
    OneMore,
    /// The same plan, with a module that had failed before.
    FailedBefore,
}

/// `apply` of `change`, during which the record cannot be renamed (or its rename hangs), a
/// start fails and the state cannot be written, as asked. It stops nothing, so it never gives
/// the deployment up.
fn driver_survives(change: Change, hangs: bool, start_fails: bool, unwritable: bool) -> Result<()> {
    let served = Served::start(|run| {
        if change == Change::FailedBefore {
            run.restart = RestartPolicy::Manual;
        }
    })?;
    let mut plan = served.prepared.clone();
    if change == Change::OneMore {
        add_modules(&mut plan, &[("three", &reporting("exec sleep 600")?)]);
    }
    if change == Change::FailedBefore {
        let failed = format!("{}/two", served.prepared.deployment);
        ensure!(
            std::process::Command::new("kill")
                .args(["-9", &served.pids[2].to_string()])
                .status()?
                .success(),
            "kill"
        );
        let deadline = Instant::now() + PATIENCE;
        while served.client.status()?.modules[&failed].phase != DeploymentPhase::Failed {
            ensure!(Instant::now() < deadline, "the module did not fail");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let staging = hold(&served.staged());
    let applied = served.apply_in_background(plan)?;
    std::thread::sleep(Duration::from_millis(500));
    // After the probe of the state, before the plan is taken over.
    if start_fails {
        refuse_starts(&served)?;
    }
    let state = served.prepared.root.join(".reiny/state.json");
    let refused = unwritable.then(|| refuse(&state));
    let rename = if hangs {
        (Some(hold(&served.rename())), None)
    } else {
        (None, Some(refuse(&served.rename())))
    };
    drop(staging);

    let answer = applied.recv_timeout(PATIENCE).context("apply")?;
    std::thread::sleep(Duration::from_secs(1));
    let driver = alive(served.pids[0]);
    drop((rename, refused));
    // A state that changes and cannot be written ends the owner, as it does without an
    // `apply`. The same plan changes nothing; with another one, only what `apply` itself
    // does is looked at.
    if unwritable && change != Change::Same {
        let said = answer.map_or_else(|error| format!("{error:#}"), |_| String::new());
        ensure!(!said.contains("cannot be"), "apply gave up: {said}");
        return Ok(());
    }
    ensure!(
        driver,
        "the driver was stopped; apply said {:?}",
        answer.map(|status| status.phase)
    );
    Ok(())
}

#[test]
fn an_apply_that_stops_nothing_leaves_the_driver_whatever_fails() -> Result<()> {
    let mut stopped = Vec::new();
    for change in [Change::Same, Change::OneMore, Change::FailedBefore] {
        for hangs in [false, true] {
            for start_fails in [false, true] {
                for unwritable in [false, true] {
                    // A hanging rename holds the state too.
                    if hangs && unwritable {
                        continue;
                    }
                    let case = (change, hangs, start_fails, unwritable);
                    if let Err(error) = driver_survives(change, hangs, start_fails, unwritable) {
                        stopped.push(format!(
                            "\n(change, hangs, start fails, unwritable) {case:?}: {error:#}"
                        ));
                    }
                }
            }
        }
    }
    ensure!(stopped.is_empty(), "{}", stopped.concat());
    Ok(())
}

/// A start has failed and the disk takes the state no more: while the owner waits for it, a
/// stop ends what runs.
#[test]
fn a_stop_is_carried_out_while_an_apply_waits_for_the_state() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.held = Some(hold(&served.rename()));
    let applied = served.apply_in_background(replacing(&served)?)?;
    gone(&served.pids[1..], USUAL)?;
    refuse_starts(&served)?;
    // The plan is recorded, and the next state is not.
    let state = hold(&served.prepared.root.join(".reiny/state.json"));
    served.held = None;
    std::thread::sleep(Duration::from_secs(1));
    ensure!(applied.try_recv().is_err(), "the owner does not wait");

    let stopped = served.stop_in_background()?;
    let ended = gone(&served.pids, Duration::from_secs(5));

    drop(state);
    drop(stopped.recv_timeout(PATIENCE).context("stop")?);
    ended?;
    let refused = applied.recv_timeout(PATIENCE).context("apply")?;
    ensure!(refused.is_err(), "apply was accepted over a stop");
    Ok(())
}

/// Something has stopped, and the only start that fails is that of a module which had failed
/// before: it is no failure of this `apply`, also while the state cannot be written.
#[test]
fn a_module_that_had_failed_before_stops_nothing() -> Result<()> {
    let served = Served::start(|run| run.restart = RestartPolicy::Manual)?;
    let failed = format!("{}/two", served.prepared.deployment);
    ensure!(
        std::process::Command::new("kill")
            .args(["-9", &served.pids[2].to_string()])
            .status()?
            .success(),
        "kill"
    );
    let deadline = Instant::now() + PATIENCE;
    while served.client.status()?.modules[&failed].phase != DeploymentPhase::Failed {
        ensure!(Instant::now() < deadline, "the module did not fail");
        std::thread::sleep(Duration::from_millis(10));
    }
    let mut plan = served.prepared.clone();
    plan.nodes.remove(1);
    let staging = hold(&served.staged());
    let applied = served.apply_in_background(plan)?;
    std::thread::sleep(Duration::from_millis(500));
    refuse_starts(&served)?;
    // The state is refused once the old module has ended and its end is written.
    let rename = hold(&served.rename());
    drop(staging);
    gone(&served.pids[1..2], USUAL)?;
    let refused = refuse(&served.prepared.root.join(".reiny/state.json"));
    drop(rename);

    let answer = applied.recv_timeout(PATIENCE).context("apply")?;
    std::thread::sleep(Duration::from_secs(1));
    let driver = alive(served.pids[0]);
    drop(refused);
    ensure!(driver, "the driver was stopped");
    let said = answer.map_or_else(|error| format!("{error:#}"), |_| String::new());
    ensure!(!said.contains("cannot be started"), "{said}");
    Ok(())
}

/// One write of the state fails during the `apply`, and the disk is healthy again when a
/// start fails: the module that was not changed keeps its process.
#[test]
fn a_write_that_failed_once_stops_nothing() -> Result<()> {
    let served = Served::start(|_| {})?;
    let staging = hold(&served.staged());
    let applied = served.apply_in_background(replacing(&served)?)?;
    std::thread::sleep(Duration::from_millis(500));
    refuse_starts(&served)?;
    let refused = refuse(&served.prepared.root.join(".reiny/state.json"));
    let rename = hold(&served.rename());
    drop(staging);
    gone(&served.pids[1..], USUAL)?;
    drop(refused);
    drop(rename);

    let answer = applied.recv_timeout(PATIENCE).context("apply")?;

    std::thread::sleep(Duration::from_secs(1));
    ensure!(alive(served.pids[0]), "the module that stays was stopped");
    let error = format!(
        "{:#}",
        answer.err().context("the failed write was not told")?
    );
    assert!(error.contains("no storage space"), "{error}");
    // The plan was taken over, so it is the one on record.
    let recorded: PreparedDeployment = serde_json::from_slice(&std::fs::read(served.record())?)?;
    assert_eq!(recorded.nodes.len(), 2, "not the running plan");
    Ok(())
}

/// As `a_disk_that_takes_neither_a_start_nor_the_state_stops_everything`, with a disk that
/// does not answer in place of one that refuses.
#[test]
fn a_start_that_fails_on_a_disk_that_does_not_answer_stops_everything() -> Result<()> {
    let mut served = Served::start(|_| {})?;
    served.held = Some(hold(&served.rename()));
    let applied = served.apply_in_background(replacing(&served)?)?;
    gone(&served.pids[1..], USUAL)?;
    refuse_starts(&served)?;
    let state = hold(&served.prepared.root.join(".reiny/state.json"));
    served.held = None;

    let refused = applied.recv_timeout(PATIENCE).context("apply");
    let ended = gone(&served.pids, USUAL);
    drop(state);

    let error = format!("{:#}", refused?.err().context("answered with success")?);
    assert!(error.contains("cannot be started"), "{error}");
    ended
}

/// A module that stays and ends while the `apply` takes its plan over is no start of this
/// `apply` that failed, also while the disk does not answer.
#[test]
fn a_module_that_stays_and_ends_meanwhile_stops_nothing() -> Result<()> {
    let mut served = Served::start(|run| run.restart = RestartPolicy::Manual)?;
    let mut plan = served.prepared.clone();
    plan.nodes.pop();
    served.held = Some(hold(&served.rename()));
    let applied = served.apply_in_background(plan)?;
    gone(&served.pids[2..], USUAL)?;
    ensure!(
        std::process::Command::new("kill")
            .args(["-9", &served.pids[1].to_string()])
            .status()?
            .success(),
        "kill"
    );
    std::thread::sleep(Duration::from_millis(500));
    let state = hold(&served.prepared.root.join(".reiny/state.json"));
    served.held = None;

    let answer = applied.recv_timeout(PATIENCE).context("apply");
    std::thread::sleep(Duration::from_secs(1));
    let driver = alive(served.pids[0]);
    drop(state);

    ensure!(driver, "the driver was stopped");
    answer??;
    Ok(())
}

#[test]
fn what_a_crash_left_beside_the_record_is_no_plan() -> Result<()> {
    let served = Served::start(|_| {})?;
    std::fs::write(served.staged(), "{ torn")?;

    served.client.apply(&served.smaller())?;

    let recorded: PreparedDeployment = serde_json::from_slice(&std::fs::read(served.record())?)?;
    assert_eq!(recorded.nodes.len(), 1);
    ensure!(!served.staged().exists(), "left behind");
    Ok(())
}
