//! The CLI's engine adapter and authenticated deployment owner bootstrap.

use std::collections::BTreeMap;
use std::io::{ErrorKind, IsTerminal, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use reiny_engine_zenoh::ZenohOptions;
use reiny_engine_zenoh::zenoh::{self, Wait};
use reiny_launch::{
    DeploymentClient, DeploymentPhase, DeploymentPlan, DeploymentStatus, ModuleObserver,
    PreparedDeployment,
};
use serde::{Deserialize, Serialize};

use crate::bus::KEY_ROOT;

mod observer;
mod planning;
use observer::BusObserver;
use observer::bounded::{Bounded, LIMITS};
pub(crate) use planning::plan;

/// How long `status` waits for an owner that it has asked. As long as `stop` does: an owner
/// that stops modules one after another answers nobody until it has.
const STATUS_WAIT: Duration = Duration::from_secs(30);
/// After this `status` says on stderr that it is still waiting.
const STATUS_NOTICE: Duration = Duration::from_secs(5);
/// How long `status` tries to reach an owner that holds its root: it takes the root before it
/// says how to reach it, and gives it up after it has taken that back.
const STATUS_REACH: Duration = Duration::from_secs(5);

/// The owner's answer or, without one, the last record. What that record is worth is said on
/// stderr unless no owner holds the root, and then the second value is `true`.
fn observe(root: &Path) -> Result<(DeploymentStatus, bool)> {
    let began = Instant::now();
    // The owner that took the question and left it unanswered, and whether one holds the root.
    let (silent, owned) = loop {
        let silent = match DeploymentClient::endpoint(root)? {
            Some(client) => {
                let asked = Instant::now();
                let _notice = notice_of_a_slow_answer();
                match client.status_within(STATUS_WAIT) {
                    Ok(state) => return Ok((state, false)),
                    Err(error) => {
                        tracing::debug!(%error, "no answer from the deployment owner");
                        // An owner that ends cuts the questions that it has not read, however
                        // long they have waited, a moment before it lets go of its root: look
                        // again, from now.
                        if !timed_out(&error) && asked.elapsed() >= STATUS_REACH {
                            return observe(root);
                        }
                        timed_out(&error).then_some(client)
                    }
                }
            }
            None => None,
        };
        let owned = reiny_launch::root_is_owned(root);
        if silent.is_some() || !matches!(owned, Ok(true)) || began.elapsed() >= STATUS_REACH {
            break (silent, owned);
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut record = reiny_launch::last_status(root)?;
    match &owned {
        Ok(false) => {}
        Ok(true) => {
            // The process ID, if the record is that of the silent owner.
            let pid = silent
                .as_ref()
                .zip(record.as_ref())
                .filter(|(owner, record)| owner.owner_generation() == record.owner_generation)
                .map(|(_, record)| record.owner_pid);
            let (what, why) = if silent.is_some() {
                let pid = pid.map_or_else(String::new, |pid| format!(" (pid {pid})"));
                (
                    format!(
                        "the deployment owner{pid} is running but did not answer within {} s.",
                        STATUS_WAIT.as_secs()
                    ),
                    "It may be busy starting or stopping modules, or hung.",
                )
            } else {
                (
                    format!(
                        "a deployment owner is running but could not be asked within {} s.",
                        STATUS_REACH.as_secs()
                    ),
                    "It may be starting or ending.",
                )
            };
            let shown = match (&record, pid) {
                (Some(_), Some(_)) => "The status below is its last record and may be out of date.",
                (Some(_), None) => {
                    "The status below is the last record, which may be that of an earlier owner."
                }
                (None, _) => "No status has been recorded yet.",
            };
            err!("reiny status: {what}\n{why}\n{shown}");
            // Its own record, and its process holds the root: it runs, answer or not.
            if let Some(record) = &mut record {
                record.owner_alive = pid.is_some();
            }
        }
        Err(error) => {
            err!("reiny status: cannot tell whether the deployment owner runs: {error:#}");
        }
    }
    let record = record.context("deployment has no recorded state")?;
    Ok((record, !matches!(owned, Ok(false))))
}

/// Say that the answer is still awaited, unless the returned sender is dropped before.
fn notice_of_a_slow_answer() -> mpsc::Sender<()> {
    let (waiting, answered) = mpsc::channel();
    let notice = std::thread::Builder::new().spawn(move || {
        if answered.recv_timeout(STATUS_NOTICE) == Err(RecvTimeoutError::Timeout) {
            err!(
                "reiny status: the deployment owner has not answered for {} s; waiting up to {} s.",
                STATUS_NOTICE.as_secs(),
                STATUS_WAIT.as_secs()
            );
        }
    });
    if let Err(error) = notice {
        tracing::debug!(%error, "no notice of a slow answer");
    }
    waiting
}

/// The request was taken and not answered, as opposed to nothing listening.
fn timed_out(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<std::io::Error>()
        .is_some_and(|error| matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut))
}

pub(crate) fn status(path: &Path, json: bool) -> Result<()> {
    let root = root_dir(path)?;
    let (state, unsure) = observe(&root)?;
    // An explicit file does not select another state within the directory.
    if path.is_file()
        && let Ok(named) = declared_deployment(path)
        && named != state.deployment
    {
        err!(
            "warning: {} declares deployment '{named}', but the state shown is for '{}'",
            path.display(),
            state.deployment
        );
    }
    if json {
        print_json(&state)?;
    } else {
        result!("{}", serde_json::to_string_pretty(&state)?);
    }
    // A script must not take an old record for the state of now. stderr has said why.
    if unsure {
        crate::output::finish();
        std::process::exit(1);
    }
    Ok(())
}

pub(crate) fn stop(path: &Path, json: bool) -> Result<()> {
    let root = root_dir(path)?;
    // Decided before anything is noted or sent, so that a refused stop cancels no `apply`.
    // Only the record of a running owner is compared, and in doubt it stops: what a crash
    // or a reboot left must not keep an `apply` of another name from being cancelled. The
    // record is read, not the owner asked, as an owner that replaces processes answers
    // nothing.
    if path.is_file() {
        match reiny_launch::root_is_owned(&root) {
            Ok(true) => compare_with_record(path, &root)?,
            Ok(false) => {}
            Err(error) => err!(
                "warning: the owner lock cannot be read: {error:#}; stopping without \
                 comparing the names"
            ),
        }
    }
    let state = reiny_launch::stop(&root);
    let ended = reiny_launch::stop_leftovers(&root, &state).map_err(|lines| {
        let before = state
            .as_ref()
            .err()
            .map_or_else(String::new, |error| format!("{error:#}\n"));
        anyhow::anyhow!("{before}{}", lines.join("\n"))
    })?;
    for line in &ended {
        err!("{line}");
    }
    if state.is_err() && !ended.is_empty() {
        let stopped = serde_json::json!({ "phase": "stopped", "owner_alive": false });
        if json {
            print_json(&stopped)?;
        } else {
            out!("{stopped}");
        }
        return Ok(());
    }
    let state = state?;
    // It is JSON with `--json` or without. Asked for with `--json` it is the result, which a
    // script reads whole or is told; without, the stop is what was asked for, and it is done.
    if json {
        print_json(&state)?;
    } else {
        out!("{}", serde_json::to_string_pretty(&state)?);
    }
    Ok(())
}

/// Refuse, or warn, as the record of the running owner says. A deployment that ended is
/// not one to protect.
fn compare_with_record(manifest: &Path, root: &Path) -> Result<()> {
    let Some(record) = reiny_launch::last_status(root).transpose() else {
        return Ok(());
    };
    // A new owner takes the lock before it writes its record: until then the record is
    // still that of the owner before it, whose process is gone.
    if cfg!(target_os = "linux")
        && record
            .as_ref()
            .is_ok_and(|state| !Path::new(&format!("/proc/{}", state.owner_pid)).exists())
    {
        return Ok(());
    }
    if record.as_ref().is_ok_and(|state| {
        matches!(
            state.phase,
            DeploymentPhase::Stopped | DeploymentPhase::Completed
        )
    }) {
        return Ok(());
    }
    if let Some(warning) = refuse_another_deployment(manifest, root, || Ok(record?.deployment))? {
        err!("warning: {warning}");
    }
    Ok(())
}

/// `stop <file>` means the deployment that file declares. Only a file that plainly
/// names another one than the record of its directory is refused: stopping must not
/// get harder because the file or the record is broken.
fn refuse_another_deployment(
    manifest: &Path,
    root: &Path,
    recorded: impl FnOnce() -> Result<String>,
) -> Result<Option<String>> {
    let named = match declared_deployment(manifest) {
        Ok(named) => named,
        Err(error) => {
            return Ok(Some(format!(
                "no deployment name from {}: {error:#}; stopping the one running there",
                manifest.display()
            )));
        }
    };
    let recorded = match recorded() {
        Ok(recorded) => recorded,
        Err(error) => {
            return Ok(Some(format!(
                "the record of the deployment cannot be read: {error:#}; \
                 stopping it without comparing with '{named}'"
            )));
        }
    };
    if recorded == named {
        return Ok(None);
    }
    anyhow::bail!(
        "{} declares deployment '{named}', but the last record of its directory is of \
         '{recorded}'; nothing was stopped. To stop what runs there: `reiny stop {}`",
        manifest.display(),
        reiny_launch::shell_word(&root.display().to_string())
    )
}

fn declared_deployment(manifest: &Path) -> Result<String> {
    /// Typed as the loader reads it: `deployment: 2` is the name "2".
    #[derive(serde::Deserialize)]
    struct Declared {
        deployment: Option<String>,
    }
    let text = std::fs::read_to_string(manifest)?;
    // The loader refuses a duplicate key anywhere, which the typed read would skip.
    serde_yaml::from_str::<serde_yaml::Value>(&text)?;
    serde_yaml::from_str::<Declared>(&text)?
        .deployment
        .filter(|name| !name.is_empty())
        .context("it declares no `deployment`")
}

pub(crate) fn supervise(path: &Path) -> Result<()> {
    let prepared: PreparedDeployment =
        serde_json::from_slice(&std::fs::read(path)?).context("reading prepared deployment")?;
    prepared.verify()?;
    let stop = Arc::new(AtomicBool::new(false));
    let observer = BusObserver::new(prepared.domain.clone());
    let observer = Bounded::new(observer, LIMITS, Arc::clone(&stop));
    // Before the sessions are opened, which take descriptors.
    reiny_launch::raise_file_limit();
    observer.configure(&prepared)?;
    let signal = Arc::clone(&stop);
    ctrlc::set_handler(move || signal.store(true, Ordering::SeqCst))
        .context("installing owner stop handler")?;
    #[cfg(unix)]
    stop_on_termination(Arc::clone(&stop)).context("installing owner termination handler")?;
    let rendezvous = match std::env::var("REINY_OWNER_RENDEZVOUS") {
        Ok(value) => {
            Some(serde_json::from_str::<Rendezvous>(&value).context("reading owner rendezvous")?)
        }
        Err(std::env::VarError::NotPresent) => None,
        Err(error @ std::env::VarError::NotUnicode(_)) => return Err(error.into()),
    };
    let lease = std::sync::Mutex::new(None::<std::net::TcpStream>);
    let lease_reader = std::sync::Mutex::new(None::<std::thread::JoinHandle<()>>);
    let result = reiny_launch::serve(prepared, &observer, &stop, &|| {
        if let Some(rendezvous) = &rendezvous {
            let mut stream =
                std::net::TcpStream::connect_timeout(&rendezvous.address, Duration::from_secs(5))?;
            stream.set_write_timeout(Some(Duration::from_secs(5)))?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            writeln!(
                stream,
                "{}",
                serde_json::to_string(&OwnerReady {
                    nonce: rendezvous.nonce.clone(),
                    pid: std::process::id(),
                })?
            )?;
            let mut accepted = [0u8; 9];
            stream.read_exact(&mut accepted)?;
            anyhow::ensure!(
                &accepted == b"accepted\n",
                "owner bootstrap was not accepted"
            );
            if rendezvous.lease {
                stream.set_read_timeout(None)?;
                let mut reader = stream.try_clone()?;
                let signal = Arc::clone(&stop);
                let thread = std::thread::Builder::new()
                    .name("reiny-parent-lease".into())
                    .spawn(move || {
                        let mut byte = [0u8; 1];
                        // EOF, reset, or unexpected data all revoke the parent's lease.
                        if let Err(error) = reader.read(&mut byte) {
                            tracing::debug!(%error, "parent lease closed");
                        }
                        signal.store(true, Ordering::SeqCst);
                    })?;
                *lease
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(stream);
                *lease_reader
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(thread);
            }
        }
        Ok(())
    });
    if let Some(stream) = lease
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        && let Err(error) = stream.shutdown(std::net::Shutdown::Both)
    {
        tracing::debug!(%error, "closing parent lease");
    }
    if let Some(thread) = lease_reader
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
    {
        thread
            .join()
            .map_err(|_| anyhow::anyhow!("parent lease reader panicked"))?;
    }
    result
}

/// Make SIGTERM and SIGHUP stop the owner as SIGINT does. Unhandled, they kill it
/// and leave every module running. A SIGHUP that was ignored at start, as under
/// `nohup`, stays ignored, and the modules inherit that.
///
/// Only the owner listens. ctrlc's `termination` feature would change every command
/// of the CLI, including a SIGHUP that `nohup` told them to ignore.
#[cfg(unix)]
fn stop_on_termination(stop: Arc<AtomicBool>) -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    // Registered before returning, so that no module starts without the handlers.
    let (mut terminate, mut hangup) = {
        let _entered = runtime.enter();
        let hangup = if crate::signals::ignored(libc::SIGHUP)? {
            None
        } else {
            Some(signal(SignalKind::hangup())?)
        };
        (signal(SignalKind::terminate())?, hangup)
    };
    std::thread::Builder::new()
        .name("reiny-owner-signals".into())
        .spawn(move || {
            runtime.block_on(async {
                tokio::select! {
                    _ = terminate.recv() => {}
                    () = async {
                        match &mut hangup {
                            Some(hangup) => drop(hangup.recv().await),
                            None => std::future::pending().await,
                        }
                    } => {}
                }
            });
            stop.store(true, Ordering::SeqCst);
        })?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Rendezvous {
    pub(crate) address: SocketAddr,
    pub(crate) nonce: String,
    pub(crate) lease: bool,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct OwnerReady {
    pub(crate) nonce: String,
    pub(crate) pid: u32,
}

pub(crate) fn root_dir(path: &Path) -> Result<PathBuf> {
    let path = if path.is_file() {
        path.parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
    } else {
        path
    };
    std::fs::canonicalize(path).context("resolving module root")
}

fn print_json(value: &impl Serialize) -> Result<()> {
    result!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(root: &Path) -> Result<PathBuf> {
        let path = root.join("sim.yaml");
        std::fs::write(&path, "deployment: sim\n")?;
        Ok(path)
    }

    #[test]
    fn a_stop_that_cannot_compare_the_names_goes_on_with_a_warning() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let sim = manifest(directory.path())?;
        let warning =
            refuse_another_deployment(&sim, directory.path(), || anyhow::bail!("no answer"))?
                .context("silent")?;
        assert!(
            warning.contains("no answer") && warning.contains("'sim'"),
            "{warning}"
        );
        Ok(())
    }

    /// The command in the refusal is pasted into a shell.
    #[cfg(unix)]
    #[test]
    fn the_printed_stop_command_names_the_directory_for_a_shell() -> Result<()> {
        let directory = tempfile::tempdir()?;
        for name in ["plain", "two words", "nop's $robot;x", r"back\slash"] {
            let root = directory.path().join(name);
            std::fs::create_dir(&root)?;
            let sim = manifest(&root)?;
            let refused = refuse_another_deployment(&sim, &root, || Ok("robot".into()));
            let message = refused.err().context("another deployment")?.to_string();
            let word = message
                .split_once("`reiny stop ")
                .and_then(|(_, rest)| rest.strip_suffix('`'))
                .context("no command")?;
            let read = std::process::Command::new("sh")
                .args(["-c", &format!("printf %s {word}")])
                .output()?;
            assert_eq!(
                String::from_utf8_lossy(&read.stdout),
                root.display().to_string(),
                "{message}"
            );
        }
        Ok(())
    }
}
