//! The CLI's engine adapter and authenticated deployment owner bootstrap.

use std::collections::BTreeMap;
use std::io::{IsTerminal, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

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
pub(crate) use planning::plan;

pub(crate) fn status(path: &Path, json: bool) -> Result<()> {
    let root = root_dir(path)?;
    let state = match DeploymentClient::find(&root)? {
        Some(client) => client.status()?,
        None => reiny_launch::last_status(&root)?.context("deployment has no recorded state")?,
    };
    if json {
        print_json(&state)
    } else {
        println!("{}", serde_json::to_string_pretty(&state)?);
        Ok(())
    }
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
            Err(error) => eprintln!(
                "warning: the owner lock cannot be read: {error:#}; stopping without \
                 comparing the names"
            ),
        }
    }
    let state = match reiny_launch::stop(&root) {
        Ok(state) => Some(state),
        // There may be no owner because it died, and processes of it left.
        Err(unreached) => stop_left(&root, unreached)?,
    };
    let Some(state) = state else {
        return Ok(());
    };
    if json {
        print_json(&state)
    } else {
        println!("{}", serde_json::to_string_pretty(&state)?);
        Ok(())
    }
}

/// Without an owner, stop what a dead one left. Everything certain is stopped before what
/// could not be decided fails the command. With nothing to stop, `unreached` stands. The
/// state to print is that of the dead owner, if it can still be read.
fn stop_left(root: &Path, unreached: anyhow::Error) -> Result<Option<DeploymentStatus>> {
    let looked = reiny_launch::stop_leftovers(root).with_context(|| format!("{unreached:#}"))?;
    let Some(leftovers) = looked else {
        return Err(unreached);
    };
    for line in leftovers.stopped.iter().chain(&leftovers.ended) {
        eprintln!("reiny: {line}");
    }
    if let Some(failure) = leftovers.failure() {
        anyhow::bail!(failure);
    }
    // The processes are gone by now: a state that cannot be read does not undo that.
    let state = reiny_launch::last_status(root)
        .and_then(|state| state.context("there is none"))
        .inspect_err(|error| eprintln!("warning: the last state cannot be shown: {error:#}"));
    Ok(state.ok().map(|mut state| {
        state.phase = DeploymentPhase::Stopped;
        for module in state.modules.values_mut() {
            module.phase = DeploymentPhase::Stopped;
            module.pid = None;
        }
        state
    }))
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
        eprintln!("warning: {warning}");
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
    let observer = BusObserver::open(&prepared)?;
    let stop = Arc::new(AtomicBool::new(false));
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
        let hangup = if ignored(libc::SIGHUP)? {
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

/// Whether `signal` is ignored in this process.
#[cfg(unix)]
fn ignored(signal: libc::c_int) -> std::io::Result<bool> {
    // SAFETY: all-zero bytes are a valid `sigaction`.
    let mut current: libc::sigaction = unsafe { std::mem::zeroed() };
    // SAFETY: the null new action changes nothing, and `current` is a live place
    // for the old one.
    if unsafe { libc::sigaction(signal, std::ptr::null(), &raw mut current) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(current.sa_sigaction == libc::SIG_IGN)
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
    println!("{}", serde_json::to_string_pretty(value)?);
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
