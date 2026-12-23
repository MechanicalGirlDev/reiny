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
use reiny_launch::{DeploymentClient, DeploymentPlan, ModuleObserver, PreparedDeployment};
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
    let client = DeploymentClient::find(&root)?.context("deployment has no live owner")?;
    if path.is_file() {
        refuse_another_deployment(path, &client)?;
    }
    let state = client.stop()?;
    if json {
        print_json(&state)
    } else {
        println!("{}", serde_json::to_string_pretty(&state)?);
        Ok(())
    }
}

/// `stop <file>` means the deployment that file declares. Only a file that plainly
/// names another one is refused: stopping must not get harder because a file is
/// broken, or because the owner does not say what it runs.
fn refuse_another_deployment(manifest: &Path, client: &DeploymentClient) -> Result<()> {
    let named = match declared_deployment(manifest) {
        Ok(named) => named,
        Err(error) => {
            eprintln!(
                "warning: no deployment name from {}: {error:#}; stopping the one running there",
                manifest.display()
            );
            return Ok(());
        }
    };
    let Ok(running) = client.status() else {
        return Ok(());
    };
    if running.deployment == named {
        return Ok(());
    }
    let directory = manifest
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .display()
        .to_string();
    let quote = if directory.contains(char::is_whitespace) {
        "\""
    } else {
        ""
    };
    anyhow::bail!(
        "{} declares deployment '{named}', but the deployment running in its directory is \
         '{}'; nothing was stopped. To stop the running one: `reiny stop {quote}{directory}{quote}`",
        manifest.display(),
        running.deployment
    )
}

fn declared_deployment(manifest: &Path) -> Result<String> {
    let value: serde_yaml::Value = serde_yaml::from_str(&std::fs::read_to_string(manifest)?)?;
    value
        .get("deployment")
        .and_then(serde_yaml::Value::as_str)
        .map(str::to_owned)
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
