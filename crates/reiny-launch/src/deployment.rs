//! A bus-independent deployment owner with authenticated local control.
//!
//! Only the owner holds process handles. State files are observations, never
//! authority to signal a PID. The caller supplies bounded bus observations.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::OpenOptions;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use process_wrap::tokio::{ChildWrapper, CommandWrap};
use reiny_core::bindings::{ModuleReport, PortEndpoint, Replay, Retention};
use serde::{Deserialize, Serialize};

use crate::artifacts::integrity::digest;
use crate::file_lock::FileLock;
use crate::modules::{FailurePolicy, RestartPolicy, RunKind};
use crate::prepared::{PreparedDeployment, PreparedModule};

const TICK: Duration = Duration::from_millis(20);
const STOP_GRACE: Duration = Duration::from_secs(2);
const START_GRACE: Duration = Duration::from_secs(30);

/// Whether anything in `desired` has `on_failure: suspend_deployment`. A change to a running
/// deployment that fails then stops everything, whatever it is that fails.
fn suspends_anywhere(desired: &PreparedDeployment) -> bool {
    let modules = desired.nodes.iter().map(|node| &node.run.on_failure);
    let hosts = desired.component_hosts.values();
    modules
        .chain(hosts.map(|host| &host.spec.on_failure))
        .any(|policy| *policy == FailurePolicy::SuspendDeployment)
}
const IO_TIMEOUT: Duration = Duration::from_secs(5);
/// How the answer to a stop begins when everything has ended but the record of it could not
/// be written.
const UNSAVED: &str = "stopped, but the state could not be saved";
const MAX_FRAME: usize = 8 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 64;
/// The status an owner writes, and the one of a hosted deployment.
const STATUS_VERSION: u32 = 4;
const HOSTED_STATUS_VERSION: u32 = 5;
/// Owners of 0.12 write 2, and 3 when hosted. Their status is still read, so that they can be
/// looked at and stopped, but they are sent no plan.
const OLDEST_STATUS_VERSION: u32 = 2;

/// The communication adapter implemented by the embedding CLI.
///
/// Calls must have a bounded duration. A stop acknowledgement only means that
/// the request was delivered; the owner still waits for the exact child.
///
/// The owner asks the modules it is stopping all at once, each from its own
/// thread, so [`Self::request_stop`] must allow concurrent calls. For a module that
/// failed it does so while it goes on calling [`Self::ready`], and a request that
/// outlives its module may still run during [`Self::configure`].
pub trait ModuleObserver: Sync {
    /// Reconfigure the observer before adopting a prepared desired state.
    ///
    /// Implementations should prepare replacement sessions before swapping
    /// their namespace registry, so an error leaves the old registry usable.
    fn configure(&self, _prepared: &PreparedDeployment) -> Result<()> {
        Ok(())
    }

    /// The `owner_generation` of the owner that observes through this, told before it
    /// configures.
    #[doc(hidden)]
    fn owned_by(&self, _owner_generation: &str) {}

    /// Whether this namespace currently declares application readiness. An `Err` that is a
    /// [`std::io::Error`] of [`std::io::ErrorKind::TimedOut`] says that no answer came: the
    /// owner concludes nothing new from it. Any other `Err` ends the owner.
    fn ready(&self, namespace: &str) -> Result<bool>;
    /// Request cooperative application shutdown.
    fn request_stop(&self, namespace: &str) -> Result<()>;
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Control {
    version: u32,
    address: SocketAddr,
    token: String,
    owner_generation: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    token: String,
    owner_generation: String,
    action: Action,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    Status,
    Apply {
        prepared: Box<PreparedDeployment>,
    },
    /// [`Self::Status`], asked as an `apply` begins while the deployment runs. An owner that
    /// does not know it closes the connection, and is then sent a plain [`Self::Apply`].
    BeginApply,
    /// [`Self::Apply`] of an `apply` that saw the deployment run at `revision`. A field
    /// of [`Self::Apply`] would be refused by the owners that do not know it.
    ApplySince {
        prepared: Box<PreparedDeployment>,
        revision: u64,
    },
    Stop,
    WaitStopped,
    WaitTerminal,
    WaitReady {
        timeout_ms: u64,
    },
    WaitRevision {
        revision: u64,
        timeout_ms: u64,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Response {
    status: Option<DeploymentStatus>,
    error: Option<String>,
}

struct Connection {
    stream: TcpStream,
    bytes: Vec<u8>,
    deadline: Instant,
}

struct Waiter {
    stream: TcpStream,
    action: Action,
    deadline: Option<Instant>,
}

mod client;
#[doc(hidden)]
pub use client::stop_leftover_lines;
mod contracts;
#[cfg(unix)]
mod file_limit;
mod gate;
mod hosted;
mod io;
mod lease;
mod lifelines;
mod owner;
mod process;
mod remote;
mod state_writer;
mod status;
mod stop_notice;
pub use client::{
    DeploymentClient, StopSubscription, TerminalSubscription, last_status, root_is_owned, stop,
};
pub use hosted::restarts_every_component_host;
use io::{
    atomic_json, authenticated, disconnected, lock_file, nonce, private_directory, read_frame,
    receive, replace_json, reply, write_frame,
};
pub use owner::{serve, serve_remote};

/// Raise the soft limit of open files of this process, which is about to be an owner. What
/// an owner starts then has the limit of before. On Windows nothing is done.
///
/// Public only because the owner of the CLI opens its sessions before [`serve`].
#[doc(hidden)]
pub fn raise_file_limit() {
    #[cfg(unix)]
    file_limit::raise();
}
use process::{OwnedProcess, ProcessLauncher, ProcessObservation};
pub use remote::{
    RemoteOwnership, RemoteTreeCleanup, SshTarget, reconcile_remote, remote_ownership,
};
pub use status::{
    ComponentHostStatus, ComponentStatus, DeploymentPhase, DeploymentStatus, ModuleStatus,
};
pub use stop_notice::StopNotice;
fn validate_prepared(prepared: &PreparedDeployment, cancel: &crate::CancelToken) -> Result<()> {
    if prepared.components.is_empty() && prepared.component_hosts.is_empty() {
        crate::prepared::validate_legacy(
            &prepared.deployment,
            &prepared.domain,
            &prepared.nodes,
            prepared.engine.as_deref(),
        )
    } else {
        hosted::validate(prepared, cancel)
    }
}
