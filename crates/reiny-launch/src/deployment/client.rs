use std::fs::TryLockError;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Instant;

use super::stop_notice::Note;
use super::{
    Action, Context, Control, DeploymentPhase, DeploymentStatus, Duration, ErrorKind,
    HOSTED_STATUS_VERSION, IO_TIMEOUT, OLDEST_STATUS_VERSION, OpenOptions, Path, PathBuf,
    PreparedDeployment, Request, Response, Result, START_GRACE, STATUS_VERSION, TcpStream, UNSAVED,
    bail, ensure, read_frame, write_frame,
};

/// An authenticated connection capability for one owner incarnation.
///
/// This type deliberately does not implement `Debug` or `Serialize`.
#[derive(Clone)]
pub struct DeploymentClient {
    control: Control,
    root: PathBuf,
    /// Whether the owner's latest answer was `Completed`; shared by clones.
    completed: Arc<AtomicBool>,
    /// The status version of the owner's latest answer, 0 before the first; shared by clones.
    version: Arc<AtomicU32>,
}

impl DeploymentClient {
    /// Find and authenticate the owner of a root. Stale files return `None`, and so
    /// does an unreadable endpoint file while no owner holds the root.
    pub fn find(root: &Path) -> Result<Option<Self>> {
        let Some(client) = Self::endpoint(root)? else {
            return Ok(None);
        };
        // A newly published endpoint can still be reconciling its children.
        // Use the same bound as apply, rather than treating slow startup as stale.
        match client.request(Action::Status, Some(START_GRACE)) {
            Ok(_) => Ok(Some(client)),
            Err(error) => {
                tracing::debug!(%error, "deployment owner is unavailable");
                Ok(None)
            }
        }
    }

    /// The endpoint published under `root`, without asking its owner anything.
    /// Shared with `reiny-cli`, not part of the API.
    #[doc(hidden)]
    pub fn endpoint(root: &Path) -> Result<Option<Self>> {
        let bytes = match std::fs::read(root.join(".reiny/control.json")) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let control: Control = match serde_json::from_slice(&bytes) {
            Ok(control) => control,
            // An unreadable file cannot say whether its owner lives; its lock can.
            Err(error) if !root_is_owned(root)? => {
                tracing::debug!(%error, "ignoring an unreadable owner endpoint");
                return Ok(None);
            }
            Err(error) => {
                return Err(anyhow::Error::new(error).context(format!(
                    "an owner holds {} but its control.json cannot be read",
                    root.display()
                )));
            }
        };
        ensure!(
            control.version == 1 && control.address.ip().is_loopback(),
            "invalid owner control address"
        );
        Ok(Some(Self {
            control,
            root: root.to_owned(),
            completed: Arc::default(),
            version: Arc::default(),
        }))
    }

    /// Read live state from the authenticated owner.
    pub fn status(&self) -> Result<DeploymentStatus> {
        self.request(Action::Status, Some(IO_TIMEOUT))
    }

    /// [`Self::status`], waiting this long for the answer.
    /// Shared with `reiny-cli`, not part of the API.
    #[doc(hidden)]
    pub fn status_within(&self, wait: Duration) -> Result<DeploymentStatus> {
        self.request(Action::Status, Some(wait))
    }

    /// The `owner_generation` of the owner that published this endpoint.
    /// Shared with `reiny-cli`, not part of the API.
    #[doc(hidden)]
    #[must_use]
    pub fn owner_generation(&self) -> &str {
        &self.control.owner_generation
    }

    /// Fail if the owner is of an older reiny, which can be looked at and stopped but is
    /// sent no plan. Asks it only if it has not answered yet.
    /// Shared with `reiny-cli`, not part of the API.
    #[doc(hidden)]
    pub fn require_current(&self) -> Result<()> {
        let mut version = self.version.load(Ordering::Acquire);
        if version == 0 {
            version = self.request(Action::Status, Some(START_GRACE))?.version;
        }
        current(version)
    }

    /// Reconcile a prepared desired state, preserving unchanged processes.
    ///
    /// A successful response confirms reconciliation, not application readiness.
    /// Use [`Self::wait_ready`] to verify application contracts.
    ///
    /// # Errors
    /// Also when the owner is of an older reiny: stop it first.
    pub fn apply(&self, prepared: &PreparedDeployment) -> Result<DeploymentStatus> {
        self.require_current()?;
        self.request(
            Action::Apply {
                prepared: Box::new(prepared.clone()),
            },
            Some(START_GRACE),
        )
    }

    /// [`Self::status`], asked as an `apply` of a running deployment begins. Only an owner
    /// that answers it may be sent [`Self::apply_since`]; those of 0.12.2 and before close
    /// the connection instead.
    /// Shared with `reiny-cli`, not part of the API.
    #[doc(hidden)]
    pub fn begin_apply(&self) -> Result<DeploymentStatus> {
        let status = self.request(Action::BeginApply, Some(IO_TIMEOUT))?;
        current(status.version)?;
        Ok(status)
    }

    /// [`Self::apply`] that starts nothing if the deployment has been suspended or has
    /// failed since [`Self::begin_apply`] showed it running at `revision`.
    /// Shared with `reiny-cli`, not part of the API.
    #[doc(hidden)]
    pub fn apply_since(
        &self,
        prepared: &PreparedDeployment,
        revision: u64,
    ) -> Result<DeploymentStatus> {
        self.require_current()?;
        self.request(
            Action::ApplySince {
                prepared: Box::new(prepared.clone()),
                revision,
            },
            Some(START_GRACE),
        )
    }

    /// Stop all owned process trees; returns only after they have been reaped. An `apply`
    /// that is preparing the deployment is cancelled too, unless the owner's latest answer
    /// to this client was `Completed`: ending the owner of finished tasks is not a stop.
    ///
    /// The client does not ask again before it decides that. If the owner may have been
    /// given new work since that answer, an `apply` prepared by someone else can go on
    /// and start the deployment again: use [`crate::stop`], which notes every stop.
    pub fn stop(&self) -> Result<DeploymentStatus> {
        let sent = self.open(Action::Stop, Some(START_GRACE));
        // An owner that refuses the connection is gone, and a note for it would only cancel
        // an `apply` begun since, as between `reiny stop` and the next `apply`.
        let gone = sent.as_ref().is_err_and(refused);
        let completed = self.completed.load(Ordering::Acquire);
        let note = (!gone && !completed).then(|| Note::leave(&self.root));
        let result = self.finish_stop(sent);
        if let Some(note) = note {
            note.wait();
        }
        result
    }

    fn finish_stop(&self, sent: Result<TcpStream>) -> Result<DeploymentStatus> {
        sent.and_then(|stream| self.answer(stream))
            .or_else(|error| {
                // The owner's own word that everything has ended.
                if error.to_string().starts_with(UNSAVED) {
                    return Err(error);
                }
                // Another stop may have ended the owner before it answered this one.
                if let Some(status) = self.ended_stopped() {
                    return Ok(status);
                }
                // A lock that is there and free is the only proof that no owner is left.
                let gone = self.root.join(".reiny/owner.lock").exists()
                    && matches!(root_is_owned(&self.root), Ok(false));
                Err(error.context(if gone {
                    "deployment has no live owner"
                } else {
                    "the deployment may still be running: its owner did not confirm the stop"
                }))
            })
    }

    /// The final state of this owner, if it is gone and left the deployment stopped.
    fn ended_stopped(&self) -> Option<DeploymentStatus> {
        let deadline = Instant::now() + IO_TIMEOUT;
        while root_is_owned(&self.root).ok()? {
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        last_status(&self.root).ok()?.filter(|status| {
            status.owner_generation == self.control.owner_generation
                && status.phase == DeploymentPhase::Stopped
        })
    }

    /// Subscribe until shutdown has reaped all owned children.
    ///
    /// Owner disappearance or an autonomous owner error wakes this call with an
    /// error. There is no client polling or read timeout for this subscription.
    pub fn wait_stopped(&self) -> Result<DeploymentStatus> {
        self.watch_stopped()?.wait()
    }

    /// Register a termination subscription before triggering another action.
    ///
    /// Registration is acknowledged by the owner; the returned subscription can
    /// be moved to a waiting thread without a subscribe/stop race.
    pub fn watch_stopped(&self) -> Result<StopSubscription> {
        let mut stream = self.open(Action::WaitStopped, Some(IO_TIMEOUT))?;
        decode_response(&mut stream, &self.control.owner_generation)?;
        stream.set_read_timeout(None)?;
        Ok(StopSubscription {
            stream,
            owner_generation: self.control.owner_generation.clone(),
        })
    }

    /// Wait until shutdown or successful completion has reaped all owned trees.
    ///
    /// Successful task completion leaves the owner available for later apply.
    pub fn wait_terminal(&self) -> Result<DeploymentStatus> {
        self.watch_terminal()?.wait()
    }

    /// Register a shutdown/completion subscription before triggering an action.
    ///
    /// Registration is acknowledged. Already-completed deployments notify the
    /// subscription immediately; owner failure or disappearance returns an error.
    pub fn watch_terminal(&self) -> Result<TerminalSubscription> {
        let mut stream = self.open(Action::WaitTerminal, Some(IO_TIMEOUT))?;
        decode_response(&mut stream, &self.control.owner_generation)?;
        stream.set_read_timeout(None)?;
        Ok(TerminalSubscription {
            stream,
            owner_generation: self.control.owner_generation.clone(),
        })
    }

    /// Wait on the owner's state events, rather than polling status files.
    pub fn wait_ready(&self, timeout: Duration) -> Result<DeploymentStatus> {
        self.require_current()?;
        self.request(
            Action::WaitReady {
                timeout_ms: u64::try_from(timeout.as_millis())?,
            },
            Some(timeout.saturating_add(IO_TIMEOUT)),
        )
    }

    /// Wait until the owner publishes a revision newer than `revision`.
    pub fn wait_for_revision(&self, revision: u64, timeout: Duration) -> Result<DeploymentStatus> {
        self.request(
            Action::WaitRevision {
                revision,
                timeout_ms: u64::try_from(timeout.as_millis())?,
            },
            Some(timeout.saturating_add(IO_TIMEOUT)),
        )
    }

    fn request(&self, action: Action, timeout: Option<Duration>) -> Result<DeploymentStatus> {
        self.answer(self.open(action, timeout)?)
    }

    fn answer(&self, mut stream: TcpStream) -> Result<DeploymentStatus> {
        let status = decode_response(&mut stream, &self.control.owner_generation)?;
        let completed = status.phase == DeploymentPhase::Completed;
        self.completed.store(completed, Ordering::Release);
        self.version.store(status.version, Ordering::Release);
        Ok(status)
    }

    fn open(&self, action: Action, timeout: Option<Duration>) -> Result<TcpStream> {
        let mut stream = TcpStream::connect_timeout(&self.control.address, IO_TIMEOUT)
            .context("deployment owner disappeared")?;
        stream.set_read_timeout(timeout)?;
        stream.set_write_timeout(Some(IO_TIMEOUT))?;
        write_frame(
            &mut stream,
            &Request {
                token: self.control.token.clone(),
                owner_generation: self.control.owner_generation.clone(),
                action,
            },
        )?;
        Ok(stream)
    }
}

fn readable(version: u32) -> Result<()> {
    ensure!(
        (OLDEST_STATUS_VERSION..=HOSTED_STATUS_VERSION).contains(&version),
        "unsupported deployment status version"
    );
    Ok(())
}

fn current(version: u32) -> Result<()> {
    ensure!(
        version >= STATUS_VERSION,
        "the running deployment belongs to an older reiny (status version {version}); stop it \
         first with `reiny stop`, then apply again"
    );
    Ok(())
}

/// Whether nothing listens where the request was to go.
///
/// Windows also refuses a connection while the queue of the listener is full (see its
/// `listen`). An owner that has not taken 128 connections would count as gone there, and
/// `DeploymentClient::stop` would leave no note; it still says that the deployment may be
/// running, and `reiny stop` notes every stop. Read, not tried.
fn refused(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<std::io::Error>()
        .is_some_and(|error| error.kind() == ErrorKind::ConnectionRefused)
}

/// Stop the deployment of `root`, and cancel an `apply` that is preparing it.
///
/// # Errors
///
/// When there is no owner to stop, or the owner does not confirm that it stopped. The
/// message says whether the deployment may still be running.
pub fn stop(root: &Path) -> Result<DeploymentStatus> {
    // Read first: whoever ends the owner once the note is there removes this file.
    let owner = DeploymentClient::endpoint(root)?;
    let note = Note::leave(root);
    // With an endpoint the request always goes out first: nothing else on the disk may hold
    // it back.
    let result = match owner {
        Some(owner) => owner.finish_stop(owner.open(Action::Stop, Some(START_GRACE))),
        None => Err(without_endpoint(root)),
    };
    note.wait();
    result
}

/// Report leftovers after the stop and its notice. Used only by the CLI.
#[doc(hidden)]
#[must_use]
pub fn stop_leftover_lines(root: &Path, result: &Result<DeploymentStatus>) -> Vec<String> {
    match result {
        Err(error) if error.to_string() == "deployment has no live owner" => {
            super::gate::stop_lines(root)
        }
        // No spawn generations: the stop may have cancelled an initial apply at the gate.
        Ok(state)
            if state.modules.values().all(|m| m.generation == 0)
                && state.component_hosts.values().all(|h| h.generation == 0) =>
        {
            super::gate::stop_lines(root)
        }
        _ => Vec::new(),
    }
}

/// Why nothing could be asked to stop.
fn without_endpoint(root: &Path) -> anyhow::Error {
    if !root.join(".reiny").is_dir() {
        return anyhow::anyhow!(
            "nothing was stopped: {} has no .reiny directory, so a deployment that runs cannot \
             be reached from here",
            root.display()
        );
    }
    match root_is_owned(root) {
        Ok(false) => anyhow::anyhow!("deployment has no live owner"),
        Ok(true) => anyhow::anyhow!(
            "the deployment may still be running: an owner holds {} but has not published how \
             to reach it; run `reiny stop` again",
            root.display()
        ),
        Err(error) => error.context(format!(
            "the deployment may still be running: the owner lock of {} cannot be read",
            root.display()
        )),
    }
}

/// Whether some process holds the root's owner lock at this moment. Neither waits nor
/// writes anything.
///
/// # Errors
/// The lock file is there but cannot be opened or asked.
/// Shared with `reiny-cli`, not part of the API.
#[doc(hidden)]
pub fn root_is_owned(root: &Path) -> Result<bool> {
    let file = match OpenOptions::new()
        .read(true)
        .open(root.join(".reiny/owner.lock"))
    {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    Ok(has_exclusive_holder(&file)?)
}

/// Ask without keeping a lock or mistaking another reader for an exclusive holder.
pub(super) fn has_exclusive_holder(file: &std::fs::File) -> std::io::Result<bool> {
    match file.try_lock_shared() {
        // Unlocked, not just closed: a forked child may still hold the descriptor.
        Ok(()) => {
            file.unlock()?;
            Ok(false)
        }
        Err(TryLockError::WouldBlock) => Ok(true),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

/// An already-registered, single-connection termination subscription.
pub struct StopSubscription {
    stream: TcpStream,
    owner_generation: String,
}

impl StopSubscription {
    /// Wait for exact child cleanup, or an owner failure/disappearance.
    pub fn wait(mut self) -> Result<DeploymentStatus> {
        let status = decode_response(&mut self.stream, &self.owner_generation)?;
        ensure!(
            status.phase == DeploymentPhase::Stopped,
            "deployment did not stop cleanly"
        );
        Ok(status)
    }
}

/// An acknowledged subscription to successful task completion or shutdown.
pub struct TerminalSubscription {
    pub(super) stream: TcpStream,
    pub(super) owner_generation: String,
}

impl TerminalSubscription {
    /// Wait until all owned trees have been reaped, or the owner fails/disappears.
    pub fn wait(mut self) -> Result<DeploymentStatus> {
        let status = decode_response(&mut self.stream, &self.owner_generation)?;
        ensure!(
            matches!(
                status.phase,
                DeploymentPhase::Stopped | DeploymentPhase::Completed
            ),
            "deployment did not reach a clean terminal state"
        );
        Ok(status)
    }
}

pub(super) fn decode_response(
    stream: &mut TcpStream,
    owner_generation: &str,
) -> Result<DeploymentStatus> {
    let response: Response =
        read_frame(stream).context("deployment owner disappeared or stopped responding")?;
    if let Some(error) = response.error {
        bail!("{error}");
    }
    let status = response.status.context("owner returned no status")?;
    readable(status.version)?;
    ensure!(
        status.owner_generation == owner_generation,
        "owner incarnation changed"
    );
    Ok(status)
}

/// Read the last observation without claiming that its owner or PIDs are alive.
pub fn last_status(root: &Path) -> Result<Option<DeploymentStatus>> {
    let bytes = match std::fs::read(root.join(".reiny/state.json")) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut status: DeploymentStatus = serde_json::from_slice(&bytes)?;
    readable(status.version)?;
    status.owner_alive = false;
    Ok(Some(status))
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    /// Such as on a card that was remounted read-only. A user who may write anyway, such as
    /// root, does not notice the difference.
    #[test]
    fn a_lock_that_cannot_be_written_still_says_whether_it_is_held() -> Result<()> {
        let empty = tempfile::tempdir()?;
        assert!(!root_is_owned(empty.path())?);
        assert!(std::fs::read_dir(empty.path())?.next().is_none());

        let root = tempfile::tempdir()?;
        std::fs::create_dir(root.path().join(".reiny"))?;
        let path = root.path().join(".reiny/owner.lock");
        let owner = std::fs::File::create(&path)?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400))?;
        assert!(!root_is_owned(root.path())?);

        owner.try_lock()?;

        assert!(root_is_owned(root.path())?);
        owner.unlock()?;
        Ok(())
    }

    /// Only a refused connection says that an owner is gone. Any other failure to reach it
    /// may leave it running, and an `apply` that is being prepared has to hear of the stop.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_stop_is_noted_unless_the_owner_refuses_the_connection() -> Result<()> {
        // Nothing listens on the first. The second cannot be connected to at all: TCP has
        // no route to the broadcast address of the loopback network.
        let closed = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        let unreachable = std::net::SocketAddr::from(([127, 255, 255, 255], closed.port()));
        for (address, noted) in [(closed, false), (unreachable, true)] {
            let root = tempfile::tempdir()?;
            std::fs::create_dir(root.path().join(".reiny"))?;
            std::fs::write(
                root.path().join(".reiny/control.json"),
                serde_json::to_vec(&serde_json::json!({
                    "version": 1, "address": address, "token": "t", "owner_generation": "g",
                }))?,
            )?;
            let client = DeploymentClient::endpoint(root.path())?.context("no endpoint")?;
            let notice = crate::StopNotice::watch(root.path());

            let stopped = client.stop();

            let error = format!("{:#}", stopped.err().context("stopped")?);
            assert!(error.contains("may still be running"), "{address}: {error}");
            assert_eq!(notice.arrived(), noted, "{address}: {error}");
        }
        Ok(())
    }
}
