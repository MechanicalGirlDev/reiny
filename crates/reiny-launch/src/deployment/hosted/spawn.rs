use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;

use serde::Serialize;

use super::super::gate::Locks;
use super::super::{PreparedDeployment, ProcessLauncher, ProcessObservation, SshTarget};
use super::{
    BTreeSet, Context, DeploymentStatus, Hosted, Phase, Result, Session, SessionIdentity,
    TcpListener, assignment, codec, ensure, protocol,
};

// This engine-neutral shape is the SDK ProcessHost's inherited Bootstrap.
#[derive(Serialize)]
struct Bootstrap<'a> {
    address: SocketAddr,
    identity: &'a SessionIdentity,
    nonce: &'a protocol::Nonce,
}

impl Hosted {
    pub(in crate::deployment) fn spawn(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
        targets: &BTreeMap<String, SshTarget>,
        launcher: &mut ProcessLauncher,
        staged: &mut BTreeMap<String, Staged>,
        locks: &Locks,
    ) -> Result<()> {
        for name in desired.component_hosts.keys() {
            if self.sessions.contains_key(name) {
                continue;
            }
            self.lifelines.check()?;
            let started = match staged.remove(name) {
                None => self.spawn_one(
                    desired,
                    deployment,
                    launcher,
                    name,
                    targets.get(name),
                    locks,
                ),
                Some(staged) => self.start_staged(desired, deployment, launcher, staged, locks),
            };
            self.lifelines.progress();
            if let Err(error) = started {
                self.fail(desired, deployment, name, &format!("{error:#}"))?;
                break;
            }
        }
        Ok(())
    }

    fn spawn_one(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
        launcher: &mut ProcessLauncher,
        name: &str,
        target: Option<&SshTarget>,
        locks: &Locks,
    ) -> Result<()> {
        let host = desired
            .component_hosts
            .get(name)
            .context("missing prepared host")?;
        let mut assignments = assignments(desired, name)?;
        let transport = assignment::transport(host, desired)?;
        let generation = launcher
            .next_generation()
            .context("host generation exhausted")?;
        let identity = self.identity(
            &deployment.owner_generation,
            name,
            generation,
            &host.fingerprint,
        )?;
        let (nonce, listener) = endpoint()?;
        self.lifelines.hold_listener(&listener);
        let bootstrap = bootstrap(
            listener.local_addr()?,
            target.map(|target| target.control_port),
            &identity,
            &nonce,
        )?;
        let (reader, writer) = std::io::pipe()?;
        let directory = launcher.directory(generation);
        std::fs::create_dir_all(&directory)?;
        let Launch {
            mut command,
            remote,
            stdout_reader,
        } = launch(
            desired,
            host,
            target,
            &mut assignments,
            &identity,
            &directory,
            listener.local_addr()?.port(),
        )?;
        // A crash after this reservation can only leave Unknown, never erase the remote
        // execution obligation. No SSH effects precede it.
        if let Some(record) = &remote {
            super::super::remote::reserve(&self.writer, &desired.root, record)?;
        }
        complete(&mut command, reader, &directory)?;
        locks.hand_to(name, &mut command);
        let process = launcher
            .spawn(command, ProcessObservation::Hosted)
            .with_context(|| format!("spawning component host {name}"))?;
        self.lifelines.check()?;
        let pid = process.id().context("spawned host has no PID")?;
        self.children.insert(name.to_owned(), process);
        let mut local_bootstrap = None;
        let gate = if let Some(stdout) = stdout_reader {
            Some(super::super::remote::Gate::new(stdout, writer, bootstrap))
        } else {
            local_bootstrap = Some((writer, bootstrap));
            None
        };
        let session = self.session(
            listener,
            identity,
            nonce,
            assignments,
            transport,
            remote,
            gate,
            desired,
            directory.join("stderr.log"),
        );
        self.register(deployment, name, session, pid, generation)?;
        if let Some((mut writer, bootstrap)) = local_bootstrap {
            writer.write_all(&bootstrap)?;
        }
        Ok(())
    }

    /// Start a host on this machine that needs nothing more from the disk but its `exec`.
    fn start_staged(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
        launcher: &mut ProcessLauncher,
        staged: Staged,
        locks: &Locks,
    ) -> Result<()> {
        let Staged {
            name,
            generation,
            assignments,
            transport,
            mut command,
            mut pipe,
        } = staged;
        let host = desired
            .component_hosts
            .get(&name)
            .context("missing prepared host")?;
        let identity = self.identity(
            &deployment.owner_generation,
            &name,
            generation,
            &host.fingerprint,
        )?;
        let (nonce, listener) = endpoint()?;
        self.lifelines.hold_listener(&listener);
        let bootstrap = bootstrap(listener.local_addr()?, None, &identity, &nonce)?;
        locks.hand_to(&name, &mut command);
        let process = launcher
            .spawn(command, ProcessObservation::Hosted)
            .with_context(|| format!("spawning component host {name}"))?;
        self.lifelines.check()?;
        let pid = process.id().context("spawned host has no PID")?;
        self.children.insert(name.clone(), process);
        let session = self.session(
            listener,
            identity,
            nonce,
            assignments,
            transport,
            None,
            None,
            desired,
            launcher.directory(generation).join("stderr.log"),
        );
        self.register(deployment, &name, session, pid, generation)?;
        pipe.write_all(&bootstrap)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn session(
        &self,
        listener: Arc<TcpListener>,
        identity: SessionIdentity,
        nonce: protocol::Nonce,
        assignments: Vec<protocol::ComponentAssignment>,
        transport: protocol::TransportSettings,
        remote: Option<super::super::remote::RemoteOwnership>,
        gate: Option<super::super::remote::Gate>,
        desired: &PreparedDeployment,
        log: std::path::PathBuf,
    ) -> Session {
        let engine = expected_engine(desired.engine.as_deref(), &transport);
        Session {
            door: Some(super::door::Door::new(listener)),
            channel: None,
            identity,
            nonce: Some(nonce),
            assignments,
            transport,
            engine,
            log,
            phase: Phase::Authenticating,
            reports: BTreeSet::new(),
            startup_deadline: self.deadline,
            stop_deadline: None,
            stop_reason: None,
            stop_requested: false,
            failure: None,
            remote,
            gate,
            writer: Arc::clone(&self.writer),
        }
    }

    fn register(
        &mut self,
        deployment: &mut DeploymentStatus,
        name: &str,
        session: Session,
        pid: u32,
        generation: u64,
    ) -> Result<()> {
        self.sessions.insert(name.to_owned(), session);
        let status = deployment
            .component_hosts
            .get_mut(name)
            .context("missing host status")?;
        status.pid = Some(pid);
        status.generation = generation;
        status.graph_generation = self.graph_generation;
        Ok(())
    }

    fn identity(
        &self,
        owner_generation: &str,
        name: &str,
        generation: u64,
        fingerprint: &str,
    ) -> Result<SessionIdentity> {
        Ok(SessionIdentity {
            owner_generation: protocol::OwnerGeneration(u64::from_str_radix(
                owner_generation
                    .get(..16)
                    .context("invalid owner generation")?,
                16,
            )?),
            graph_generation: protocol::GraphGeneration(self.graph_generation),
            host_id: protocol::HostId(name.to_owned()),
            host_generation: protocol::HostGeneration(generation),
            graph_digest: protocol::PreparedDigest(self.digest.clone()),
            bundle_digest: protocol::PreparedDigest(fingerprint.to_owned()),
        })
    }
}

/// A host with all that its start needs from the disk, apart from the `exec`.
pub(in crate::deployment) struct Staged {
    name: String,
    generation: u64,
    assignments: Vec<protocol::ComponentAssignment>,
    transport: protocol::TransportSettings,
    command: Command,
    pipe: std::io::PipeWriter,
}

impl Staged {
    pub(in crate::deployment) fn name(&self) -> &str {
        &self.name
    }
}

/// Do for host `name` on this machine what its start does on the disk.
pub(in crate::deployment) fn stage(
    desired: &PreparedDeployment,
    name: String,
    generation: u64,
    directory: &Path,
) -> Result<Staged> {
    let host = desired
        .component_hosts
        .get(&name)
        .context("missing prepared host")?;
    let assignments = assignments(desired, &name)?;
    let transport = assignment::transport(host, desired)?;
    std::fs::create_dir_all(directory)?;
    let mut command = local_command(host, directory, desired.engine.as_deref())?;
    let (reader, pipe) = std::io::pipe()?;
    complete(&mut command, reader, directory)?;
    Ok(Staged {
        name,
        generation,
        assignments,
        transport,
        command,
        pipe,
    })
}

fn assignments(
    desired: &PreparedDeployment,
    name: &str,
) -> Result<Vec<protocol::ComponentAssignment>> {
    let mut assignments = desired
        .components
        .iter()
        .filter(|component| component.host == name)
        .map(assignment::instance)
        .collect::<Result<Vec<_>>>()?;
    assignments.sort_by(|left, right| left.bindings.namespace.cmp(&right.bindings.namespace));
    Ok(assignments)
}

fn endpoint() -> Result<(protocol::Nonce, Arc<TcpListener>)> {
    let mut secret = [0; 32];
    getrandom::fill(&mut secret).map_err(|_| anyhow::anyhow!("host nonce entropy unavailable"))?;
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    listener.set_nonblocking(true)?;
    Ok((protocol::Nonce::new(secret), Arc::new(listener)))
}

/// The engine that the components on `transport` have to report, where one is named at all.
fn expected_engine(
    engine: Option<&str>,
    transport: &protocol::TransportSettings,
) -> Option<String> {
    engine.map(|engine| match transport {
        protocol::TransportSettings::Local { .. } => {
            reiny_core::bindings::LOCAL_ENGINE_ID.to_owned()
        }
        _ => engine.to_owned(),
    })
}

/// The engine a host is told of: none on `local` transport.
fn host_engine<'a>(
    host: &crate::PreparedComponentHost,
    engine: Option<&'a str>,
) -> Option<&'a str> {
    engine.filter(|_| host.spec.transport != crate::ComponentTransport::Local)
}

fn local_command(
    host: &crate::PreparedComponentHost,
    directory: &Path,
    engine: Option<&str>,
) -> Result<Command> {
    let mut command = Command::new(&host.executable);
    if let Some(engine) = host_engine(host, engine) {
        command.arg("--engine").arg(engine);
    }
    command
        .current_dir(&host.module_dir)
        .env("REINY_BUNDLE_DIR", &host.bundle_dir)
        .env_remove("REINY_CONFIG_DIR")
        .env_remove("REINY_MODULE_REPORT")
        .env_remove("REINY_SPAWNED")
        .stdout(File::create(directory.join("stdout.log"))?);
    Ok(command)
}

/// A host ends when its control connection does.
fn complete(command: &mut Command, stdin: std::io::PipeReader, directory: &Path) -> Result<()> {
    super::super::lease::withhold(command);
    command
        .stdin(Stdio::from(stdin))
        .stderr(File::create(directory.join("stderr.log"))?);
    Ok(())
}

struct Launch {
    command: Command,
    remote: Option<super::super::remote::RemoteOwnership>,
    stdout_reader: Option<std::io::PipeReader>,
}

fn bootstrap(
    mut address: SocketAddr,
    remote_port: Option<u16>,
    identity: &SessionIdentity,
    nonce: &protocol::Nonce,
) -> Result<Vec<u8>> {
    if let Some(port) = remote_port {
        address.set_port(port);
    }
    let bytes = codec::frame(&Bootstrap {
        address,
        identity,
        nonce,
    })?;
    // One small inherited pipe write cannot depend on a peer making progress.
    ensure!(bytes.len() <= 4096, "host bootstrap exceeds pipe bound");
    Ok(bytes)
}

fn launch(
    desired: &PreparedDeployment,
    host: &crate::PreparedComponentHost,
    target: Option<&SshTarget>,
    assignments: &mut [protocol::ComponentAssignment],
    identity: &SessionIdentity,
    directory: &Path,
    local_port: u16,
) -> Result<Launch> {
    let mut remote = None;
    let mut stdout_reader = None;
    let command = if let Some(target) = target {
        let (mut command, target_digest) = target.command(
            host,
            desired,
            assignments,
            directory,
            local_port,
            host_engine(host, desired.engine.as_deref()),
        )?;
        let record = super::super::remote::RemoteOwnership {
            identity: identity.clone(),
            target_digest,
            local_client_reaped: false,
            cooperative_outcome: None,
            remote_command_exit: None,
            tree_cleanup: super::super::remote::RemoteTreeCleanup::Unknown,
            reconciliation: None,
        };
        remote = Some(record);
        let (read, write) = std::io::pipe()?;
        stdout_reader = Some(read);
        command.stdout(write);
        command
    } else {
        local_command(host, directory, desired.engine.as_deref())?
    };
    Ok(Launch {
        command,
        remote,
        stdout_reader,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Rust API may give a host `local` transport: it is told of no engine, and its
    /// components run on the engine of that name.
    #[test]
    fn a_host_on_local_transport_is_told_of_no_engine() -> Result<()> {
        let host = |transport: &str| -> Result<crate::prepared::PreparedComponentHost> {
            Ok(crate::prepared::PreparedComponentHost {
                engine_config: None,
                module_dir: ".".into(),
                executable: "true".into(),
                bundle_dir: ".".into(),
                spec: serde_json::from_value(serde_json::json!({
                    "provider": "p", "bin": "host", "transport": transport
                }))?,
                provider: serde_json::from_value(serde_json::json!({"type": "process"}))?,
                instances: Vec::new(),
                fingerprint: String::new(),
            })
        };
        let logs = tempfile::tempdir()?;
        let arguments = |transport: &str| -> Result<Vec<String>> {
            let command = local_command(&host(transport)?, logs.path(), Some("zenoh"))?;
            Ok(command
                .get_args()
                .map(|argument| argument.to_string_lossy().into_owned())
                .collect())
        };
        assert_eq!(arguments("local")?, [] as [&str; 0]);
        assert_eq!(arguments("routed_zenoh")?, ["--engine", "zenoh"]);
        let local = protocol::TransportSettings::Local {
            domain: "d".into(),
            placement: std::collections::BTreeMap::new(),
        };
        assert_eq!(
            expected_engine(Some("zenoh"), &local).as_deref(),
            Some("local")
        );
        assert_eq!(expected_engine(None, &local), None);
        Ok(())
    }

    /// A host has no start of its own to tell a stop request by: an inherited one must not
    /// reach it, nor what it starts.
    #[test]
    fn a_host_is_not_given_when_it_was_started() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let host = crate::prepared::PreparedComponentHost {
            engine_config: None,
            module_dir: directory.path().to_owned(),
            executable: "true".into(),
            bundle_dir: directory.path().to_owned(),
            spec: serde_json::from_value(serde_json::json!({"provider": "p", "bin": "host"}))?,
            provider: serde_json::from_value(serde_json::json!({"type": "process"}))?,
            instances: Vec::new(),
            fingerprint: String::new(),
        };
        let command = local_command(&host, directory.path(), None)?;
        let removed = command
            .get_envs()
            .any(|(name, value)| name == "REINY_SPAWNED" && value.is_none());
        assert!(removed, "REINY_SPAWNED is inherited");
        Ok(())
    }
}
