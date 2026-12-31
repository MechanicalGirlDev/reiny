use std::collections::BTreeMap;
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use reiny_launch::{
    DeploymentClient, DeploymentPhase, DeploymentStatus, ModuleObserver, PreparedDeployment,
};

use super::{Event, EventKind, Fault, Fixture};

pub(super) const DEADLINE: Duration = Duration::from_secs(30);

/// Wait until this process, which runs the owner, is or is not verifying a plan.
fn wait_for_verification(running: bool) -> Result<()> {
    if !cfg!(target_os = "linux") {
        // No list of thread names to look at: give the request time to arrive.
        std::thread::sleep(Duration::from_secs(u64::from(running)));
        return Ok(());
    }
    let deadline = Instant::now() + DEADLINE;
    loop {
        let verifying = std::fs::read_dir("/proc/self/task")?.any(|task| {
            task.and_then(|task| std::fs::read_to_string(task.path().join("comm")))
                .is_ok_and(|name| name.trim_end() == "reiny-verify")
        });
        if verifying == running {
            return Ok(());
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "verification running: {verifying}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

struct Observer;

impl ModuleObserver for Observer {
    fn ready(&self, _: &str) -> Result<bool> {
        anyhow::bail!("hosted graph reached legacy observer")
    }
    fn request_stop(&self, _: &str) -> Result<()> {
        anyhow::bail!("hosted graph reached legacy stop")
    }
}

pub(super) struct Harness {
    // Stop and join the owner before deleting the files it still publishes.
    lifetime: Lifetime,
    _root: tempfile::TempDir,
    prepared: PreparedDeployment,
    pub(super) client: DeploymentClient,
    sockets: Arc<Mutex<BTreeMap<String, TcpStream>>>,
    incoming: mpsc::Receiver<Event>,
    received: Vec<Event>,
}

struct Lifetime {
    owner: Option<JoinHandle<Result<()>>>,
    owner_stop: Arc<AtomicBool>,
    listener: Option<JoinHandle<Result<()>>>,
    listener_stop: Arc<AtomicBool>,
    address: std::net::SocketAddr,
}

impl Harness {
    pub(super) fn start(fault: Fault, suspend: bool) -> Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let address = listener.local_addr()?;
        let (root, prepared) = fixture::build(fault, suspend, address)?;
        let kept = prepared.clone();
        let sockets = Arc::new(Mutex::new(BTreeMap::new()));
        let shared_sockets = Arc::clone(&sockets);
        let listener_stop = Arc::new(AtomicBool::new(false));
        let signal = Arc::clone(&listener_stop);
        let (sender, incoming) = mpsc::sync_channel(64);
        let listener = std::thread::spawn(move || {
            collector::Collector {
                listener,
                stop: signal,
                sockets: shared_sockets,
                sender,
            }
            .run()
        });
        let owner_stop = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&owner_stop);
        let (started, ready) = mpsc::sync_channel(1);
        let owner = std::thread::spawn(move || {
            reiny_launch::serve(prepared, &Observer, &stop, &|| {
                started.send(()).context("owner rendezvous closed")
            })
        });
        let mut lifetime = Lifetime {
            owner: Some(owner),
            owner_stop,
            listener: Some(listener),
            listener_stop,
            address,
        };
        if let Err(error) = ready.recv_timeout(DEADLINE) {
            lifetime.owner_stop.store(true, Ordering::Release);
            let owner_result = lifetime
                .owner
                .take()
                .context("owner thread")?
                .join()
                .map_err(|_| anyhow::anyhow!("owner panicked before listening"))?;
            return owner_result
                .and(Err(error.into()))
                .context("owner bootstrap failed");
        }
        let client = DeploymentClient::find(root.path())?.context("owner not listening")?;
        Ok(Self {
            _root: root,
            prepared: kept,
            client,
            lifetime,
            sockets,
            incoming,
            received: Vec::new(),
        })
    }

    /// `apply` the running plan again, with a bundle that takes far longer to verify than
    /// any test runs: a sparse file that the owner has to hash.
    pub(super) fn apply_slowly(&self) -> Result<JoinHandle<Result<DeploymentStatus>>> {
        let host = self
            .prepared
            .component_hosts
            .values()
            .next()
            .context("no host")?;
        std::fs::File::create(host.bundle_dir.join("slow"))?.set_len(64 << 30)?;
        let client = self.client.clone();
        let prepared = self.prepared.clone();
        // One left by an earlier scenario ends soon after it was cancelled.
        wait_for_verification(false)?;
        let apply = std::thread::spawn(move || client.apply(&prepared));
        wait_for_verification(true)?;
        Ok(apply)
    }

    pub(super) fn host_directories(&self) -> Vec<std::path::PathBuf> {
        self.prepared
            .component_hosts
            .values()
            .map(|host| host.module_dir.clone())
            .collect()
    }

    /// `apply` the deployment with other settings of its engine, which replaces the hosts.
    pub(super) fn apply_other_engine_config(&mut self) -> Result<()> {
        let root = &self.prepared.root.clone();
        let path = root.join("engine.json");
        let settings = std::fs::read_to_string(&path)?.replace(
            "\"tcp/127.0.0.1:7447\"",
            "\"tcp/127.0.0.1:7447\",\"tcp/127.0.0.1:7448\"",
        );
        std::fs::write(path, settings)?;
        let prepared = reiny_launch::DeploymentPlan::load(root, false)?.prepare()?;
        let before = self.client.status()?;
        self.client.apply(&prepared)?;
        let after = self.client.wait_ready(DEADLINE)?;
        for (name, host) in &after.component_hosts {
            anyhow::ensure!(
                host.generation != before.component_hosts[name].generation,
                "host {name} was not replaced"
            );
        }
        Ok(())
    }

    /// How many host processes have connected.
    pub(super) fn connections(&mut self) -> usize {
        self.events()
            .filter(|event| event.kind == EventKind::Connected)
            .count()
    }

    pub(super) fn phase(&self, phase: DeploymentPhase) -> Result<DeploymentStatus> {
        let deadline = Instant::now() + DEADLINE;
        let mut status = self.client.status()?;
        while status.phase != phase {
            status = self.client.wait_for_revision(
                status.revision,
                deadline
                    .checked_duration_since(Instant::now())
                    .context("phase deadline")?,
            )?;
        }
        Ok(status)
    }

    pub(super) fn event(&mut self, host: &str, kind: EventKind) -> Result<()> {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let event = self
                .incoming
                .recv_timeout(
                    deadline
                        .checked_duration_since(Instant::now())
                        .context("event deadline")?,
                )
                .context("peer event stream closed or timed out")?;
            let matched = event.host == host && event.kind == kind;
            self.received.push(event);
            if matched {
                return Ok(());
            }
        }
    }

    pub(super) fn send(&self, host: &str, command: &str) -> Result<()> {
        self.sockets
            .lock()
            .map_err(|_| anyhow::anyhow!("fixture sockets poisoned"))?
            .get_mut(host)
            .context("peer not connected")?
            .write_all(command.as_bytes())?;
        Ok(())
    }

    /// A directory in the place of the state file makes every write of it fail.
    pub(super) fn state_cannot_be_written(&self) -> Result<()> {
        // The owner answers before a slow disk has its record, and a write that is still on
        // its way would take the place of the directory.
        let deadline = std::time::Instant::now() + DEADLINE;
        while reiny_launch::last_status(&self.prepared.root)?
            .context("no record")?
            .revision
            != self.client.status()?.revision
        {
            anyhow::ensure!(
                std::time::Instant::now() < deadline,
                "the record never caught up"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        let state = self.prepared.root.join(".reiny/state.json");
        std::fs::remove_file(&state)?;
        Ok(std::fs::create_dir(state)?)
    }

    pub(super) fn stop(&mut self) -> Result<DeploymentStatus> {
        let status = self.client.stop()?;
        if let Some(owner) = self.lifetime.owner.take() {
            owner
                .join()
                .map_err(|_| anyhow::anyhow!("owner panicked"))??;
        }
        self.lifetime.finish_listener()?;
        Ok(status)
    }

    pub(super) fn events(&mut self) -> impl Iterator<Item = &Event> {
        self.received.extend(self.incoming.try_iter());
        self.received.iter()
    }
}

impl Lifetime {
    fn finish_listener(&mut self) -> Result<()> {
        self.listener_stop.store(true, Ordering::Release);
        if let Some(listener) = self.listener.take() {
            // Wake an accept that never got its expected peer after startup failure.
            match TcpStream::connect(self.address) {
                Ok(stream) => drop(stream),
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => {}
                Err(error) => return Err(error.into()),
            }
            listener
                .join()
                .map_err(|_| anyhow::anyhow!("event listener panicked"))??;
        }
        Ok(())
    }
}

impl Drop for Lifetime {
    fn drop(&mut self) {
        self.owner_stop.store(true, Ordering::Release);
        if let Some(owner) = self.owner.take() {
            match owner.join() {
                Ok(Ok(())) => {}
                result => eprintln!("owner teardown: {result:?}"),
            }
        }
        if let Err(error) = self.finish_listener() {
            eprintln!("listener teardown: {error:#}");
        }
    }
}

#[path = "support/collector.rs"]
mod collector;
#[path = "support/fixture.rs"]
mod fixture;
