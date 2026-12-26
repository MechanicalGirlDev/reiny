use super::{BTreeMap, Context, Duration, KEY_ROOT, PreparedDeployment, Result, RwLock, Wait};
use super::{ZenohOptions, zenoh};
use reiny_engine_zenoh::zenoh::query::ConsolidationMode;
use std::sync::mpsc::{Sender, channel};
use std::sync::{Mutex, OnceLock, PoisonError};

pub(super) mod bounded;

/// The provider each namespace was opened for, with its session.
type Sessions = BTreeMap<String, (String, zenoh::Session)>;

/// The bus as it is: every call takes as long as zenoh takes. The owner uses it through
/// [`bounded::Bounded`] only.
pub(super) struct BusObserver {
    domain: String,
    sessions: RwLock<Sessions>,
    closer: Closer<Sessions>,
    /// The `owner_generation` of this owner; `None` while it cannot be read.
    owner: OnceLock<String>,
}

impl BusObserver {
    pub(super) fn new(domain: String) -> Self {
        Self {
            domain,
            sessions: RwLock::new(BTreeMap::new()),
            closer: Closer(Mutex::new(None)),
            owner: OnceLock::new(),
        }
    }

    fn sessions(&self) -> Result<Sessions> {
        Ok(self
            .sessions
            .read()
            .map_err(|_| anyhow::anyhow!("observer registry poisoned"))?
            .clone())
    }

    fn session(&self, namespace: &str) -> Result<zenoh::Session> {
        self.sessions
            .read()
            .map_err(|_| anyhow::anyhow!("observer registry poisoned"))?
            .get(namespace)
            .map(|(_, session)| session.clone())
            .with_context(|| format!("unknown managed namespace {namespace}"))
    }
}

impl bounded::Bus for BusObserver {
    type Plan = Sessions;

    fn open(&self, prepared: &PreparedDeployment, opened: &dyn Fn()) -> Result<Sessions> {
        anyhow::ensure!(prepared.domain == self.domain, "deployment domain changed");
        // The owner has recorded its state before it asks for its sessions, and its generation
        // does not change. No lock is held over the read: a disk that hangs must not keep
        // `stamp`, and with it a stop request, waiting.
        if self.owner.get().is_none()
            && let Ok(Some(status)) = reiny_launch::last_status(&prepared.root)
        {
            let _ = self.owner.set(status.owner_generation);
        }
        let previous = self.sessions()?;
        let mut sessions = BTreeMap::new();
        for node in &prepared.nodes {
            let signature = serde_json::to_string(&node.provider)?;
            if let Some((existing, session)) = previous.get(&node.namespace)
                && existing == &signature
            {
                sessions.insert(node.namespace.clone(), (signature, session.clone()));
                continue;
            }
            let mut options = ZenohOptions::default();
            options.use_zenoh_file(node.provider.zenoh_config.clone());
            if !node.provider.connect.is_empty() {
                options.override_zenoh(
                    "connect/endpoints",
                    serde_json::to_string(&node.provider.connect)?,
                );
            }
            let session = zenoh::open(options.zenoh_config()?)
                .wait()
                .map_err(anyhow::Error::msg)?;
            sessions.insert(node.namespace.clone(), (signature, session));
            opened();
        }
        Ok(sessions)
    }

    fn install(&self, sessions: Sessions) -> Result<()> {
        let unused = std::mem::replace(
            &mut *self
                .sessions
                .write()
                .map_err(|_| anyhow::anyhow!("observer registry poisoned"))?,
            sessions,
        );
        // Closing a session may wait for the bus.
        self.closer.drop_aside(unused);
        Ok(())
    }

    fn ready(&self, namespace: &str) -> Result<bool> {
        let key = format!("{KEY_ROOT}/{}/{namespace}/@ready", self.domain);
        let replies = self
            .session(namespace)?
            .liveliness()
            .get(&key)
            .timeout(Duration::from_millis(200))
            .wait()
            .map_err(anyhow::Error::msg)?;
        Ok(replies.iter().any(|reply| {
            reply
                .result()
                .is_ok_and(|sample| sample.key_expr().as_str() == key)
        }))
    }

    /// `<owner>:<nanoseconds>` on the monotonic clock, as the owner tells each process when it
    /// started it.
    #[cfg(unix)]
    fn stamp(&self) -> Vec<u8> {
        let mut now = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: the clock is written into one live `timespec`.
        let read = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut now) } == 0;
        let owner = self.owner.get();
        let seconds = u64::try_from(now.tv_sec).ok();
        let nanos = u64::try_from(now.tv_nsec).ok();
        match (read, owner, seconds, nanos) {
            (true, Some(owner), Some(seconds), Some(nanos)) => seconds
                .checked_mul(1_000_000_000)
                .and_then(|time| time.checked_add(nanos))
                .map_or_else(Vec::new, |time| format!("{owner}:{time}").into_bytes()),
            _ => Vec::new(),
        }
    }

    fn request_stop(&self, namespace: &str, stamp: Vec<u8>) -> Result<()> {
        let key = format!("{KEY_ROOT}/{}/{namespace}/@stop", self.domain);
        let replies = self
            .session(namespace)?
            .get(&key)
            .payload(stamp)
            // The default holds an answer back until every holder of the key is done.
            .consolidation(ConsolidationMode::None)
            .timeout(Duration::from_secs(2))
            .wait()
            .map_err(anyhow::Error::msg)?;
        let reply = replies
            .recv()
            .map_err(anyhow::Error::msg)
            .context("managed module did not acknowledge stop")?;
        reply
            .result()
            .map_err(|error| anyhow::anyhow!("managed stop rejected: {error:?}"))?;
        Ok(())
    }
}

/// Drops on one thread what may hang in being dropped. A later value waits for an earlier
/// one, so that no number of hanging ones adds a thread.
struct Closer<T>(Mutex<Option<Sender<T>>>);

impl<T: Send + 'static> Closer<T> {
    /// Without a thread, `value` is dropped here.
    fn drop_aside(&self, value: T) {
        let mut queue = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if queue.is_none() {
            let (sender, values) = channel::<T>();
            match std::thread::Builder::new()
                .name("reiny-close".into())
                .spawn(move || values.into_iter().for_each(drop))
            {
                Ok(_) => *queue = Some(sender),
                Err(error) => {
                    tracing::warn!(%error, "closed the unused bus sessions in place");
                    return;
                }
            }
        }
        if let Some(queue) = queue.as_ref() {
            // The thread ends only with this sender.
            drop(queue.send(value));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Instant;

    use anyhow::ensure;
    use reiny_launch::ModuleObserver;

    use super::bounded::{Bounded, Bus, LIMITS};
    use super::*;

    /// Says that it is being dropped, and then hangs until `release` is gone.
    struct Hangs(
        std::sync::mpsc::Sender<()>,
        Arc<std::sync::Mutex<std::sync::mpsc::Receiver<()>>>,
    );

    impl Drop for Hangs {
        fn drop(&mut self) {
            let _ = self.0.send(());
            drop(self.1.lock().map(|release| release.recv()));
        }
    }

    #[test]
    fn hanging_drops_share_one_thread() -> Result<()> {
        let closer = Closer(std::sync::Mutex::new(None));
        let (begun, begins) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let released = Arc::new(std::sync::Mutex::new(released));
        for _ in 0..3 {
            closer.drop_aside(Hangs(begun.clone(), Arc::clone(&released)));
        }
        begins.recv_timeout(Duration::from_secs(10))?;
        ensure!(
            begins.recv_timeout(Duration::from_millis(200)).is_err(),
            "a second drop began beside the hanging one"
        );
        drop(release);
        for _ in 0..2 {
            begins.recv_timeout(Duration::from_secs(10))?;
        }
        Ok(())
    }

    fn failed<E: std::fmt::Display>(error: E) -> anyhow::Error {
        anyhow::anyhow!("{error}")
    }

    /// A session that reaches nothing but itself.
    fn alone() -> Result<zenoh::Session> {
        let mut config = zenoh::Config::default();
        config
            .insert_json5("scouting/multicast/enabled", "false")
            .map_err(failed)?;
        config
            .insert_json5("listen/endpoints", "[]")
            .map_err(failed)?;
        zenoh::open(config).wait().map_err(failed)
    }

    fn observing(session: &zenoh::Session) -> Result<BusObserver> {
        let bus = BusObserver::new("test".into());
        bus.install(BTreeMap::from([(
            "node".into(),
            (String::new(), session.clone()),
        )]))?;
        Ok(bus)
    }

    /// `true` only while the module holds its readiness token.
    #[test]
    fn ready_is_the_readiness_token_of_the_module() -> Result<()> {
        let session = alone()?;
        let bus = observing(&session)?;
        ensure!(!bus.ready("node")?, "no token yet");
        let token = session
            .liveliness()
            .declare_token(format!("{KEY_ROOT}/test/node/@ready"))
            .wait()
            .map_err(failed)?;
        ensure!(bus.ready("node")?, "the token");
        token.undeclare().wait().map_err(failed)?;
        ensure!(!bus.ready("node")?, "the token is gone");
        ensure!(bus.ready("other").is_err(), "an unknown module");
        Ok(())
    }

    /// A plan of one module below `root`, whose sessions reach nothing but themselves.
    fn one_node(root: &std::path::Path) -> Result<PreparedDeployment> {
        std::fs::create_dir_all(root.join("bin"))?;
        std::fs::create_dir(root.join("node"))?;
        std::fs::write(root.join("bin/idle"), "#!/bin/sh\n")?;
        std::fs::write(
            root.join("alone.json5"),
            "{ scouting: { multicast: { enabled: false } }, listen: { endpoints: [] } }",
        )?;
        std::fs::write(
            root.join("node/main.yaml"),
            "version: 3\nin: {}\nout: {}\nrun:\n  provider: process\n  bin: idle\n",
        )?;
        std::fs::write(
            root.join("main.yaml"),
            "version: 3\ndeployment: test-open\nproviders:\n  process:\n    type: process\n    \
             bin_dir: bin\n    zenoh_config: alone.json5\nin: {}\nout: {}\nmodules:\n  node:\n    \
             source: node\n    in: {}\n    out: {}\n",
        )?;
        reiny_launch::DeploymentPlan::load(root, false)?.prepare()
    }

    /// A read of the state that hangs holds the thread that opens, and no stop request.
    #[cfg(unix)]
    #[test]
    fn a_state_that_hangs_in_being_read_holds_no_stop_request() -> Result<()> {
        use std::os::unix::fs::OpenOptionsExt;

        let directory = tempfile::tempdir()?;
        let root = directory.path();
        let prepared = one_node(root)?;
        let namespace = prepared.nodes[0].namespace.clone();
        let state = root.join(".reiny/state.json");
        std::fs::create_dir_all(root.join(".reiny"))?;
        let hang = || -> Result<()> {
            let made = std::process::Command::new("mkfifo").arg(&state).status()?;
            ensure!(made.success(), "no pipe");
            Ok(())
        };
        let observer = Arc::new(Bounded::new(
            BusObserver::new(prepared.domain.clone()),
            LIMITS,
            Arc::default(),
        ));
        // Nothing on record yet, so the next `configure` reads again.
        observer.configure(&prepared)?;
        hang()?;
        let again = {
            let (observer, prepared) = (Arc::clone(&observer), prepared.clone());
            std::thread::spawn(move || observer.configure(&prepared))
        };
        // Opens only once the other end is being read.
        let deadline = Instant::now() + Duration::from_secs(10);
        let writer = loop {
            let opened = std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&state);
            match opened {
                Ok(writer) => break writer,
                Err(error) => ensure!(Instant::now() < deadline, "never read: {error}"),
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        let (done, asked) = std::sync::mpsc::channel();
        {
            let (observer, namespace) = (Arc::clone(&observer), namespace.clone());
            std::thread::spawn(move || done.send(observer.request_stop(&namespace).is_ok()));
        }
        // Nothing answers it, so it fails; what counts is that it comes back.
        let came_back = asked.recv_timeout(Duration::from_secs(10));
        drop(writer);
        again
            .join()
            .map_err(|_| anyhow::anyhow!("configure panicked"))??;
        ensure!(came_back.is_ok(), "the stop request hangs with the read");

        // Known once: not read again.
        std::fs::remove_file(&state)?;
        let record = serde_json::json!({
            "version": 3, "root": root, "deployment": "test-open", "domain": prepared.domain,
            "owner_generation": "first", "owner_pid": 1, "owner_alive": true, "revision": 1,
            "phase": "ready", "modules": {}, "resources": {},
        });
        std::fs::write(&state, record.to_string())?;
        let bus = Arc::new(BusObserver::new(prepared.domain.clone()));
        bus.install(bus.open(&prepared, &|| ())?)?;
        ensure!(bus.stamp().starts_with(b"first:"), "no owner in the stamp");
        std::fs::remove_file(&state)?;
        hang()?;
        let (done, opened) = std::sync::mpsc::channel();
        {
            let (bus, prepared) = (Arc::clone(&bus), prepared.clone());
            std::thread::spawn(move || done.send(bus.open(&prepared, &|| ()).is_ok()));
        }
        ensure!(
            opened.recv_timeout(Duration::from_secs(10)) == Ok(true),
            "read again"
        );
        ensure!(bus.stamp().starts_with(b"first:"), "the owner is forgotten");
        Ok(())
    }

    /// A session per module, with the configuration of its provider, kept while that is
    /// unchanged.
    #[test]
    fn opening_keeps_the_session_of_an_unchanged_provider() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let root = directory.path();
        let mut prepared = one_node(root)?;
        let namespace = prepared.nodes[0].namespace.clone();
        let bus = BusObserver::new(prepared.domain.clone());
        let id = |bus: &BusObserver| Ok::<_, anyhow::Error>(bus.session(&namespace)?.zid());

        bus.install(bus.open(&prepared, &|| ())?)?;
        let first = id(&bus)?;
        bus.install(bus.open(&prepared, &|| ())?)?;
        ensure!(id(&bus)? == first, "opened again for nothing");
        ensure!(
            BusObserver::new("other".into())
                .open(&prepared, &|| ())
                .is_err(),
            "another domain"
        );
        prepared.nodes[0].provider.zenoh_config = Some(root.join("absent.json5"));
        ensure!(
            bus.open(&prepared, &|| ()).is_err(),
            "the changed configuration"
        );
        Ok(())
    }

    /// The whole way the owner asks, over a real session: `Ok` only when a module has
    /// answered, and at once, also while an earlier request on the session gets none.
    #[test]
    fn a_stop_request_is_ok_only_when_the_module_answered() -> Result<()> {
        let session = alone()?;
        // What a module would be: the queries arrive here and are answered by hand.
        let module = session
            .declare_queryable(format!("{KEY_ROOT}/test/node/@stop"))
            .wait()
            .map_err(failed)?;
        let observer = Arc::new(Bounded::new(observing(&session)?, LIMITS, Arc::default()));
        let ask = || {
            let observer = Arc::clone(&observer);
            std::thread::spawn(move || observer.request_stop("node"))
        };
        let joined = |asked: std::thread::JoinHandle<Result<()>>| {
            asked
                .join()
                .map_err(|_| anyhow::anyhow!("the request panicked"))
        };

        ensure!(observer.request_stop("other").is_err(), "an unknown module");

        let unanswered = ask();
        let held = module.recv().map_err(failed)?;
        let start = Instant::now();
        let answered = ask();
        let query = module.recv().map_err(failed)?;
        query
            .reply(query.key_expr().clone(), Vec::<u8>::new())
            .wait()
            .map_err(failed)?;
        joined(answered)??;
        ensure!(
            start.elapsed() < Duration::from_millis(500),
            "the answer waited"
        );
        ensure!(!unanswered.is_finished(), "the earlier request ended first");
        ensure!(joined(unanswered)?.is_err(), "a time limit");
        drop(held);

        let refused = ask();
        let query = module.recv().map_err(failed)?;
        query.reply_err("busy").wait().map_err(failed)?;
        drop(query);
        ensure!(joined(refused)?.is_err(), "a refusal");

        let dropped = ask();
        drop(module.recv().map_err(failed)?);
        ensure!(joined(dropped)?.is_err(), "a query that was dropped");

        drop(module);
        ensure!(observer.request_stop("node").is_err(), "nobody to answer");
        Ok(())
    }
}
