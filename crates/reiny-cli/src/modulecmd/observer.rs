use super::{BTreeMap, Context, Duration, KEY_ROOT, PreparedDeployment, Result, RwLock, Wait};
use super::{ZenohOptions, zenoh};
use reiny_engine_zenoh::zenoh::query::ConsolidationMode;

pub(super) mod bounded;

/// The provider each namespace was opened for, with its session.
type Sessions = BTreeMap<String, (String, zenoh::Session)>;

/// The bus as it is: every call takes as long as zenoh takes. The owner uses it through
/// [`bounded::Bounded`] only.
pub(super) struct BusObserver {
    domain: String,
    sessions: RwLock<Sessions>,
}

impl BusObserver {
    pub(super) fn new(domain: String) -> Self {
        Self {
            domain,
            sessions: RwLock::new(BTreeMap::new()),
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
        // Closing a session may wait for the bus. Without a thread it is closed here.
        if let Err(error) = std::thread::Builder::new().spawn(move || drop(unused)) {
            tracing::warn!(%error, "closed the unused bus sessions in place");
        }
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

    fn request_stop(&self, namespace: &str) -> Result<()> {
        let key = format!("{KEY_ROOT}/{}/{namespace}/@stop", self.domain);
        let replies = self
            .session(namespace)?
            .get(&key)
            .payload(Vec::<u8>::new())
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Instant;

    use anyhow::ensure;
    use reiny_launch::ModuleObserver;

    use super::bounded::{Bounded, Bus, LIMITS};
    use super::*;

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

    /// A session per module, with the configuration of its provider, kept while that is
    /// unchanged.
    #[test]
    fn opening_keeps_the_session_of_an_unchanged_provider() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let root = directory.path();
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
        let mut prepared = reiny_launch::DeploymentPlan::load(root, false)?.prepare()?;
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
