use super::{BTreeMap, Context, Duration, KEY_ROOT, PreparedDeployment, Result, RwLock, Wait};
use super::{ZenohOptions, zenoh};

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

    fn open(&self, prepared: &PreparedDeployment) -> Result<Sessions> {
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
