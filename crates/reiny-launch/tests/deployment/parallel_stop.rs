//! A module that does not answer its stop request must not delay the others'.

use super::*;

/// The fixture observer, except that one module never answers.
struct OneHangs {
    inner: Arc<Observer>,
    hung: String,
    asked: Mutex<BTreeMap<String, Instant>>,
}

impl ModuleObserver for OneHangs {
    fn configure(&self, prepared: &PreparedDeployment) -> Result<()> {
        self.inner.configure(prepared)
    }

    fn ready(&self, namespace: &str) -> Result<bool> {
        self.inner.ready(namespace)
    }

    fn request_stop(&self, namespace: &str) -> Result<()> {
        self.asked
            .lock()
            .map_err(|error| anyhow::anyhow!("{error}"))?
            .insert(namespace.to_owned(), Instant::now());
        if self.hung == namespace {
            // As long as the CLI's observer waits for an acknowledgement.
            std::thread::sleep(Duration::from_secs(2));
            anyhow::bail!("managed module did not acknowledge stop");
        }
        self.inner.request_stop(namespace)
    }
}

#[test]
fn a_module_that_does_not_answer_stop_does_not_delay_the_others() -> Result<()> {
    let mut harness = Harness::new()?;
    let prepared = harness.prepared(3)?;
    let names: Vec<_> = prepared
        .nodes
        .iter()
        .map(|node| node.namespace.clone())
        .collect();
    let observer = Arc::new(OneHangs {
        inner: Arc::clone(&harness.observer),
        // The first by name, so that a sequential owner asks it first.
        hung: names[0].clone(),
        asked: Mutex::default(),
    });
    let root = prepared.root.clone();
    let shared = Arc::clone(&observer);
    let stop = Arc::clone(&harness.stop);
    let (send, receive) = mpsc::sync_channel(1);
    harness.owner = Some(std::thread::spawn(move || {
        serve(prepared, shared.as_ref(), &stop, &|| {
            send.send(()).context("bootstrap receiver disappeared")
        })
    }));
    receive.recv_timeout(DEADLINE).context("owner bootstrap")?;
    let client = DeploymentClient::find(&root)?.context("owner not found")?;
    client.wait_ready(DEADLINE)?;

    let started = Instant::now();
    let stopped = client.stop()?;

    assert!(stopped.modules.values().all(|module| module.pid.is_none()));
    let asked = observer
        .asked
        .lock()
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    for name in &names[1..] {
        let delay = asked
            .get(name)
            .context("module was not asked to stop")?
            .duration_since(started);
        assert!(
            delay < Duration::from_secs(1),
            "{name} was asked {delay:?} after `stop`"
        );
    }
    Ok(())
}
