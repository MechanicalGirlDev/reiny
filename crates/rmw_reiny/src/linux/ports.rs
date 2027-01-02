//! The reiny ports behind the topics of the node. Each is opened by the first endpoint that needs
//! it and stays open until the process ends: a node that creates a subscription again must not
//! withdraw its readiness. Several endpoints on one topic share its port.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use reiny::bindings::{EndpointContract, PortKind, Replay};
use reiny::engine::{Engine, Guard, Key, Presence, SCHEMA_CHUNK, SERVICE_CHUNK};
use reiny::{DeclaredPublisher, RawEnvelope};

use super::calls::{ServerPort, TypedClient};
use super::message::MessageType;
use super::module::Module;
use super::names;
use super::waiting::{Queue, lock};

/// Names a port, here and in every other process. reiny carries no identity below that, so all
/// publishers of one topic in a leaf have the same.
pub(crate) type Gid = [u8; 16];

pub(crate) struct Sample {
    pub(crate) payload: Vec<u8>,
    pub(crate) gid: Gid,
    /// The send time that reiny carries (Unix ns), if the engine has one.
    pub(crate) sent: Option<u64>,
    /// When it arrived (Unix ns).
    pub(crate) received: u64,
}

/// What one subscription has not taken yet.
pub(crate) type Samples = Queue<Arc<Sample>>;

#[derive(Default)]
pub(crate) struct Ports {
    outputs: Mutex<BTreeMap<String, Arc<Output>>>,
    inputs: Mutex<BTreeMap<String, Arc<Input>>>,
    pub(crate) servers: Mutex<BTreeMap<String, Arc<ServerPort>>>,
    pub(crate) clients: Mutex<BTreeMap<String, TypedClient>>,
    announced: AtomicBool,
    /// The ports behind the inputs of this leaf that somebody publishes on or serves now.
    alive: Mutex<BTreeSet<Gid>>,
    watches: Mutex<Vec<Guard>>,
}

/// The type that a port was opened with. A later endpoint on it needs the same.
struct Opened {
    fingerprint: u64,
    /// Answers `@schema`, which the SDK leaves to those who know the descriptor.
    _schema: Guard,
}

pub(crate) struct Output {
    opened: Opened,
    pub(crate) publisher: DeclaredPublisher,
    /// What its publishers tell the node, which is not the gid that readers see. rclcpp drops a
    /// message with the gid of a publisher in its process, as delivered inside already; but what
    /// comes over the bus never was: a leaf does not read a topic that it publishes on.
    pub(crate) gid: Gid,
}

pub(crate) struct Input {
    opened: Opened,
    readers: Arc<Readers>,
    /// Follows the publishers of an input with `replay: last`.
    _presence: Vec<Guard>,
}

impl Module {
    /// Follow the presence of everything that the inputs of this leaf read or call.
    pub(crate) fn watch_sources(&'static self) -> anyhow::Result<()> {
        for input in self.bindings.inputs.values() {
            for source in &input.sources {
                let (namespace, port) = (&source.namespace, &source.port);
                let ty = &input.contract.type_name;
                let mut key = Key::output(self.context.domain(), namespace, port, ty);
                if input.contract.kind == PortKind::Rpc {
                    key = key.with_chunk(SERVICE_CHUNK);
                }
                let gid = gid(namespace, port);
                let follow = move |event| {
                    let mut alive = lock(&self.ports.alive);
                    match event {
                        Presence::Joined(_) => alive.insert(gid),
                        Presence::Left(_) => alive.remove(&gid),
                    };
                };
                let watch = self.engine.watch_alive(&key, Box::new(follow))?;
                lock(&self.ports.watches).push(watch);
            }
        }
        Ok(())
    }

    /// The port of a declared topic or service, and whether it is an output.
    pub(crate) fn declared(&self, name: &str, service: bool) -> Option<(&str, bool)> {
        let (port, contract, output) = names::declared(Some(self.leaf()), name)?;
        ((contract.kind == PortKind::Rpc) == service).then_some((port, output))
    }

    /// How many of the ports behind the input `port` are present.
    pub(crate) fn count_present(&self, port: &str) -> usize {
        let sources = self.bindings.inputs.get(port).map(|input| &input.sources);
        let alive = lock(&self.ports.alive);
        let gids = sources.into_iter().flatten();
        gids.filter(|source| alive.contains(&gid(&source.namespace, &source.port)))
            .count()
    }

    /// How many publishers the declared `topic` has: of an output those of this process, of an
    /// input the ports it reads that are present.
    pub(crate) fn count_publishers(&self, topic: &str) -> usize {
        let Some((port, output)) = self.declared(topic, false) else {
            return 0;
        };
        if !output {
            return self.count_present(port);
        }
        // The map has one share of it, each publisher another.
        let outputs = lock(&self.ports.outputs);
        outputs
            .get(port)
            .map_or(0, |output| Arc::strong_count(output) - 1)
    }

    /// How many subscriptions the declared `topic` has. Who reads an output is not known: the
    /// presence of an input does not say what it reads, and tools have none. So it is one,
    /// "somebody may listen": a node that saves its work for nobody must not fall silent.
    pub(crate) fn count_subscriptions(&self, topic: &str) -> usize {
        let Some((port, output)) = self.declared(topic, false) else {
            return 0;
        };
        if output {
            return 1;
        }
        let inputs = lock(&self.ports.inputs);
        inputs
            .get(port)
            .map_or(0, |input| lock(&input.readers.0).queues.len())
    }

    /// The output `port` of this leaf, opened with `ty`.
    pub(crate) fn output(
        &'static self,
        port: &str,
        ty: &MessageType,
    ) -> anyhow::Result<Arc<Output>> {
        let namespace = &self.bindings.endpoint_namespace;
        let output = {
            let mut outputs = lock(&self.ports.outputs);
            if let Some(output) = outputs.get(port) {
                output.opened.check(ty)?;
                return Ok(Arc::clone(output));
            }
            let publisher = self.context.raw_output(port, &ty.name, ty.fingerprint)?;
            let key = Key::output(self.context.domain(), namespace, port, &ty.name);
            let output = Arc::new(Output {
                opened: Opened::new(self.engine.as_ref(), &key, ty)?,
                publisher,
                gid: gid(namespace, &format!("{port}/publishers")),
            });
            outputs.insert(port.to_owned(), Arc::clone(&output));
            output
        };
        self.announce_when_complete()?;
        Ok(output)
    }

    /// Read the input `port` of this leaf, opened with `ty`, into `queue`.
    pub(crate) fn read(
        &'static self,
        port: &str,
        contract: &EndpointContract,
        ty: &MessageType,
        queue: &Arc<Samples>,
        ignored: Vec<Gid>,
    ) -> anyhow::Result<Arc<Input>> {
        let input = {
            let mut inputs = lock(&self.ports.inputs);
            if let Some(input) = inputs.get(port) {
                input.opened.check(ty)?;
                input.readers.add(queue, ignored);
                return Ok(Arc::clone(input));
            }
            let keeps = contract.replay == Replay::Last;
            let readers = Arc::new(Readers::new(keeps));
            // The first sample can arrive before the port is opened.
            readers.add(queue, ignored);
            let input = Arc::new(self.open_input(port, ty, readers, keeps)?);
            inputs.insert(port.to_owned(), Arc::clone(&input));
            input
        };
        self.announce_when_complete()?;
        Ok(input)
    }

    fn open_input(
        &'static self,
        port: &str,
        ty: &MessageType,
        readers: Arc<Readers>,
        keeps: bool,
    ) -> anyhow::Result<Input> {
        let receiving = Arc::clone(&readers);
        let refused = AtomicBool::new(false);
        let name = port.to_owned();
        // Runs on the engine's thread: no waiting, no logging there.
        let each = move |envelope: Option<RawEnvelope>| match envelope {
            Some(envelope) => receiving.hand_on(envelope),
            None if refused.swap(true, Ordering::Relaxed) => {}
            None => {
                let port = name.clone();
                self.runtime.spawn(async move {
                    tracing::warn!(port, "dropping samples of another schema on this input");
                });
            }
        };
        let mut subscriber = self
            .context
            .raw_input_each(port, &ty.name, ty.fingerprint, each)?;
        let mut presence = Vec::new();
        if keeps {
            let sources = self.bindings.inputs.get(port).map(|input| &input.sources);
            for source in sources.into_iter().flatten() {
                let readers = Arc::clone(&readers);
                let gone = gid(&source.namespace, &source.port);
                let key = Key::output(
                    self.context.domain(),
                    &source.namespace,
                    &source.port,
                    &ty.name,
                );
                let forget = move |event| {
                    if matches!(event, Presence::Left(_)) {
                        readers.forget(&gone);
                    }
                };
                presence.push(self.engine.watch_alive(&key, Box::new(forget))?);
            }
        }
        // Retained values come only while `recv` is polled. It ends with the module; the
        // subscriber stays, because to drop it is to close the port.
        self.runtime.spawn(async move {
            while subscriber.recv().await.is_some() {}
            std::future::pending::<()>().await;
        });
        let namespace = &self.bindings.endpoint_namespace;
        let key = Key::input(self.context.domain(), namespace, port, &ty.name);
        Ok(Input {
            opened: Opened::new(self.engine.as_ref(), &key, ty)?,
            readers,
            _presence: presence,
        })
    }

    /// Announce readiness once every declared topic and service has been opened.
    pub(crate) fn announce_when_complete(&'static self) -> anyhow::Result<()> {
        let outputs = lock(&self.ports.outputs).len() + lock(&self.ports.servers).len();
        let inputs = lock(&self.ports.inputs).len() + lock(&self.ports.clients).len();
        let complete =
            outputs == self.bindings.outputs.len() && inputs == self.bindings.inputs.len();
        if complete && !self.ports.announced.swap(true, Ordering::SeqCst) {
            self.announce()?;
        }
        Ok(())
    }
}

impl Input {
    pub(crate) fn leave(&self, queue: &Arc<Samples>) {
        lock(&self.readers.0)
            .queues
            .retain(|(other, _)| !Arc::ptr_eq(other, queue));
    }
}

impl Opened {
    fn new(engine: &dyn Engine, key: &Key, ty: &MessageType) -> anyhow::Result<Self> {
        Ok(Self {
            fingerprint: ty.fingerprint,
            _schema: describe(engine, key, ty)?,
        })
    }

    /// The name was checked against the port already, when it was opened.
    fn check(&self, ty: &MessageType) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.fingerprint == ty.fingerprint,
            "this port is open already with another type than {}",
            ty.name
        );
        Ok(())
    }
}

/// Answer `@schema` of the port at `key` for `ty`.
pub(crate) fn describe(engine: &dyn Engine, key: &Key, ty: &MessageType) -> anyhow::Result<Guard> {
    let key = key.with_chunk(format!("{SCHEMA_CHUNK}/{}", ty.name));
    let (reply, descriptor) = (key.clone(), ty.descriptor.clone());
    engine.respond(
        &key,
        Box::new(move |query| {
            // Who asked has gone: nobody is left to tell.
            let _ = query.reply(&reply, descriptor.clone(), None);
        }),
    )
}

/// The subscriptions on one input, and with `replay: last` the latest value of each publisher:
/// the port gets the retained value once, a subscription that is created later needs it too.
struct Readers(Mutex<Reading>);

struct Reading {
    /// Each with the publishers that it does not want to hear.
    queues: Vec<(Arc<Samples>, Vec<Gid>)>,
    latest: Option<BTreeMap<Gid, Arc<Sample>>>,
}

impl Readers {
    fn new(keeps: bool) -> Self {
        Self(Mutex::new(Reading {
            queues: Vec::new(),
            latest: keeps.then(BTreeMap::new),
        }))
    }

    fn add(&self, queue: &Arc<Samples>, ignored: Vec<Gid>) {
        let mut reading = lock(&self.0);
        for sample in reading.latest.iter().flat_map(BTreeMap::values) {
            if !ignored.contains(&sample.gid) {
                queue.push(Arc::clone(sample));
            }
        }
        reading.queues.push((Arc::clone(queue), ignored));
    }

    fn hand_on(&self, envelope: RawEnvelope) {
        let sample = Arc::new(Sample {
            gid: gid(&envelope.source, &envelope.source_port),
            payload: envelope.payload,
            sent: envelope.timestamp,
            received: now(),
        });
        let mut reading = lock(&self.0);
        if let Some(latest) = &mut reading.latest {
            latest.insert(sample.gid, Arc::clone(&sample));
        }
        for (queue, ignored) in &reading.queues {
            if !ignored.contains(&sample.gid) {
                queue.push(Arc::clone(&sample));
            }
        }
    }

    /// The value of a publisher that is gone is not replayed any more.
    fn forget(&self, publisher: &Gid) {
        if let Some(latest) = &mut lock(&self.0).latest {
            latest.remove(publisher);
        }
    }
}

pub(crate) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| u64::try_from(since.as_nanos()).ok())
        .unwrap_or(0)
}

/// FNV-1a of 128 bits over the address of the port, the same in every process.
pub(crate) fn gid(namespace: &str, port: &str) -> Gid {
    let bytes = namespace.bytes().chain([0]).chain(port.bytes());
    bytes
        .fold(
            0x6c62_272e_07bb_0142_62b8_2175_6295_c58d_u128,
            |hash, byte| (hash ^ u128::from(byte)).wrapping_mul(0x0100_0000_0000_0000_0000_013b),
        )
        .to_le_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(source: &str, value: u8) -> RawEnvelope {
        RawEnvelope {
            payload: vec![value],
            source: source.into(),
            source_port: "out".into(),
            schema: None,
            timestamp: Some(7),
        }
    }

    fn values(queue: &Samples) -> Vec<u8> {
        std::iter::from_fn(|| queue.pop())
            .map(|sample| sample.payload[0])
            .collect()
    }

    #[test]
    fn a_later_subscription_gets_the_latest_value_of_each_living_publisher() {
        let readers = Readers::new(true);
        let first = Arc::new(Queue::new(10));
        readers.add(&first, Vec::new());
        for (source, value) in [("a", 1), ("b", 2), ("a", 3), ("c", 4)] {
            readers.hand_on(envelope(source, value));
        }
        readers.forget(&gid("c", "out"));
        let second = Arc::new(Queue::new(10));
        readers.add(&second, Vec::new());
        readers.hand_on(envelope("b", 5));
        assert_eq!(values(&first), [1, 2, 3, 4, 5]);
        let mut late = values(&second);
        late[..2].sort_unstable();
        assert_eq!(late, [2, 3, 5]);
    }

    #[test]
    fn without_replay_a_later_subscription_gets_live_values_only() {
        let readers = Readers::new(false);
        readers.hand_on(envelope("a", 1));
        let queue = Arc::new(Queue::new(10));
        readers.add(&queue, Vec::new());
        readers.hand_on(envelope("a", 2));
        assert_eq!(values(&queue), [2]);
    }

    #[test]
    fn an_ignored_publisher_pushes_nothing_out_of_the_queue() {
        let readers = Readers::new(true);
        readers.hand_on(envelope("own", 1));
        let queue = Arc::new(Queue::new(1));
        readers.add(&queue, vec![gid("own", "out")]);
        readers.hand_on(envelope("other", 2));
        readers.hand_on(envelope("own", 3));
        assert_eq!(values(&queue), [2]);
        assert_eq!(queue.dropped(), 0);
    }

    #[test]
    fn a_gid_names_one_port() {
        assert_eq!(gid("a/b", "c"), gid("a/b", "c"));
        assert_ne!(gid("a/b", "c"), gid("a", "b/c"));
        assert_ne!(gid("a", "bc"), gid("ab", "c"));
    }
}
