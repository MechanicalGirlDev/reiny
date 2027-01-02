//! Volatile ROS streams outside the declared-port set. These handles never register a port
//! with the managed context, so their lifetime and failures are independent of readiness.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use reiny::engine::{Guard, Key, Presence, RawPublisher, SUB_CHUNK, Sample as WireSample};
use reiny_core::{CongestionControl, Qos, bindings::EndpointContract};

use super::message::MessageType;
use super::module::Module;
use super::names::{self, Direction};
use super::ports::{Sample, Samples, describe, gid, now};
use super::sys::rmw_qos_profile_t;
use super::waiting::lock;

/// Include the first slash: there is no overlap with manifest port names, even for `/scan`.
fn open_port(topic: &str) -> String {
    topic.replace('/', ".")
}

pub(super) fn ros_name(port: &str) -> Option<String> {
    let name = port.replace('.', "/");
    (port.starts_with('.') && names::is_full_name(&name)).then_some(name)
}

pub(super) fn qos(asked: &rmw_qos_profile_t, way: Direction) -> Result<rmw_qos_profile_t, String> {
    super::qos::resolve(asked, &EndpointContract::default(), way)
}

pub(super) struct Writer {
    raw: Box<dyn RawPublisher>,
    _alive: Guard,
    _schema: Guard,
}

impl Writer {
    pub(super) fn new(module: &Module, topic: &str, ty: &MessageType) -> anyhow::Result<Self> {
        let key = output(module, topic, ty);
        let raw = module.engine.publisher(
            &key,
            &Qos {
                congestion_control: CongestionControl::Drop,
                ..Qos::DEFAULT
            },
        )?;
        let schema = describe(module.engine.as_ref(), &key, ty)?;
        let alive = module.engine.declare_alive(&key)?;
        Ok(Self {
            raw,
            _alive: alive,
            _schema: schema,
        })
    }

    pub(super) fn send(&self, payload: Vec<u8>, ty: &MessageType) -> anyhow::Result<()> {
        self.raw
            .put(payload, Some(ty.fingerprint.to_le_bytes().to_vec()))
    }
}

fn output(module: &Module, topic: &str, ty: &MessageType) -> Key {
    Key::output(
        module.context.domain(),
        &module.bindings.endpoint_namespace,
        &open_port(topic),
        &ty.name,
    )
}

pub(super) struct Reader {
    _handles: Vec<Guard>,
    present: Arc<Mutex<HashSet<Key>>>,
}

impl Reader {
    pub(super) fn new(
        module: &'static Module,
        topic: &str,
        ty: &MessageType,
        queue: &Arc<Samples>,
        ignore_local: bool,
    ) -> anyhow::Result<Self> {
        let mut pattern = output(module, topic, ty);
        pattern.source = None;
        let mut patterns = vec![pattern.clone()];
        // This compatibility is one-way. Declared inputs still read only their resolved keys.
        if let Some(port) = topic
            .strip_prefix('/')
            .filter(|port| reiny_core::bindings::is_manifest_name(port))
        {
            patterns.push(Key::output(
                module.context.domain(),
                &module.bindings.endpoint_namespace,
                port,
                &ty.name,
            ));
            if let Some(declared) = patterns.last_mut() {
                declared.source = None;
            }
        }
        let mut handles = Vec::new();
        let present = Arc::new(Mutex::new(HashSet::new()));
        let own = ignore_local.then_some(module.bindings.endpoint_namespace.as_str());
        for key in patterns {
            let queue = Arc::clone(queue);
            let fingerprint = ty.fingerprint.to_le_bytes();
            handles.push(module.engine.subscribe(
                &key,
                Box::new(move |sample| receive(sample, &queue, fingerprint, own)),
            )?);
            let publishers = Arc::clone(&present);
            handles.push(module.engine.watch_alive(
                &key,
                Box::new(move |event| match event {
                    Presence::Joined(key) if key.source.as_deref() != own => {
                        lock(&publishers).insert(key);
                    }
                    Presence::Left(key) => {
                        lock(&publishers).remove(&key);
                    }
                    Presence::Joined(_) => {}
                }),
            )?);
        }
        let key = Key::input(
            module.context.domain(),
            &module.bindings.endpoint_namespace,
            &open_port(topic),
            &ty.name,
        )
        .with_chunk(SUB_CHUNK);
        handles.push(module.engine.declare_alive(&key)?);
        Ok(Self {
            _handles: handles,
            present,
        })
    }

    pub(super) fn matched(&self) -> usize {
        lock(&self.present).len()
    }
}

fn receive(sample: WireSample, queue: &Samples, fingerprint: [u8; 8], ignore: Option<&str>) {
    let (Some(source), Some(port)) = (sample.key.source.as_deref(), sample.key.port()) else {
        return;
    };
    if Some(source) == ignore || sample.attachment.as_deref() != Some(fingerprint.as_slice()) {
        return;
    }
    queue.push(Arc::new(Sample {
        gid: gid(source, port),
        payload: sample.payload,
        sent: sample.timestamp,
        received: now(),
    }));
}

pub(super) fn publisher_gid(module: &Module, topic: &str) -> [u8; 16] {
    gid(
        &module.bindings.endpoint_namespace,
        &format!("{}/publishers", open_port(topic)),
    )
}
