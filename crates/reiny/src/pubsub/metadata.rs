//! Presence and schema metadata shared by streams, services and readiness watches.

use std::marker::PhantomData;

use tokio::sync::mpsc;

use crate::deferred_log;
use crate::engine::{self, Engine, Guard, Key, RawQuery, SCHEMA_CHUNK};
use crate::shutdown::Shutdown;
use crate::{Descriptor, Result};

/// Schema fingerprint in attachment form (eight bytes, little-endian).
pub(crate) fn fingerprint(schema: Option<u64>) -> Option<Vec<u8>> {
    schema.map(|value| value.to_le_bytes().to_vec())
}

/// Read a schema fingerprint, rejecting missing or malformed attachments.
pub(crate) fn attachment_fingerprint(attachment: Option<&[u8]>) -> Option<u64> {
    let raw = <[u8; 8]>::try_from(attachment?).ok()?;
    Some(u64::from_le_bytes(raw))
}

/// Serve the descriptor beside its endpoint at `<key>/@schema/<message>`.
/// `@schema` is a verbatim chunk, invisible to ordinary wildcard data subscriptions.
pub(crate) fn declare_schema(
    engine: &dyn Engine,
    key: &Key,
    descriptor: Descriptor,
) -> Result<Guard> {
    let reply_key = key.with_chunk(format!("{SCHEMA_CHUNK}/{}", descriptor.message));
    let callback_key = reply_key.clone();
    engine.respond(
        &reply_key,
        Box::new(move |query: Box<dyn RawQuery>| {
            if let Err(e) = query.reply(&callback_key, descriptor.file_set.to_vec(), None) {
                let key = callback_key.clone();
                deferred_log::write(move || {
                    tracing::warn!(key = %key, error = %e, "schema reply failed");
                });
            }
        }),
    )
}

/// One descriptor announced at `@schema`, as collected by [`crate::ModuleContext::schemas`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RawDescriptor {
    /// The announcing launch's id (a publisher, subscriber or server of the type).
    pub source: String,
    /// The announcing endpoint's declared port name.
    pub source_port: String,
    /// The fully qualified message name (e.g. `hs.RobotState`).
    pub message: String,
    /// The encoded `FileDescriptorSet` holding `message` and its imports, verbatim.
    pub file_set: Vec<u8>,
}

/// A publisher joining or leaving.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PresenceEvent {
    /// This named endpoint appeared (existing endpoints arrive first).
    Joined(crate::bindings::EndpointAddress),
    /// The publisher was dropped, or the whole process went away.
    Left(crate::bindings::EndpointAddress),
}

/// The event stream [`crate::ModuleContext::watch_publishers`] returns.
pub struct Presence<T> {
    raw: RawPresence,
    _marker: PhantomData<T>,
}

impl<T> Presence<T> {
    pub(crate) fn new(engine: &dyn Engine, shutdown: Shutdown, key: &Key) -> Result<Self> {
        Ok(Self {
            raw: RawPresence::many(engine, shutdown, std::slice::from_ref(key))?,
            _marker: PhantomData,
        })
    }

    /// Wait for the next event. `None` on shutdown or once the channel ends.
    pub async fn recv(&mut self) -> Option<PresenceEvent> {
        loop {
            let event = self.raw.recv().await?;
            let (joined, key) = match event {
                engine::Presence::Joined(key) => (true, key),
                engine::Presence::Left(key) => (false, key),
            };
            let Some(port) = key.port().map(str::to_owned) else {
                continue;
            };
            let Some(namespace) = key.source else {
                continue;
            };
            let address = crate::bindings::EndpointAddress { namespace, port };
            return Some(if joined {
                PresenceEvent::Joined(address)
            } else {
                PresenceEvent::Left(address)
            });
        }
    }
}

/// Join / leave events carrying the whole key, as returned by [`crate::ModuleContext::watch_keys`].
pub struct RawPresence {
    rx: mpsc::UnboundedReceiver<engine::Presence>,
    /// The watch handle (merely held).
    _guard: Guard,
    shutdown: Shutdown,
}

impl RawPresence {
    pub(crate) fn many(engine: &dyn Engine, shutdown: Shutdown, keys: &[Key]) -> Result<Self> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut guards = Vec::new();
        for key in keys {
            let tx = tx.clone();
            guards.push(engine.watch_alive(
                key,
                Box::new(move |event| {
                    let _ = tx.send(event);
                }),
            )?);
        }
        Ok(Self {
            rx,
            _guard: Box::new(guards),
            shutdown,
        })
    }

    /// Wait for the next event. `None` on shutdown or once the channel ends. Cancel-safe.
    pub async fn recv(&mut self) -> Option<engine::Presence> {
        tokio::select! {
            biased;
            () = self.shutdown.wait() => None,
            event = self.rx.recv() => event,
        }
    }
}
