//! The grammar of a version 5 leaf: the ports of one implementation and how it is built
//! from a binary or a component.
//!
//! It lives here because `reiny-build` generates typed ports from a leaf and the launcher
//! is to load the same files. It is format-neutral: the caller brings the YAML parser.

use alloc::collections::BTreeMap;
use alloc::collections::btree_map::Entry;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;

use serde::Deserialize;
use serde::de::{self, Deserializer, MapAccess, Visitor};

use super::{
    EndpointContract, PortDelegation, PortKind, QosProfile, ReceiveBuffer, Replay, Retention,
};

/// The leaf version this grammar reads.
const VERSION: u32 = 5;

/// One leaf file, checked as a whole while it is read.
// Public only for `reiny-build` and the launcher, which must not read leaves differently.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RawLeaf")]
pub struct Leaf {
    /// The `impl` key.
    pub implementation: LeafImpl,
    /// The `in` ports; a port with a response is an RPC client.
    pub inputs: BTreeMap<String, EndpointContract>,
    /// The `out` ports; a port with a response is an RPC server.
    pub outputs: BTreeMap<String, EndpointContract>,
}

/// What implements the ports of a [`Leaf`].
// Public for the same reason as `Leaf`.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeafImpl {
    /// A process.
    Bin {
        /// The Cargo binary name.
        bin: String,
        /// Further binaries of the same bundle.
        companions: Vec<String>,
        /// The ports delegated to owned child processes.
        owned_children: BTreeMap<String, PortDelegation>,
    },
    /// A component registered with a host.
    Component {
        /// The registered factory name.
        component: String,
        /// The registration revision the host must offer.
        revision: String,
    },
}

/// Whether `name` may name a port, a binary or a component in a manifest.
// Public so that the launcher and the leaf grammar share one rule.
#[doc(hidden)]
#[must_use]
pub fn is_manifest_name(name: &str) -> bool {
    !name.is_empty()
        && name != "in"
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLeaf {
    version: u32,
    #[serde(rename = "impl")]
    implementation: RawImpl,
    #[serde(default, rename = "in")]
    inputs: Unique<RawPort>,
    #[serde(default, rename = "out")]
    outputs: Unique<RawPort>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawImpl {
    bin: Option<String>,
    component: Option<String>,
    revision: Option<String>,
    companions: Option<Vec<String>>,
    owned_children: Option<Unique<PortDelegation>>,
}

/// A map in which a key written twice is an error instead of the last one winning.
struct Unique<V>(BTreeMap<String, V>);

impl<V> Default for Unique<V> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<'de, V: Deserialize<'de>> Deserialize<'de> for Unique<V> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Entries<V>(PhantomData<V>);

        impl<'de, V: Deserialize<'de>> Visitor<'de> for Entries<V> {
            type Value = Unique<V>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a mapping")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut entries = BTreeMap::new();
                while let Some((name, value)) = map.next_entry::<String, V>()? {
                    match entries.entry(name) {
                        Entry::Vacant(slot) => slot.insert(value),
                        Entry::Occupied(slot) => {
                            return Err(de::Error::custom(format!(
                                "`{}` is written twice",
                                slot.key()
                            )));
                        }
                    };
                }
                Ok(Unique(entries))
            }
        }

        deserializer.deserialize_map(Entries(PhantomData))
    }
}

/// `name: T`, or `name: {type: T, ...}` when there is more to say than the type.
enum RawPort {
    Short(String),
    Long(LongPort),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LongPort {
    #[serde(rename = "type")]
    type_name: Option<String>,
    response: Option<String>,
    qos: Option<QosProfile>,
    retention: Option<Retention>,
    replay: Option<Replay>,
    buffer: Option<ReceiveBuffer>,
}

impl<'de> Deserialize<'de> for RawPort {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Forms;

        impl<'de> Visitor<'de> for Forms {
            type Value = RawPort;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a type name or a mapping with `type`")
            }

            fn visit_str<E: de::Error>(self, type_name: &str) -> Result<Self::Value, E> {
                Ok(RawPort::Short(type_name.into()))
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                LongPort::deserialize(de::value::MapAccessDeserializer::new(map)).map(RawPort::Long)
            }
        }

        deserializer.deserialize_any(Forms)
    }
}

impl TryFrom<RawLeaf> for Leaf {
    type Error = String;

    fn try_from(raw: RawLeaf) -> Result<Self, String> {
        if raw.version != VERSION {
            return Err(format!(
                "unsupported leaf version {} (expected {VERSION})",
                raw.version
            ));
        }
        Ok(Self {
            implementation: implementation(raw.implementation)?,
            inputs: ports(raw.inputs, true)?,
            outputs: ports(raw.outputs, false)?,
        })
    }
}

fn implementation(raw: RawImpl) -> Result<LeafImpl, String> {
    let named = |name: String| {
        if is_manifest_name(&name) {
            Ok(name)
        } else {
            Err(format!(
                "invalid name `{name}` in impl; use letters, digits, '_' or '-'"
            ))
        }
    };
    match (raw.bin, raw.component) {
        (Some(bin), None) => {
            if raw.revision.is_some() {
                return Err("impl.revision belongs to impl.component".into());
            }
            Ok(LeafImpl::Bin {
                bin: named(bin)?,
                companions: raw.companions.unwrap_or_default(),
                owned_children: raw.owned_children.unwrap_or_default().0,
            })
        }
        (None, Some(component)) => {
            if raw.companions.is_some() {
                return Err("impl.companions is allowed only with impl.bin".into());
            }
            if raw.owned_children.is_some() {
                return Err("impl.owned_children is allowed only with impl.bin".into());
            }
            let revision = raw
                .revision
                .filter(|revision| !revision.trim().is_empty())
                .ok_or("impl.component needs a nonempty impl.revision")?;
            Ok(LeafImpl::Component {
                component: named(component)?,
                revision,
            })
        }
        _ => Err("impl needs exactly one of bin or component".into()),
    }
}

fn ports(raw: Unique<RawPort>, input: bool) -> Result<BTreeMap<String, EndpointContract>, String> {
    raw.0
        .into_iter()
        .map(|(name, port)| {
            if !is_manifest_name(&name) {
                return Err(format!(
                    "invalid port name `{name}`; use letters, digits, '_' or '-'"
                ));
            }
            let contract = contract(&name, port)?;
            contract
                .validate(input)
                .map_err(|error| format!("port `{name}`: {error}"))?;
            Ok((name, contract))
        })
        .collect()
}

fn contract(name: &str, port: RawPort) -> Result<EndpointContract, String> {
    let long = match port {
        RawPort::Short(type_name) => {
            return Ok(EndpointContract {
                type_name,
                ..EndpointContract::default()
            });
        }
        RawPort::Long(long) => long,
    };
    let Some(type_name) = long.type_name else {
        return Err(format!("port `{name}` needs a type"));
    };
    if long.response.is_none()
        && long.qos.is_none()
        && long.retention.is_none()
        && long.replay.is_none()
        && long.buffer.is_none()
    {
        return Err(format!(
            "port `{name}` has only a type: write `{name}: {type_name}`"
        ));
    }
    Ok(EndpointContract {
        type_name,
        // A response is what makes a port an RPC; a leaf has no `kind`.
        kind: if long.response.is_some() {
            PortKind::Rpc
        } else {
            PortKind::Stream
        },
        response: long.response,
        qos: long.qos.unwrap_or_default(),
        retention: long.retention.unwrap_or_default(),
        replay: long.replay.unwrap_or_default(),
        buffer: long.buffer.unwrap_or_default(),
        semantics: BTreeMap::new(),
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests;
