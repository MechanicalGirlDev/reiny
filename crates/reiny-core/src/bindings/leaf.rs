//! The grammar of a version 5 leaf: the ports of one implementation and how it is built
//! from a binary or a component.
//!
//! It lives here because `reiny-build` generates typed ports from a leaf and the launcher
//! is to load the same files. It is format-neutral: the caller brings the YAML parser.

use alloc::collections::btree_map::Entry;
use alloc::collections::{BTreeMap, BTreeSet};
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
    /// An absolute ROS topic or service name for each port of a ROS leaf.
    pub ros: Option<BTreeMap<String, String>>,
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

/// The first binary that a bundle of `bin` and `companions` names a second time.
// Public so that the launcher and the leaf grammar share one rule.
#[doc(hidden)]
#[must_use]
pub fn repeated_executable<'a>(bin: &'a str, companions: &'a [String]) -> Option<&'a str> {
    let mut names = BTreeSet::from([bin]);
    companions
        .iter()
        .map(String::as_str)
        .find(|name| !names.insert(name))
}

/// The first owned child and port where a child takes a port that is not declared, or that
/// is already taken.
// Public for the same reason.
#[doc(hidden)]
#[must_use]
pub fn misdelegated_port<'a, I, O>(
    children: &'a BTreeMap<String, PortDelegation>,
    inputs: &BTreeMap<String, I>,
    outputs: &BTreeMap<String, O>,
) -> Option<(&'a str, &'a str)> {
    let (mut taken_inputs, mut taken_outputs) = (BTreeSet::new(), BTreeSet::new());
    for (child, delegation) in children {
        let input = delegation
            .inputs
            .iter()
            .find(|port| !inputs.contains_key(*port) || !taken_inputs.insert(*port));
        let port = input.or_else(|| {
            delegation
                .outputs
                .iter()
                .find(|port| !outputs.contains_key(*port) || !taken_outputs.insert(*port))
        });
        if let Some(port) = port {
            return Some((child, port));
        }
    }
    None
}

/// For an optional key: written without a value, it is an error and not left out.
fn not_null<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    // Refused inside the visitor, so that the format can still say which key it was.
    struct Present<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Present<T> {
        type Value = Option<T>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a value, or the key left out")
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Err(E::custom("write a value or leave the key out"))
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            self.visit_none()
        }

        fn visit_some<D: Deserializer<'de>>(self, value: D) -> Result<Self::Value, D::Error> {
            T::deserialize(value).map(Some)
        }
    }

    deserializer.deserialize_option(Present(PhantomData))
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
    #[serde(default, deserialize_with = "not_null")]
    ros: Option<Unique<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawImpl {
    #[serde(default, deserialize_with = "not_null")]
    bin: Option<String>,
    #[serde(default, deserialize_with = "not_null")]
    component: Option<String>,
    #[serde(default, deserialize_with = "not_null")]
    revision: Option<String>,
    #[serde(default, deserialize_with = "not_null")]
    companions: Option<Vec<String>>,
    #[serde(default, deserialize_with = "not_null")]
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
        let ros = raw.ros.is_some();
        let leaf = Self {
            implementation: implementation(raw.implementation)?,
            inputs: ports(raw.inputs, true, ros)?,
            outputs: ports(raw.outputs, false, ros)?,
            ros: raw.ros.map(|table| table.0),
        };
        if let Some(table) = &leaf.ros {
            leaf.validate_ros(table)?;
        }
        if let LeafImpl::Bin { owned_children, .. } = &leaf.implementation
            && let Some((child, port)) =
                misdelegated_port(owned_children, &leaf.inputs, &leaf.outputs)
        {
            return Err(format!(
                "impl.owned_children.{child} delegates `{port}`, which is not a port of this \
                 leaf or is delegated twice"
            ));
        }
        Ok(leaf)
    }
}

impl Leaf {
    fn validate_ros(&self, table: &BTreeMap<String, String>) -> Result<(), String> {
        match &self.implementation {
            LeafImpl::Component { .. } => return Err("ros requires impl.bin".into()),
            LeafImpl::Bin { owned_children, .. } if !owned_children.is_empty() => {
                return Err("ros is incompatible with impl.owned_children".into());
            }
            LeafImpl::Bin { .. } => {}
        }
        if let Some(port) = self
            .inputs
            .keys()
            .find(|port| self.outputs.contains_key(*port))
        {
            return Err(format!("ros: port `{port}` is both an input and an output"));
        }
        let mut named = BTreeSet::new();
        for (name, port) in table {
            if !absolute_ros_name(name) {
                return Err(format!("ros: invalid absolute ROS name `{name}`"));
            }
            if !self.inputs.contains_key(port) && !self.outputs.contains_key(port) {
                return Err(format!("ros.{name}: unknown port `{port}`"));
            }
            if !named.insert(port) {
                return Err(format!("ros.{name}: port `{port}` is named twice"));
            }
        }
        if let Some(port) = self
            .inputs
            .keys()
            .chain(self.outputs.keys())
            .find(|port| !named.contains(port))
        {
            return Err(format!("ros: missing port `{port}`"));
        }
        Ok(())
    }
}

/// As `rmw_validate_full_topic_name` has it, with its limit of 247 bytes.
fn absolute_ros_name(name: &str) -> bool {
    const MAX: usize = 247;
    name.len() <= MAX
        && name.strip_prefix('/').is_some_and(|path| {
            path.split('/').all(|token| {
                let mut bytes = token.bytes();
                bytes
                    .next()
                    .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
                    && bytes.all(|c| c.is_ascii_alphanumeric() || c == b'_')
            })
        })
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
            let bin = named(bin)?;
            let companions = raw
                .companions
                .unwrap_or_default()
                .into_iter()
                .map(named)
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(repeated) = repeated_executable(&bin, &companions) {
                return Err(format!(
                    "impl.companions names `{repeated}` again; name each binary once"
                ));
            }
            let owned_children = raw.owned_children.unwrap_or_default().0;
            for child in owned_children.keys() {
                named(child.clone())?;
            }
            Ok(LeafImpl::Bin {
                bin,
                companions,
                owned_children,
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

fn ports(
    raw: Unique<RawPort>,
    input: bool,
    ros: bool,
) -> Result<BTreeMap<String, EndpointContract>, String> {
    raw.0
        .into_iter()
        .map(|(name, port)| {
            if !is_manifest_name(&name) {
                return Err(format!(
                    "invalid port name `{name}`; use letters, digits, '_' or '-'"
                ));
            }
            if ros && let RawPort::Long(port) = &port {
                if port.qos == Some(QosProfile::Command) {
                    return Err(format!(
                        "ros: port `{name}` is incompatible with qos: command"
                    ));
                }
                if input && port.buffer.is_some() {
                    return Err(format!("ros: input `{name}` cannot set buffer"));
                }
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
