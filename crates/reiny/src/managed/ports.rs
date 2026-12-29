//! Opening manifest-bound named ports under the shared registry lock.

use std::collections::BTreeSet;
use std::sync::{Arc, PoisonError};

use reiny_core::bindings::{
    EndpointAddress, EndpointContract, PortEndpoint, PortKind, QosProfile, ReceiveBuffer, Replay,
    Retention,
};

use super::{Ports, Registration};
use crate::engine::{Key, READY_CHUNK};
use crate::{
    Durability, MessageType, ModuleContext, Publisher, Qos, Result, RpcClient, RpcServer, Service,
    Subscriber,
};

impl ModuleContext {
    pub(super) fn port_endpoint(&self, name: &str, input: bool) -> Result<PortEndpoint> {
        let bindings = self
            .module
            .bindings
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("module bindings are required"))?;
        if input {
            Ok(PortEndpoint::Input {
                sources: bindings
                    .inputs
                    .get(name)
                    .ok_or_else(|| anyhow::anyhow!("undefined input '{name}'"))?
                    .sources
                    .clone(),
            })
        } else {
            Ok(PortEndpoint::Output {
                address: EndpointAddress {
                    namespace: bindings.endpoint_namespace.clone(),
                    port: name.to_owned(),
                },
            })
        }
    }

    pub(super) fn named_contract(
        &self,
        name: &str,
        input: bool,
        kind: PortKind,
    ) -> Result<&EndpointContract> {
        let bindings =
            self.module.bindings.as_ref().ok_or_else(|| {
                anyhow::anyhow!("named endpoint '{name}' requires module bindings")
            })?;
        anyhow::ensure!(
            !bindings.children.values().any(|child| {
                (if input { &child.inputs } else { &child.outputs })
                    .iter()
                    .any(|port| port == name)
            }),
            "port '{name}' is exclusively delegated to an owned child"
        );
        let contract = if input {
            bindings.inputs.get(name).map(|port| &port.contract)
        } else {
            bindings.outputs.get(name).map(|port| &port.contract)
        }
        .ok_or_else(|| anyhow::anyhow!("undefined endpoint '{name}'"))?;
        anyhow::ensure!(
            contract.kind == kind,
            "wrong endpoint operation for '{name}'"
        );
        Ok(contract)
    }

    pub(super) fn lock_ports(
        &self,
        name: &str,
        input: bool,
    ) -> Result<std::sync::MutexGuard<'_, Ports>> {
        let ports = self
            .module
            .ports
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        anyhow::ensure!(!self.shutdown.is_triggered(), "module is shutting down");
        anyhow::ensure!(ports.ready.is_none(), "cannot create a port after ready()");
        anyhow::ensure!(
            ports.admission.is_none(),
            "cannot create a port during admission"
        );
        let registrations = if input { &ports.inputs } else { &ports.outputs };
        anyhow::ensure!(
            !registrations.contains_key(name),
            "port '{name}' already created"
        );
        Ok(ports)
    }

    /// Open a stream input from exactly its configured sources, with app-owned replay and buffering.
    ///
    /// `replay: last` is for state, not for commands: see the `latched` section of [`Subscriber`].
    ///
    /// Use [`ModuleContext::watch_input_ready`] before [`ModuleContext::ready`] when an initial volatile
    /// publication must wait for a connected application to finish opening its ports.
    pub fn input<T: prost::Message + Default + MessageType>(
        &self,
        name: &str,
    ) -> Result<Subscriber<T>> {
        let contract = self.named_contract(name, true, PortKind::Stream)?;
        let mut ports = self.lock_ports(name, true)?;
        let live = Arc::new(());
        let registration = Registration::of::<T>(contract, self.port_endpoint(name, true)?, &live)?;
        let sources = self.stream_sources(name, T::TYPE_NAME)?;
        let key = Key::input(self.domain(), self.endpoint_namespace(), name, T::TYPE_NAME);
        // Attach the lease after fallible declaration: its drop locks the port registry.
        let subscriber = Subscriber::declare(
            &self.engine,
            self.shutdown_handle(),
            &key,
            sources,
            contract.replay == Replay::Last,
            latest_depth(contract).map(|depth| depth.max(1)),
        )?
        .retain_port_lease(Box::new(self.port_lease(live)));
        ports.inputs.insert(name.to_string(), registration);
        Ok(subscriber)
    }

    /// Watch readiness of exactly the source modules wired to a declared input.
    ///
    /// Existing ready sources are replayed as joined events. Register the watch before
    /// announcing local readiness so cyclic compositions need no startup sleeps.
    pub fn watch_input_ready(&self, name: &str) -> Result<crate::RawPresence> {
        let bindings = self
            .module
            .bindings
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("module bindings are required"))?;
        let input = bindings
            .inputs
            .get(name)
            .ok_or_else(|| anyhow::anyhow!("undefined input '{name}'"))?;
        let keys: Vec<_> = input
            .sources
            .iter()
            .map(|source| source.namespace.as_str())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|source| Key::module(&self.domain, Some(source), READY_CHUNK))
            .collect();
        crate::RawPresence::many(self.engine.as_ref(), self.shutdown_handle(), &keys)
    }

    /// Open a stream output using the app's transport policy and retained history.
    ///
    /// `retention: last` gives a late subscriber the last value; it does not make delivery certain.
    /// A command that is sent once belongs in an RPC: see [`Publisher::send`].
    pub fn output<T: prost::Message + MessageType>(&self, name: &str) -> Result<Publisher<T>> {
        let contract = self.named_contract(name, false, PortKind::Stream)?;
        let mut ports = self.lock_ports(name, false)?;
        let live = Arc::new(());
        let registration =
            Registration::of::<T>(contract, self.port_endpoint(name, false)?, &live)?;
        let key = Key::output(self.domain(), self.endpoint_namespace(), name, T::TYPE_NAME);
        let publisher = Publisher::declare(self.engine.as_ref(), &key, &stream_qos(contract))?
            .gated(self.shutdown_handle())
            .retain_port_lease(Box::new(self.port_lease(live)));
        ports.outputs.insert(name.to_string(), registration);
        Ok(publisher)
    }

    /// Open a named RPC caller to its single exact target, verifying both schema fingerprints.
    pub fn rpc_client<S: Service>(&self, name: &str) -> Result<RpcClient<S>> {
        let contract = self.named_contract(name, true, PortKind::Rpc)?;
        let mut ports = self.lock_ports(name, true)?;
        let live = Arc::new(());
        let registration =
            Registration::rpc::<S>(contract, self.port_endpoint(name, true)?, &live)?;
        let key = self.rpc_target(name, S::TYPE_NAME)?;
        let caller = RpcClient::declare(
            Arc::clone(&self.engine),
            key,
            Box::new(self.port_lease(live)),
        )
        .gated(self.shutdown_handle());
        ports.inputs.insert(name.to_string(), registration);
        Ok(caller)
    }

    /// Open a named RPC server at the app's endpoint namespace.
    pub fn rpc_server<S: Service>(&self, name: &str) -> Result<RpcServer<S>> {
        let contract = self.named_contract(name, false, PortKind::Rpc)?;
        let mut ports = self.lock_ports(name, false)?;
        let live = Arc::new(());
        let registration =
            Registration::rpc::<S>(contract, self.port_endpoint(name, false)?, &live)?;
        let key = Key::output(self.domain(), self.endpoint_namespace(), name, S::TYPE_NAME);
        let server = RpcServer::declare(self.engine.as_ref(), self.shutdown_handle(), &key)?
            .retain_port_lease(Box::new(self.port_lease(live)));
        ports.outputs.insert(name.to_string(), registration);
        Ok(server)
    }

    fn sources(&self, name: &str) -> Result<&[EndpointAddress]> {
        let bindings = self
            .module
            .bindings
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing module bindings"))?;
        Ok(&bindings.inputs[name].sources)
    }

    pub(super) fn stream_sources(&self, name: &str, ty: &str) -> Result<Vec<Key>> {
        self.sources(name)?
            .iter()
            .map(|source| {
                reiny_core::bindings::validate_namespace(&source.namespace)?;
                crate::validate_segment("source port", &source.port)?;
                Ok(Key::output(
                    self.domain(),
                    &source.namespace,
                    &source.port,
                    ty,
                ))
            })
            .collect()
    }

    pub(super) fn rpc_target(&self, name: &str, ty: &str) -> Result<Key> {
        let [target] = self.sources(name)? else {
            anyhow::bail!("RPC requires exactly one target");
        };
        Ok(Key::output(
            self.domain(),
            &target.namespace,
            &target.port,
            ty,
        ))
    }
}

pub(super) fn stream_qos(contract: &EndpointContract) -> Qos {
    let mut qos = match contract.qos {
        QosProfile::Default => Qos::DEFAULT,
        QosProfile::Command => Qos::COMMAND,
        QosProfile::Sensor => Qos::SENSOR,
    };
    qos.durability = match contract.retention {
        Retention::Volatile => Durability::Volatile,
        Retention::Last => Durability::TransientLocal,
    };
    qos
}

pub(super) fn latest_depth(contract: &EndpointContract) -> Option<usize> {
    match contract.buffer {
        ReceiveBuffer::Fifo => None,
        ReceiveBuffer::Latest(depth) => Some(depth),
    }
}
