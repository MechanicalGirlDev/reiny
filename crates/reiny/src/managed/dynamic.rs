//! Declared endpoints for languages supplying encoded protobuf messages.

use std::sync::Arc;

use reiny_core::bindings::{
    EndpointContract, PortEndpoint, PortKind, PortReport, Replay, ResponseReport,
};

use super::ports::{latest_depth, stream_qos};
use super::{ManagedPort, Registration};
use crate::encoded::EncodedType;
use crate::engine::Key;
use crate::pubsub::PublisherCore;
use crate::service::{DeclaredRpcClient, DeclaredRpcServer};
use crate::{ModuleContext, RawSubscriber, Result, validate_segment};

/// An owned, declared publisher of encoded protobuf messages.
pub struct DeclaredPublisher {
    core: PublisherCore,
    _managed: ManagedPort,
}

impl DeclaredPublisher {
    /// Publish bytes with the mandatory declared schema fingerprint.
    pub fn send(&self, payload: Vec<u8>) -> Result<()> {
        self.core.send(payload)
    }
}

fn registration(
    contract: &EndpointContract,
    type_name: &str,
    schema: u64,
    endpoint: PortEndpoint,
    live: &Arc<()>,
) -> Result<Registration> {
    anyhow::ensure!(
        type_name == contract.type_name,
        "declared port type '{}' differs from actual type '{type_name}'",
        contract.type_name
    );
    let transport_type = type_name;
    validate_segment("transport type", transport_type)?;
    Ok(Registration {
        contract: PortReport {
            type_name: type_name.to_owned(),
            schema,
            contract: contract.clone(),
            response: None,
            endpoint,
        },
        transport_type: transport_type.to_owned(),
        live: Arc::downgrade(live),
    })
}

impl ModuleContext {
    /// Open an encoded RPC client using its single exact declared target.
    pub fn raw_rpc_client(
        &self,
        name: &str,
        request: &EncodedType,
        response: &EncodedType,
    ) -> Result<DeclaredRpcClient> {
        let contract = self.named_contract(name, true, PortKind::Rpc)?;
        let mut ports = self.lock_ports(name, true)?;
        let live = Arc::new(());
        let registration = rpc_registration(
            contract,
            request,
            response,
            self.port_endpoint(name, true)?,
            &live,
        )?;
        let key = self.rpc_target(name, request.type_name())?;
        let client = DeclaredRpcClient::declare(
            Arc::clone(&self.engine),
            key,
            request.fingerprint(),
            response.fingerprint(),
            Box::new(self.port_lease(live)),
        );
        ports.inputs.insert(name.to_owned(), registration);
        Ok(client)
    }

    /// Open an encoded RPC server at the exact declared output identity.
    pub fn raw_rpc_server(
        &self,
        name: &str,
        request: &EncodedType,
        response: &EncodedType,
    ) -> Result<DeclaredRpcServer> {
        let contract = self.named_contract(name, false, PortKind::Rpc)?;
        let mut ports = self.lock_ports(name, false)?;
        let live = Arc::new(());
        let registration = rpc_registration(
            contract,
            request,
            response,
            self.port_endpoint(name, false)?,
            &live,
        )?;
        let key = Key::output(
            self.domain(),
            self.endpoint_namespace(),
            name,
            request.type_name(),
        );
        let server = DeclaredRpcServer::declare(
            self.engine.as_ref(),
            self.shutdown_handle(),
            &key,
            request.fingerprint(),
            response.fingerprint(),
        )?
        .retain_port_lease(Box::new(self.port_lease(live)));
        ports.outputs.insert(name.to_owned(), registration);
        Ok(server)
    }

    /// Subscribe to a named input's exact prepared sources and receive encoded protobuf.
    pub fn raw_input(&self, name: &str, type_name: &str, schema: u64) -> Result<RawSubscriber> {
        let contract = self.named_contract(name, true, PortKind::Stream)?;
        let mut ports = self.lock_ports(name, true)?;
        let live = Arc::new(());
        let registration = registration(
            contract,
            type_name,
            schema,
            self.port_endpoint(name, true)?,
            &live,
        )?;
        let key = Key::input(
            self.domain(),
            self.endpoint_namespace(),
            name,
            &registration.transport_type,
        );
        let subscriber = RawSubscriber::declare(
            &self.engine,
            self.shutdown_handle(),
            &registration.transport_type,
            self.stream_sources(name, &registration.transport_type)?,
            contract.replay == Replay::Last,
            latest_depth(contract),
            Some((&key, schema)),
        )?
        .retain_port_lease(Box::new(self.port_lease(live)));
        ports.inputs.insert(name.to_owned(), registration);
        Ok(subscriber)
    }

    /// Publish encoded protobuf through a named output's prepared policy.
    pub fn raw_output(
        &self,
        name: &str,
        type_name: &str,
        schema: u64,
    ) -> Result<DeclaredPublisher> {
        let contract = self.named_contract(name, false, PortKind::Stream)?;
        let mut ports = self.lock_ports(name, false)?;
        let live = Arc::new(());
        let registration = registration(
            contract,
            type_name,
            schema,
            self.port_endpoint(name, false)?,
            &live,
        )?;
        let key = Key::output(
            self.domain(),
            self.endpoint_namespace(),
            name,
            &registration.transport_type,
        );
        let core =
            PublisherCore::declare(self.engine.as_ref(), &key, &stream_qos(contract), schema)?;
        let publisher = DeclaredPublisher {
            core,
            _managed: self.port_lease(live),
        };
        ports.outputs.insert(name.to_owned(), registration);
        Ok(publisher)
    }
}

fn rpc_registration(
    contract: &EndpointContract,
    request: &EncodedType,
    response: &EncodedType,
    endpoint: PortEndpoint,
    live: &Arc<()>,
) -> Result<Registration> {
    let mut registration = registration(
        contract,
        request.type_name(),
        request.fingerprint(),
        endpoint,
        live,
    )?;
    anyhow::ensure!(
        contract.response.as_deref() == Some(response.type_name()),
        "declared response type differs from actual type '{}'",
        response.type_name(),
    );
    registration.contract.response = Some(ResponseReport {
        type_name: response.type_name().to_owned(),
        schema: response.fingerprint(),
    });
    Ok(registration)
}
