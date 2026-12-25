//! Unbound port adapters used only by the SDK's test and conformance harness.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;

use crate::Durability;
use crate::engine::{Engine, Key};
use crate::service::DEFAULT_TIMEOUT;
use crate::shutdown::Shutdown;
use crate::{
    CallError, MessageType, ModuleContext, Publisher, Qos, RawSubscriber, Result, RpcClient,
    RpcServer, Service, Subscriber, validate_segment,
};

/// Validated access to the unbound fixture bus. Builders defer any denial until `build`.
pub(super) struct StandaloneBus<'a> {
    engine: &'a Arc<dyn Engine>,
    shutdown: &'a Shutdown,
    domain: &'a str,
    namespace: &'a str,
}

impl<'a> StandaloneBus<'a> {
    pub(super) fn new(
        engine: &'a Arc<dyn Engine>,
        shutdown: &'a Shutdown,
        domain: &'a str,
        namespace: &'a str,
    ) -> Self {
        Self {
            engine,
            shutdown,
            domain,
            namespace,
        }
    }

    fn target(&self, id: Option<&str>, ty: &str) -> Result<Key> {
        match id {
            Some(namespace) => {
                reiny_core::bindings::validate_namespace(namespace)?;
                Ok(Key::output(self.domain, namespace, "test", ty))
            }
            None => Ok(self.type_pattern(ty)),
        }
    }

    fn type_pattern(&self, ty: &str) -> Key {
        Key {
            ty: Some(ty.to_owned()),
            ..Key::all(self.domain)
        }
    }
}

/// An unbound publisher fixture.
#[must_use = "a builder does nothing until .build()"]
pub struct PublisherBuilder<'a, T> {
    bus: Result<StandaloneBus<'a>>,
    qos: Qos,
    _marker: PhantomData<T>,
}

impl<'a, T> PublisherBuilder<'a, T> {
    pub(super) fn new(bus: Result<StandaloneBus<'a>>) -> Self {
        Self {
            bus,
            qos: Qos::DEFAULT,
            _marker: PhantomData,
        }
    }

    /// Set the publisher's `QoS`.
    pub fn qos(mut self, qos: Qos) -> Self {
        self.qos = qos;
        self
    }

    /// Keep or request the latest value.
    pub fn latched(mut self) -> Self {
        self.qos.durability = Durability::TransientLocal;
        self
    }

    /// Declare the endpoint.
    pub fn build(self) -> Result<Publisher<T>>
    where
        T: Message + MessageType,
    {
        let bus = self.bus?;
        let key = Key::output(bus.domain, bus.namespace, "test", T::TYPE_NAME);
        Publisher::declare(bus.engine.as_ref(), &key, &self.qos)
    }
}

/// An unbound subscriber fixture.
#[must_use = "a builder does nothing until .build()"]
pub struct SubscriberBuilder<'a, T> {
    bus: Result<StandaloneBus<'a>>,
    from: Option<String>,
    latched: bool,
    latest: Option<usize>,
    _marker: PhantomData<T>,
}

impl<'a, T> SubscriberBuilder<'a, T> {
    pub(super) fn new(bus: Result<StandaloneBus<'a>>) -> Self {
        Self {
            bus,
            from: None,
            latched: false,
            latest: None,
            _marker: PhantomData,
        }
    }

    /// Subscribe to one namespace only.
    pub fn from(mut self, id: impl Into<String>) -> Self {
        self.from = Some(id.into());
        self
    }

    /// Keep or request the latest value.
    pub fn latched(mut self) -> Self {
        self.latched = true;
        self
    }

    /// Keep only the newest `n` samples.
    pub fn latest(mut self, n: usize) -> Self {
        self.latest = Some(n.max(1));
        self
    }

    /// Declare the endpoint.
    pub fn build(self) -> Result<Subscriber<T>>
    where
        T: Message + Default + MessageType,
    {
        let bus = self.bus?;
        let source = bus.target(self.from.as_deref(), T::TYPE_NAME)?;
        let own = Key::input(bus.domain, bus.namespace, "test", T::TYPE_NAME);
        Subscriber::declare(
            bus.engine,
            bus.shutdown.clone(),
            &own,
            vec![source],
            self.latched,
            self.latest,
        )
    }
}

/// An unbound by-name subscriber fixture.
#[must_use = "a builder does nothing until .build()"]
pub struct RawSubscriberBuilder<'a> {
    bus: Result<StandaloneBus<'a>>,
    ty: String,
    latched: bool,
    each: Option<crate::pubsub::Each>,
}

impl<'a> RawSubscriberBuilder<'a> {
    pub(super) fn new(bus: Result<StandaloneBus<'a>>, ty: String) -> Self {
        Self {
            bus,
            ty,
            latched: false,
            each: None,
        }
    }

    /// Keep or request the latest value.
    pub fn latched(mut self) -> Self {
        self.latched = true;
        self
    }

    /// Hand every sample on as it arrives.
    pub(crate) fn each(mut self, each: crate::pubsub::Each) -> Self {
        self.each = Some(each);
        self
    }

    /// Declare the endpoint.
    pub fn build(self) -> Result<RawSubscriber> {
        let bus = self.bus?;
        validate_segment("type", &self.ty)?;
        RawSubscriber::declare(
            bus.engine,
            bus.shutdown.clone(),
            &self.ty,
            vec![bus.type_pattern(&self.ty)],
            self.latched,
            None,
            None,
            self.each,
        )
    }
}

/// An unbound RPC client fixture.
#[must_use = "a builder does nothing until .build()"]
pub struct RpcClientBuilder<'a, S> {
    bus: Result<StandaloneBus<'a>>,
    to: Option<String>,
    timeout: Duration,
    _marker: PhantomData<S>,
}

impl<'a, S> RpcClientBuilder<'a, S> {
    pub(super) fn new(bus: Result<StandaloneBus<'a>>) -> Self {
        Self {
            bus,
            to: None,
            timeout: DEFAULT_TIMEOUT,
            _marker: PhantomData,
        }
    }

    /// Call one namespace only.
    pub fn to(mut self, id: impl Into<String>) -> Self {
        self.to = Some(id.into());
        self
    }

    /// Set the call deadline.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Declare the endpoint.
    pub fn build(self) -> Result<RpcClient<S>>
    where
        S: Service,
    {
        let bus = self.bus?;
        let key = bus.target(self.to.as_deref(), S::TYPE_NAME)?;
        Ok(RpcClient::new(
            Arc::clone(bus.engine),
            key,
            self.timeout,
            false,
        ))
    }
}

/// Endpoints on a launch without module bindings. Only for testing engine implementations.
pub trait Standalone {
    /// Answer `@stop` as a managed module does, so an engine test can stop a launch.
    fn conformance_stop_handler(&mut self) -> Result<()>;
    /// A publisher builder for the type `T`.
    fn publisher<T>(&self) -> PublisherBuilder<'_, T>;
    /// A subscriber builder for the type `T`.
    fn subscriber<T>(&self) -> SubscriberBuilder<'_, T>;
    /// A publisher for the type `T`.
    fn publish<T: prost::Message + MessageType>(&self) -> Result<Publisher<T>>;
    /// A subscriber for every publisher of the type `T`.
    fn subscribe<T: Message + Default + MessageType>(&self) -> Result<Subscriber<T>>;
    /// A server for the request type `S`.
    fn serve<S: Service>(&self) -> Result<RpcServer<S>>;
    /// A caller builder for the request type `S`.
    fn caller<S: Service>(&self) -> RpcClientBuilder<'_, S>;
    /// Call `S` once.
    fn call<S: Service>(
        &self,
        request: S,
    ) -> impl Future<Output = std::result::Result<S::Response, CallError>> + Send;
    /// A subscriber builder for the type named `ty`.
    fn raw_subscriber(&self, ty: impl Into<String>) -> RawSubscriberBuilder<'_>;
}

// Inherent methods win name resolution, so these forward without recursing.
impl Standalone for ModuleContext {
    fn conformance_stop_handler(&mut self) -> Result<()> {
        self.install_stop_handler()
    }

    fn publisher<T>(&self) -> PublisherBuilder<'_, T> {
        self.publisher()
    }
    fn subscriber<T>(&self) -> SubscriberBuilder<'_, T> {
        self.subscriber()
    }
    fn publish<T: Message + MessageType>(&self) -> Result<Publisher<T>> {
        self.publish()
    }
    fn subscribe<T: Message + Default + MessageType>(&self) -> Result<Subscriber<T>> {
        self.subscribe()
    }
    fn serve<S: Service>(&self) -> Result<RpcServer<S>> {
        self.serve()
    }
    fn caller<S: Service>(&self) -> RpcClientBuilder<'_, S> {
        self.caller()
    }
    fn call<S: Service>(
        &self,
        request: S,
    ) -> impl Future<Output = std::result::Result<S::Response, CallError>> + Send {
        self.call(request)
    }
    fn raw_subscriber(&self, ty: impl Into<String>) -> RawSubscriberBuilder<'_> {
        self.raw_subscriber(ty)
    }
}
