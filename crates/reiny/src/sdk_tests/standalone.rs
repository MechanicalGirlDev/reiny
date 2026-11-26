//! Unbound port adapters used only by the SDK's test and conformance harness.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;

#[cfg(test)]
use crate::Durability;
use crate::engine::{Engine, Key};
use crate::service::DEFAULT_TIMEOUT;
use crate::shutdown::Shutdown;
use crate::{
    MessageType, Publisher, Qos, RawSubscriber, Result, RpcClient, Service, Subscriber,
    validate_segment,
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

#[must_use = "a builder does nothing until .build()"]
pub(crate) struct PublisherBuilder<'a, T> {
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

    pub(crate) fn qos(mut self, qos: Qos) -> Self {
        self.qos = qos;
        self
    }

    #[cfg(test)]
    pub(crate) fn latched(mut self) -> Self {
        self.qos.durability = Durability::TransientLocal;
        self
    }

    pub(crate) fn build(self) -> Result<Publisher<T>>
    where
        T: Message + MessageType,
    {
        let bus = self.bus?;
        let key = Key::output(bus.domain, bus.namespace, "test", T::TYPE_NAME);
        Publisher::declare(bus.engine.as_ref(), &key, &self.qos)
    }
}

#[must_use = "a builder does nothing until .build()"]
pub(crate) struct SubscriberBuilder<'a, T> {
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

    #[cfg(test)]
    pub(crate) fn from(mut self, id: impl Into<String>) -> Self {
        self.from = Some(id.into());
        self
    }

    pub(crate) fn latched(mut self) -> Self {
        self.latched = true;
        self
    }

    pub(crate) fn latest(mut self, n: usize) -> Self {
        self.latest = Some(n.max(1));
        self
    }

    pub(crate) fn build(self) -> Result<Subscriber<T>>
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

#[must_use = "a builder does nothing until .build()"]
pub(crate) struct RawSubscriberBuilder<'a> {
    bus: Result<StandaloneBus<'a>>,
    ty: String,
    latched: bool,
}

impl<'a> RawSubscriberBuilder<'a> {
    pub(super) fn new(bus: Result<StandaloneBus<'a>>, ty: String) -> Self {
        Self {
            bus,
            ty,
            latched: false,
        }
    }

    pub(crate) fn latched(mut self) -> Self {
        self.latched = true;
        self
    }

    pub(crate) fn build(self) -> Result<RawSubscriber> {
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
        )
    }
}

#[must_use = "a builder does nothing until .build()"]
pub(crate) struct RpcClientBuilder<'a, S> {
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

    pub(crate) fn to(mut self, id: impl Into<String>) -> Self {
        self.to = Some(id.into());
        self
    }

    pub(crate) fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub(crate) fn build(self) -> Result<RpcClient<S>>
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
