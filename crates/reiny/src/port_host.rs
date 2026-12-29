//! The one thing the typed ports of `reiny-build` ask of their caller.

use crate::component::ComponentContext;
use crate::{
    MessageType, ModuleContext, Publisher, Result, RpcClient, RpcServer, Service, Subscriber,
};

/// The side that can open named ports: [`ModuleContext`] and [`ComponentContext`].
///
/// The typed ports that `reiny-build` generates from a version 5 leaf take a `PortHost`,
/// so the same function serves a process and a component. The methods are those of the
/// two contexts; only reiny implements this trait.
pub trait PortHost: private::Sealed {
    /// See [`ModuleContext::input`].
    fn input<T: prost::Message + Default + MessageType>(&self, name: &str)
    -> Result<Subscriber<T>>;

    /// See [`ModuleContext::output`].
    fn output<T: prost::Message + MessageType>(&self, name: &str) -> Result<Publisher<T>>;

    /// See [`ModuleContext::rpc_client`].
    fn rpc_client<S: Service>(&self, name: &str) -> Result<RpcClient<S>>;

    /// See [`ModuleContext::rpc_server`].
    fn rpc_server<S: Service>(&self, name: &str) -> Result<RpcServer<S>>;
}

mod private {
    pub trait Sealed {}
}

/// Both contexts have the four methods as their own, which the trait methods call.
macro_rules! port_host {
    ($context:ty) => {
        impl private::Sealed for $context {}

        impl PortHost for $context {
            fn input<T: prost::Message + Default + MessageType>(
                &self,
                name: &str,
            ) -> Result<Subscriber<T>> {
                <$context>::input(self, name)
            }

            fn output<T: prost::Message + MessageType>(&self, name: &str) -> Result<Publisher<T>> {
                <$context>::output(self, name)
            }

            fn rpc_client<S: Service>(&self, name: &str) -> Result<RpcClient<S>> {
                <$context>::rpc_client(self, name)
            }

            fn rpc_server<S: Service>(&self, name: &str) -> Result<RpcServer<S>> {
                <$context>::rpc_server(self, name)
            }
        }
    };
}

port_host!(ModuleContext);
port_host!(ComponentContext);
