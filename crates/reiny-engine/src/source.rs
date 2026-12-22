//! How a launch opens an engine from what its launcher supplied. The SDK drives this without
//! knowing which transport implements it.

use std::sync::Arc;

use reiny_core::host_protocol::{FailureCode, TransportSettings};

use crate::{BoxFuture, Engine, Result};

/// The engine configuration handed to an owned child process: written to `file_name` in the
/// child's runtime directory and passed as `flag <path>`.
pub struct ChildEngineConfig {
    /// The command-line flag the child's engine source understands.
    pub flag: &'static str,
    /// The file name inside the child's runtime directory.
    pub file_name: &'static str,
    /// The file contents.
    pub contents: String,
}

/// A transport's configuration, able to open engines from it.
pub trait EngineSource: Send + Sync {
    /// Remove this transport's own flags (and their values) from a launch's arguments and apply
    /// them on top of the current configuration. Everything else stays, in order.
    fn take_arguments(&mut self, args: &mut Vec<String>);

    /// Open the engine a launch runs on.
    fn open(&self) -> BoxFuture<'_, Result<Arc<dyn Engine>>>;

    /// The configuration an owned child needs to join the same fabric, if any.
    fn child_config(&self) -> Result<Option<ChildEngineConfig>>;

    /// Open the engine a component host was assigned by its process owner.
    /// [`TransportSettings::Local`] never reaches an engine source.
    fn open_hosted<'a>(
        &'a self,
        transport: &'a TransportSettings,
        host: &'a str,
    ) -> BoxFuture<'a, std::result::Result<Arc<dyn Engine>, FailureCode>>;
}

/// An engine `#[reiny::main(engine = ...)]` can name.
pub trait LaunchEngine: Engine {
    /// The configuration a launch of this engine starts from.
    type Source: EngineSource + Default + 'static;
}
