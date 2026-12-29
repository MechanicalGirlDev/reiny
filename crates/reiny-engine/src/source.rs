//! How a launch opens an engine from what its launcher supplied. The SDK drives this without
//! knowing which transport implements it.

use std::sync::Arc;

use reiny_core::host_protocol::{FailureCode, TransportSettings};

use crate::{BoxFuture, Engine, Result};

/// The engine configuration handed to an owned child process: written to `file_name` in the
/// child's runtime directory and passed as `flag <path>`, or as `--engine-config <path>` when
/// the module was itself given `--engine`. A source whose modules own children takes both.
pub struct ChildEngineConfig {
    /// The source's own flag for the file, used when the module was not given `--engine`.
    pub flag: &'static str,
    /// The file name inside the child's runtime directory.
    pub file_name: &'static str,
    /// The file contents.
    pub contents: String,
}

/// A transport's configuration, able to open engines from it.
pub trait EngineSource: Send + Sync {
    /// The [`Engine::id`] of the engines this source opens, known without opening one.
    fn engine_id(&self) -> &str;

    /// Remove this transport's own flags (and their values) from a launch's arguments and apply
    /// them beneath what the program already set: a value set in code wins over a flag.
    /// Everything else stays, in order. An unusable flag (one without its value, say) is an
    /// error, and the launch then fails to open.
    fn take_arguments(&mut self, args: &mut Vec<String>) -> Result<()>;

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

/// What a launch runs on. `reiny::RuntimeOptions::new` and `from_args` require it and take
/// either form directly: an [`EngineSource`] value, or an `Arc` of a built engine.
pub enum EngineChoice {
    /// Open the engine at launch. The source takes its own flags out of the launch's arguments.
    Source(Box<dyn EngineSource>),
    /// Run on an engine that already exists (a shared bus, or `Local` in tests). No flags are
    /// interpreted and owned children receive no engine configuration.
    Built(Arc<dyn Engine>),
}

impl<S: EngineSource + 'static> From<S> for EngineChoice {
    fn from(source: S) -> Self {
        Self::Source(Box::new(source))
    }
}

impl<E: Engine> From<Arc<E>> for EngineChoice {
    fn from(engine: Arc<E>) -> Self {
        Self::Built(engine)
    }
}

impl From<Arc<dyn Engine>> for EngineChoice {
    fn from(engine: Arc<dyn Engine>) -> Self {
        Self::Built(engine)
    }
}

/// An engine `#[reiny::main(engine = ...)]` can name. Today only `reiny_engine_zenoh::Zenoh`
/// implements it; another engine crate implements it when a launch needs that.
pub trait MainEngine: Engine {
    /// The configuration a launch of this engine starts from.
    type Source: EngineSource + Default + 'static;
}
