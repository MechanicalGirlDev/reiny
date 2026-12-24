//! Manifest-authorized ports and managed readiness.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak, mpsc};
use std::time::{Duration, Instant};

use reiny_core::bindings::{
    EndpointContract, ModuleBindings, PortEndpoint, PortReport, ResponseReport,
};

use crate::engine::{ChildEngineConfig, Guard, Key, RawQuery, STOP_CHUNK};
use crate::{MessageType, ModuleContext, Result, Service, validate_segment};

mod admission;
pub(crate) use crate::shutdown::HostedEvent;
use crate::shutdown::Shutdown;
pub(crate) use admission::{HostedOptions, PreparedAdmission, ReadyAdmission};
mod admission_error;
pub(crate) use admission_error::AdmissionError;
mod bridging;
mod dynamic;
pub use dynamic::DeclaredPublisher;
#[cfg(unix)]
pub(crate) mod lease;
mod owned;
pub(crate) use owned::exit_now;
mod ports;
mod report;
pub use owned::OwnedChild;
#[cfg(test)]
mod tests;

/// Optional absolute JSON report destination supplied by the process owner.
pub const MODULE_REPORT_ENV: &str = "REINY_MODULE_REPORT";
/// Absolute prepared bundle directory supplied by the deployment owner.
pub const BUNDLE_DIR_ENV: &str = "REINY_BUNDLE_DIR";
/// Optional prepared configuration asset directory supplied by the owner.
pub const CONFIG_DIR_ENV: &str = "REINY_CONFIG_DIR";

#[derive(Default)]
pub(crate) struct ModuleRuntime {
    pub(crate) bindings: Option<ModuleBindings>,
    pub(crate) report_path: Option<PathBuf>,
    pub(crate) bundle_dir: Option<PathBuf>,
    pub(crate) config_dir: Option<PathBuf>,
    pub(crate) child_engine_config: Option<ChildEngineConfig>,
    ports: Arc<Mutex<Ports>>,
    stop: Option<StopPort>,
    stop_answers: StopAnswers,
    /// Every owned child's supervisor holds a receiver until the child is reaped.
    supervision: tokio::sync::watch::Sender<()>,
}

impl Drop for ModuleRuntime {
    fn drop(&mut self) {
        let mut ports = self.ports.lock().unwrap_or_else(PoisonError::into_inner);
        ports.ready = None;
        for (name, child) in &ports.children {
            if child.kill.send(owned::Termination::Cooperative).is_err() && !child.exited {
                tracing::warn!(
                    child = name,
                    "owned child supervisor ended before reporting process exit"
                );
            }
        }
        drop(ports);
        // Last: the module is no longer ready and its children have been told to stop.
        self.stop_answers.wait(STOP_ANSWER_PATIENCE);
    }
}

#[derive(Default)]
struct Ports {
    inputs: BTreeMap<String, Registration>,
    outputs: BTreeMap<String, Registration>,
    children: BTreeMap<String, owned::ChildState>,
    ready: Option<report::Announced>,
    admission: Option<Arc<()>>,
}

struct Registration {
    contract: PortReport,
    transport_type: String,
    live: Weak<()>,
}

pub(crate) struct ManagedPort {
    live: Option<Arc<()>>,
    ports: Weak<Mutex<Ports>>,
    shutdown: crate::shutdown::Shutdown,
}

impl ManagedPort {
    fn new(ports: Weak<Mutex<Ports>>, shutdown: crate::shutdown::Shutdown, live: Arc<()>) -> Self {
        Self {
            live: Some(live),
            ports,
            shutdown,
        }
    }
}

impl Drop for ManagedPort {
    fn drop(&mut self) {
        if let Some(ports) = self.ports.upgrade() {
            let mut ports = ports.lock().unwrap_or_else(PoisonError::into_inner);
            // A concurrent preparation must not see this handle after its drop unlocks.
            drop(self.live.take());
            let admitted = ports.admission.take().is_some();
            let ready = ports.ready.take().is_some();
            if admitted {
                self.shutdown.hosted_event(HostedEvent::ReadinessLost);
            }
            if admitted || ready {
                self.shutdown.trigger();
            }
        }
    }
}

fn compiled_type<T: MessageType>(declared: &str) -> Result<ResponseReport> {
    validate_segment("transport type", T::TYPE_NAME)?;
    let actual = T::TYPE_NAME;
    anyhow::ensure!(
        declared == actual,
        "declared port type '{declared}' differs from actual type '{actual}'"
    );
    let schema = T::SCHEMA_FINGERPRINT;
    Ok(ResponseReport {
        type_name: actual.to_string(),
        schema,
    })
}

impl Registration {
    fn of<T: MessageType>(
        contract: &EndpointContract,
        endpoint: PortEndpoint,
        live: &Arc<()>,
    ) -> Result<Self> {
        let compiled = compiled_type::<T>(&contract.type_name)?;
        Ok(Self {
            contract: PortReport {
                type_name: compiled.type_name,
                schema: compiled.schema,
                contract: contract.clone(),
                response: None,
                endpoint,
            },
            transport_type: T::TYPE_NAME.to_string(),
            live: Arc::downgrade(live),
        })
    }

    fn rpc<S: Service>(
        contract: &EndpointContract,
        endpoint: PortEndpoint,
        live: &Arc<()>,
    ) -> Result<Self> {
        let mut registration = Self::of::<S>(contract, endpoint, live)?;
        let response = contract
            .response
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("RPC requires a response type"))?;
        registration.contract.response = Some(compiled_type::<S::Response>(response)?);
        Ok(registration)
    }
}

/// What the log and the error of a module say when its transport closed under it.
pub(crate) const TRANSPORT_CLOSED: &str = "the transport closed";

/// The responder of `@stop`. An engine that drops its callback while the module still holds it has
/// closed the transport: the module can no longer be reached or stopped, and ends itself.
struct StopPort {
    released: Arc<AtomicBool>,
    _responder: Guard,
}

impl Drop for StopPort {
    fn drop(&mut self) {
        // Before the field goes: what follows is the end of the module, not a fault.
        self.released.store(true, Ordering::Release);
    }
}

/// Held by the callback of the `@stop` responder, so that it is dropped with it.
struct Reachable {
    released: Arc<AtomicBool>,
    shutdown: Shutdown,
    ports: Weak<Mutex<Ports>>,
    log: tracing::Dispatch,
}

impl Drop for Reachable {
    fn drop(&mut self) {
        if self.released.load(Ordering::Acquire) {
            return;
        }
        // At once, on this thread and without a lock: the streams end after this.
        self.shutdown.close_transport();
        // The rest on a thread of its own: this one is the engine's, the mark is a file and the
        // log is the program's.
        let ports = self.ports.clone();
        let log = self.log.clone();
        let report = std::thread::Builder::new()
            .name("reiny-transport".into())
            .spawn(move || {
                if let Some(ports) = ports.upgrade() {
                    // Withdrawn as after any fault, so that a deployment owner sees one.
                    let mut ports = ports.lock().unwrap_or_else(PoisonError::into_inner);
                    ports.admission = None;
                    ports.ready = None;
                }
                tracing::dispatcher::with_default(&log, || {
                    tracing::error!(
                        "{TRANSPORT_CLOSED}: the engine dropped the responder of `@stop`, so this \
                         module can no longer be reached or stopped; shutting down"
                    );
                });
            });
        // Without the thread the shutdown stands; the mark follows at the end of the module.
        drop(report);
    }
}

/// How long the end of a module waits, in total, for its answers to `@stop`.
const STOP_ANSWER_PATIENCE: Duration = Duration::from_millis(100);

/// The answers to `@stop` that may still be on their way to the engine. The stop does not wait
/// for them; only the end of the module does, so that the process does not end under them.
#[derive(Clone, Default)]
struct StopAnswers(Arc<Mutex<Vec<mpsc::Receiver<()>>>>);

impl StopAnswers {
    /// Trigger the shutdown, then answer on a thread of its own: a reply may block (a congested
    /// link) or panic. The shutdown comes first and on the calling thread, so that a `@stop` is
    /// heeded even when no `thread` can be started.
    fn stop(
        &self,
        thread: std::thread::Builder,
        shutdown: &Shutdown,
        query: Box<dyn RawQuery>,
        key: Key,
    ) {
        let (sending, sent) = mpsc::channel::<()>();
        // Listed before the trigger, as the end of the module may follow at once.
        self.pending().push(sent);
        shutdown.trigger();
        let thread = thread.spawn(move || {
            // Dropped, ending the wait, when the reply returns or unwinds.
            let _sending = sending;
            if let Err(error) = query.reply(&key, b"ack".to_vec(), None) {
                tracing::warn!(%key, %error, "stop acknowledgement failed");
            }
        });
        if let Err(error) = thread {
            tracing::warn!(%error, "stop acknowledgement failed");
        }
    }

    /// Wait until the replies have returned, `patience` at the most for all of them. Without a
    /// `@stop` there is nothing to wait for. A reply that returned is in the engine's hands, not
    /// necessarily on the wire.
    fn wait(&self, patience: Duration) {
        // Taken out first: a `@stop` must not wait for this lock while the replies are waited for.
        let pending = std::mem::take(&mut *self.pending());
        let deadline = Instant::now() + patience;
        for sent in pending {
            let _ = sent.recv_timeout(deadline.saturating_duration_since(Instant::now()));
        }
    }

    fn pending(&self) -> MutexGuard<'_, Vec<mpsc::Receiver<()>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl ModuleContext {
    fn port_lease(&self, live: Arc<()>) -> ManagedPort {
        ManagedPort::new(
            Arc::downgrade(&self.module.ports),
            self.shutdown.clone(),
            live,
        )
    }

    pub(crate) fn configure_module(
        &mut self,
        bindings: Option<ModuleBindings>,
        report_path: Option<PathBuf>,
    ) -> Result<()> {
        if bindings.is_some() {
            self.install_stop_handler()?;
        }
        self.module.bindings = bindings;
        self.module.report_path = report_path;
        self.module.bundle_dir = std::env::var_os(BUNDLE_DIR_ENV).map(PathBuf::from);
        self.module.config_dir = std::env::var_os(CONFIG_DIR_ENV).map(PathBuf::from);
        Ok(())
    }

    pub(crate) fn install_stop_handler(&mut self) -> Result<()> {
        let caps = self.engine.caps();
        anyhow::ensure!(
            caps.query && caps.liveliness && caps.attachment,
            "managed modules require query, liveliness and schema attachments"
        );
        let key = Key::module(&self.domain, Some(&self.id), STOP_CHUNK);
        let reply_key = key.clone();
        let shutdown = self.shutdown.clone();
        let answers = self.module.stop_answers.clone();
        let released: Arc<AtomicBool> = Arc::default();
        let reachable = Reachable {
            released: Arc::clone(&released),
            shutdown: shutdown.clone(),
            ports: Arc::downgrade(&self.module.ports),
            log: tracing::dispatcher::get_default(Clone::clone),
        };
        let responder = self.engine.respond(
            &key,
            Box::new(move |query| {
                let _reachable = &reachable;
                let thread = std::thread::Builder::new().name("reiny-stop-ack".into());
                answers.stop(thread, &shutdown, query, reply_key.clone());
            }),
        )?;
        self.module.stop = Some(StopPort {
            released,
            _responder: responder,
        });
        Ok(())
    }
}
