//! Manifest-authorized ports and managed readiness.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak, mpsc};
use std::time::{Duration, Instant};

use reiny_core::bindings::{
    EndpointContract, ModuleBindings, PortEndpoint, PortReport, ResponseReport,
};

use crate::deferred_log;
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
pub(crate) use files::{PATIENCE, log_aside};
pub(crate) use owned::exit_now;
mod decision;
mod files;
mod ports;
mod report;
mod stop_request;
mod unmarked;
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
    /// The `--engine` this module was started with, for its owned children.
    pub(crate) configured_engine: Option<String>,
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
        let mut unsupervised = Vec::new();
        for (name, child) in &ports.children {
            if child.kill.send(owned::Termination::Cooperative).is_err() && !child.exited {
                unsupervised.push(name.clone());
            }
        }
        drop(ports);
        if !unsupervised.is_empty() {
            files::log_aside(files::PATIENCE, move || {
                for child in unsupervised {
                    tracing::warn!(
                        child,
                        "owned child supervisor ended before reporting process exit"
                    );
                }
            });
        }
        // Last: the module is no longer ready and its children have been told to stop.
        self.stop_answers.wait(STOP_ANSWER_PATIENCE);
        // What the subscriptions dropped before this still had to say would end with the process.
        deferred_log::flush(LOG_PATIENCE);
    }
}

#[derive(Default)]
struct Ports {
    inputs: BTreeMap<String, Registration>,
    outputs: BTreeMap<String, Registration>,
    children: BTreeMap<String, owned::ChildState>,
    ready: Option<report::Announced>,
    admission: Option<Arc<()>>,
    /// The mark of every `ready` that is writing its report now.
    writing: Vec<PathBuf>,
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
            // A `ready` that is writing is withdrawn here: on a disk that hangs it does not
            // come back, and nothing else would ask the module to stop.
            let writing = ports.writing.first().cloned().filter(|_| !ready);
            if admitted {
                self.shutdown.hosted_event(HostedEvent::ReadinessLost);
            }
            if admitted || ready || writing.is_some() {
                self.shutdown.trigger();
            }
            drop(ports);
            if let Some(mark) = writing {
                report::withdraw(&mark, &self.shutdown, decision::Event::Unannounced);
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
    responder: Arc<Mutex<Responder>>,
    _guard: Guard,
}

impl Drop for StopPort {
    fn drop(&mut self) {
        // Before the guard goes: what follows is the end of the module, not a fault.
        *lock_responder(&self.responder) = Responder::Released;
    }
}

/// Where the callback of the `@stop` responder is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Responder {
    /// `respond` has not returned yet.
    Declaring,
    /// Dropped before `respond` returned: a fault only if it returns `Ok`.
    DroppedEarly,
    Held,
    Released,
}

fn lock_responder(responder: &Mutex<Responder>) -> MutexGuard<'_, Responder> {
    responder.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Held by the callback of the `@stop` responder, so that it is dropped with it.
struct Reachable {
    responder: Arc<Mutex<Responder>>,
    loss: Loss,
}

impl Drop for Reachable {
    fn drop(&mut self) {
        let mut responder = lock_responder(&self.responder);
        match *responder {
            Responder::Declaring => *responder = Responder::DroppedEarly,
            Responder::Held => {
                drop(responder);
                self.loss.act();
            }
            Responder::DroppedEarly | Responder::Released => {}
        }
    }
}

/// What it takes to end a module whose `@stop` responder is gone.
#[derive(Clone)]
struct Loss {
    shutdown: Shutdown,
    ports: Weak<Mutex<Ports>>,
    /// The mark beside the module report, if there is one.
    mark: Option<PathBuf>,
    log: tracing::Dispatch,
}

impl Loss {
    fn act(&self) {
        // A module that is already shutting down may lose its transport: a program may close
        // its session as it winds down.
        if self.shutdown.is_triggered() {
            return;
        }
        self.shutdown.note_transport_closed();
        // On a thread of its own: this one is the engine's, the mark is a file and the log is
        // the program's.
        let loss = self.clone();
        let (marked, marking) = mpsc::sync_channel::<()>(0);
        let report = std::thread::Builder::new()
            .name("reiny-transport".into())
            .spawn(move || loss.report(marked));
        // Without the thread the shutdown stands; the mark is missing then.
        drop(report);
        let _ = marking.recv_timeout(files::PATIENCE);
        self.shutdown.close_transport();
    }

    /// `marked` is dropped once the reason can be read, which ends the wait in [`act`](Self::act).
    fn report(&self, marked: mpsc::SyncSender<()>) {
        // Withdrawn as after any fault, so that a deployment owner sees one. The lock is let go
        // before anything is written: a disk that hangs must not keep a program from releasing
        // its ports. A `ready` that held it has published, and a later one is refused, so none
        // removes the mark.
        let withdrawn = self.ports.upgrade().map(|ports| {
            let mut ports = ports.lock().unwrap_or_else(PoisonError::into_inner);
            (ports.admission.take(), ports.ready.take())
        });
        // The reason is the name of an empty file of its own: a disk that takes no data often
        // still takes a name, and a name is never half written. The mark itself is for every
        // owner, and is there also when this module was never ready.
        // Waited for only so long, so that a disk that hangs does not keep the token.
        let failed = self.mark.as_deref().and_then(|mark| {
            let path = mark.to_owned();
            let marking = files::start(mark, move || {
                let why = std::fs::File::create(report::transport_closed_mark(&path));
                let marked = files::create(&path);
                why.map(drop).and(marked)
            });
            match marking.map(|marking| marking.recv_timeout(files::PATIENCE)) {
                Ok(Ok(marked)) => marked.err().map(|error| error.to_string()),
                Ok(Err(_)) => Some("the disk does not answer".to_owned()),
                Err(error) => Some(error.to_string()),
            }
        });
        drop(withdrawn);
        let said = format!(
            "{TRANSPORT_CLOSED}: the engine dropped the responder of `@stop`, so this module can \
             no longer be reached or stopped; shutting down"
        );
        // A program under Python or C has no log subscriber, and may exit as soon as the wait
        // is over: the line goes out first, as it is.
        if self.log.is::<tracing::subscriber::NoSubscriber>() {
            use std::io::Write;
            let unmarked = failed.map_or_else(String::new, |error| {
                format!(" (cannot mark why readiness was withdrawn: {error})")
            });
            let _ = writeln!(std::io::stderr(), "reiny: {said}{unmarked}");
            drop(marked);
            return;
        }
        drop(marked);
        tracing::dispatcher::with_default(&self.log, || {
            tracing::error!("{said}");
            if let Some(error) = failed {
                tracing::warn!(%error, "cannot mark why readiness was withdrawn");
            }
        });
    }
}

/// How long the end of a module waits for log lines that are still to be written.
const LOG_PATIENCE: Duration = Duration::from_millis(500);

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
            deferred_log::write(move || tracing::warn!(%error, "stop acknowledgement failed"));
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
        // Before the stop handler, which marks beside the report.
        self.module.report_path = report_path;
        if bindings.is_some() {
            self.install_stop_handler()?;
        }
        self.module.bindings = bindings;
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
        let state = Arc::new(Mutex::new(Responder::Declaring));
        let loss = Loss {
            shutdown: shutdown.clone(),
            ports: Arc::downgrade(&self.module.ports),
            mark: self
                .module
                .report_path
                .as_deref()
                .map(report::withdrawal_mark),
            log: tracing::dispatcher::get_default(Clone::clone),
        };
        let reachable = Reachable {
            responder: Arc::clone(&state),
            loss: loss.clone(),
        };
        let spawned = std::env::var(stop_request::SPAWNED_ENV).ok();
        let guard = self.engine.respond(
            &key,
            Box::new(move |query| {
                let _reachable = &reachable;
                let thread = std::thread::Builder::new().name("reiny-stop-ack".into());
                if stop_request::is_for_an_earlier_process(spawned.as_deref(), query.payload()) {
                    stop_request::ignore(thread, query, reply_key.clone());
                    return;
                }
                answers.stop(thread, &shutdown, query, reply_key.clone());
            }),
        )?;
        let dropped_early = {
            let mut responder = lock_responder(&state);
            let dropped_early = *responder == Responder::DroppedEarly;
            *responder = Responder::Held;
            dropped_early
        };
        self.module.stop = Some(StopPort {
            responder: state,
            _guard: guard,
        });
        if dropped_early {
            loss.act();
        }
        Ok(())
    }
}
