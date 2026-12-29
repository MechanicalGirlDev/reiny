//! Context-bound admission leases; all transitions share the port registry lock.

use std::sync::{Arc, Mutex, PoisonError, Weak};

use reiny_core::bindings::{ModuleBindings, ModuleReport};
use tokio::sync::watch;

use super::{AdmissionError, HostedEvent, Ports};
use crate::contract_io as config;
use crate::engine::{Key, READY_CHUNK};
use crate::shutdown::{Shutdown, StopHook};
use crate::{ModuleContext, validate_segment};

pub(crate) struct HostedOptions {
    pub domain: String,
    pub bindings: ModuleBindings,
    pub config: Option<toml::Table>,
    pub engine: Arc<dyn crate::engine::Engine>,
}

pub(crate) struct PreparedAdmission {
    ports: Weak<Mutex<Ports>>,
    generation: Arc<()>,
    report: ModuleReport,
}

impl PreparedAdmission {
    pub(crate) fn report(&self) -> &ModuleReport {
        &self.report
    }
}

impl Drop for PreparedAdmission {
    fn drop(&mut self) {
        if let Some(ports) = self.ports.upgrade() {
            let mut ports = ports.lock().unwrap_or_else(PoisonError::into_inner);
            if ports
                .admission
                .as_ref()
                .is_some_and(|generation| Arc::ptr_eq(generation, &self.generation))
            {
                ports.admission = None;
                ports.ready = None;
            }
        }
    }
}

pub(crate) struct ReadyAdmission {
    _prepared: PreparedAdmission,
}

impl ModuleContext {
    pub(crate) async fn open_hosted(options: HostedOptions) -> Result<Self, AdmissionError> {
        validate_segment("hosted domain", &options.domain)
            .map_err(|error| AdmissionError::InvalidIdentity(error.to_string()))?;
        config::validate_namespace(&options.bindings.namespace)
            .map_err(|error| AdmissionError::InvalidIdentity(error.to_string()))?;
        options
            .bindings
            .validate()
            .map_err(|error| AdmissionError::InvalidBindings(error.to_string()))?;
        if !options.bindings.children.is_empty() || !options.bindings.executables.is_empty() {
            return Err(AdmissionError::UnsupportedHostedBindings);
        }
        if !options.engine.caps().liveliness {
            return Err(AdmissionError::NoLiveliness);
        }
        let mut context = Self::new(
            options.engine,
            options.bindings.namespace.clone(),
            options.domain,
            Shutdown::hosted(),
            options.config,
            Vec::new(),
        )
        .await
        .map_err(|error| AdmissionError::Transport(error.to_string()))?;
        context.shutdown.hold_sends(&options.bindings.namespace);
        context
            .install_stop_handler()
            .map_err(|error| AdmissionError::Transport(error.to_string()))?;
        context.module.bindings = Some(options.bindings);
        Ok(context)
    }

    /// The component's `run` is admitted: its ports may send from now on.
    pub(crate) fn release_sends(&self) {
        self.shutdown.release_sends();
    }

    pub(crate) fn attach_step_gate(&self, gate: Arc<dyn StopHook>) {
        self.shutdown.attach_step_gate(gate);
    }

    pub(crate) fn hosted_events(&self) -> watch::Receiver<Option<HostedEvent>> {
        self.shutdown.hosted_events()
    }

    pub(crate) fn prepare_admission(
        &self,
    ) -> std::result::Result<super::PreparedAdmission, AdmissionError> {
        let mut ports = self
            .module
            .ports
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let bindings = self
            .module
            .bindings
            .as_ref()
            .ok_or(AdmissionError::MissingBindings)?;
        if !bindings.children.is_empty() || !bindings.executables.is_empty() {
            return Err(AdmissionError::UnsupportedHostedBindings);
        }
        if self.shutdown.is_triggered() {
            return Err(AdmissionError::ShuttingDown);
        }
        if ports.ready.is_some() {
            return Err(AdmissionError::AlreadyReady);
        }
        if ports.admission.is_some() {
            return Err(AdmissionError::AlreadyPrepared);
        }
        if !self.engine.caps().liveliness {
            return Err(AdmissionError::NoLiveliness);
        }
        let report = self.build_report(&ports).map_err(|error| {
            error
                .downcast::<AdmissionError>()
                .unwrap_or_else(|error| AdmissionError::Transport(error.to_string()))
        })?;
        let generation = Arc::new(());
        ports.admission = Some(Arc::clone(&generation));
        Ok(PreparedAdmission {
            ports: Arc::downgrade(&self.module.ports),
            generation,
            report,
        })
    }

    pub(crate) fn commit_admission(
        &self,
        prepared: PreparedAdmission,
    ) -> std::result::Result<super::ReadyAdmission, AdmissionError> {
        if !Weak::ptr_eq(&prepared.ports, &Arc::downgrade(&self.module.ports)) {
            return Err(AdmissionError::ForeignTicket);
        }
        let mut ports = self
            .module
            .ports
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !ports
            .admission
            .as_ref()
            .is_some_and(|generation| Arc::ptr_eq(generation, &prepared.generation))
        {
            return Err(AdmissionError::StaleTicket);
        }
        if self.shutdown.is_triggered() {
            return Err(AdmissionError::ShuttingDown);
        }
        let report = self.build_report(&ports).map_err(|error| {
            error
                .downcast::<AdmissionError>()
                .unwrap_or_else(|error| AdmissionError::Transport(error.to_string()))
        })?;
        if report != prepared.report {
            return Err(AdmissionError::StaleTicket);
        }
        let token = self
            .engine
            .declare_alive(&Key::module(&self.domain, Some(&self.id), READY_CHUNK))
            .map_err(|error| AdmissionError::Transport(error.to_string()))?;
        // A hosted component reports over the host protocol: there is no report to mark.
        ports.ready = Some(super::report::Announced::new(token, None));
        drop(ports);
        Ok(ReadyAdmission {
            _prepared: prepared,
        })
    }
}
