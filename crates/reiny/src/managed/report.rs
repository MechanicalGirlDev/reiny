//! Shared live-handle reports and legacy readiness publication.

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::PoisonError;

use anyhow::Context;
use reiny_core::bindings::{MODULE_REPORT_VERSION, ModuleReport};

use super::{AdmissionError, Ports};
use crate::contract_io as config;
use crate::engine::{Guard, Key, READY_CHUNK};
use crate::{ModuleContext, Result};

/// This module's announced readiness. Dropping it is the SDK withdrawing readiness itself,
/// after a fault or at the end of the module, which the deployment owner cannot otherwise
/// tell from a lost connection. So it first leaves a mark beside the report, and the owner
/// stops a module that goes on running.
pub(super) struct Announced {
    _token: Guard,
    mark: Option<PathBuf>,
}

impl Announced {
    /// Readiness that leaves a `mark` when withdrawn; `None` without a report to put it beside.
    pub(super) fn new(token: Guard, mark: Option<PathBuf>) -> Self {
        Self {
            _token: token,
            mark,
        }
    }
}

impl Drop for Announced {
    fn drop(&mut self) {
        // The token is a field, so it goes only after this.
        // Appending, as the mark may already say why.
        if let Some(mark) = &self.mark
            && let Err(error) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(mark)
        {
            tracing::warn!(
                path = %mark.display(),
                %error,
                "cannot mark the withdrawal of readiness; the owner will take it for a lost connection"
            );
        }
    }
}

/// The mark beside `report`. The deployment owner looks for it under the same name.
pub(super) fn withdrawal_mark(report: &Path) -> PathBuf {
    let mut mark = report.as_os_str().to_owned();
    mark.push(".withdrawn");
    mark.into()
}

/// Publish `report` at `path` and return where a withdrawal is to be marked.
fn publish_report(path: &Path, report: &ModuleReport) -> Result<PathBuf> {
    let mark = withdrawal_mark(path);
    // A report path can outlive the readiness that left a mark beside it.
    if let Err(error) = std::fs::remove_file(&mark)
        && error.kind() != ErrorKind::NotFound
    {
        return Err(error).with_context(|| format!("removing {}", mark.display()));
    }
    config::write_report(path, report)?;
    Ok(mark)
}

impl ModuleContext {
    /// Write the compiled report and announce readiness after all ports and owned children are live.
    ///
    /// Every declared child must have completed [`super::OwnedChild::wait_ready`]. Losing a child's
    /// readiness or process invalidates this module's readiness and requests shutdown.
    ///
    /// When the SDK withdraws the readiness itself (this context or a port handle is dropped, or
    /// an owned child is lost or ends), a deployment owner stops the process if it does not exit.
    pub fn ready(&self) -> Result<()> {
        let mut ports = self
            .module
            .ports
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // The transport first: its mark must not be removed by the report published below.
        anyhow::ensure!(
            !self.shutdown.is_triggered() && !self.shutdown.is_transport_closed(),
            "module is shutting down"
        );
        if ports.ready.is_some() {
            return Ok(());
        }
        anyhow::ensure!(ports.admission.is_none(), "module admission is prepared");
        anyhow::ensure!(self.engine.caps().liveliness, "ready() requires liveliness");
        let report = self.build_report(&ports)?;
        let mark = match &self.module.report_path {
            Some(path) => Some(publish_report(path, &report)?),
            None => None,
        };
        let token =
            self.engine
                .declare_alive(&Key::module(&self.domain, Some(&self.id), READY_CHUNK))?;
        ports.ready = Some(Announced::new(token, mark));
        Ok(())
    }

    pub(super) fn build_report(&self, ports: &Ports) -> Result<ModuleReport> {
        let mut report = ModuleReport {
            version: MODULE_REPORT_VERSION,
            namespace: self.id.clone(),
            endpoint_namespace: self.endpoint_namespace().to_owned(),
            fingerprint_version: reiny_core::SCHEMA_FINGERPRINT_VERSION,
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
        };
        for (input, registered, reported) in [
            (true, &ports.inputs, &mut report.inputs),
            (false, &ports.outputs, &mut report.outputs),
        ] {
            for (name, port) in registered {
                if port.live.strong_count() == 0 {
                    return Err(AdmissionError::PortUnavailable {
                        input,
                        name: name.clone(),
                    }
                    .into());
                }
                reported.insert(name.clone(), port.contract.clone());
            }
        }
        if let Some(bindings) = &self.module.bindings {
            for name in bindings.children.keys() {
                let child = ports
                    .children
                    .get(name)
                    .ok_or_else(|| anyhow::anyhow!("owned child '{name}' has not been spawned"))?;
                anyhow::ensure!(
                    child.ready && !child.exited,
                    "owned child '{name}' is not live and ready"
                );
                let child_report = child.report.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("owned child '{name}' has no validated report")
                })?;
                report.inputs.extend(child_report.inputs.clone());
                report.outputs.extend(child_report.outputs.clone());
            }
            for (input, declared, reported) in [
                (
                    true,
                    bindings.inputs.keys().collect::<Vec<_>>(),
                    &report.inputs,
                ),
                (
                    false,
                    bindings.outputs.keys().collect::<Vec<_>>(),
                    &report.outputs,
                ),
            ] {
                for name in declared {
                    if !reported.contains_key(name) {
                        return Err(AdmissionError::PortUnavailable {
                            input,
                            name: name.clone(),
                        }
                        .into());
                    }
                }
            }
        }
        Ok(report)
    }
}
