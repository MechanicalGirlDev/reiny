//! Shared live-handle reports and legacy readiness publication.

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::PoisonError;
use std::time::Instant;

use anyhow::Context;
use reiny_core::bindings::{MODULE_REPORT_VERSION, ModuleReport};

use super::{AdmissionError, Ports, files, unmarked};
use crate::contract_io as config;
use crate::engine::{Guard, Key, READY_CHUNK};
use crate::shutdown::Shutdown;
use crate::{ModuleContext, Result};

/// This module's announced readiness. Dropping it is the SDK withdrawing readiness itself,
/// after a fault or at the end of the module, which the deployment owner cannot otherwise
/// tell from a lost connection. So it first leaves a mark beside the report, and the owner
/// stops a module that goes on running. Where the mark cannot be left, the module ends itself.
pub(super) struct Announced {
    _token: Guard,
    mark: Option<(PathBuf, Shutdown)>,
}

impl Announced {
    /// Readiness that leaves a `mark` when withdrawn, or else shuts the module down through
    /// the signal beside it; `None` without a report to put it beside.
    pub(super) fn new(token: Guard, mark: Option<(PathBuf, Shutdown)>) -> Self {
        if let Some((mark, _)) = &mark {
            unmarked::announced(mark);
        }
        Self {
            _token: token,
            mark,
        }
    }
}

impl Drop for Announced {
    fn drop(&mut self) {
        // The token is a field, so it goes only after this.
        if let Some((mark, shutdown)) = &self.mark {
            // Counted also where the mark can be written.
            withdraw(mark, shutdown, unmarked::withdrawn(mark));
        }
    }
}

/// Mark the withdrawal of readiness. Where that cannot be done and `last` says that nobody is
/// ready any more, the module ends itself.
pub(super) fn withdraw(mark: &Path, shutdown: &Shutdown, last: Option<u64>) {
    let withdrawn = Instant::now();
    // The program releases what it holds behind this, so a disk that hangs is left to it.
    let patience = if shutdown.is_triggered() {
        files::WHILE_STOPPING
    } else {
        files::PATIENCE
    };
    let marking = files::start(mark, {
        let mark = mark.to_owned();
        move || files::create(&mark)
    });
    let why = match &marking {
        Ok(result) => match result.recv_timeout(patience) {
            Ok(Ok(())) => return,
            Ok(Err(error)) => error.to_string(),
            Err(_) => "the disk has not answered yet".to_owned(),
        },
        Err(error) => error.to_string(),
    };
    // First: a log that does not drain must not keep it from being started.
    if let Some(last) = last {
        unmarked::end_unless_ready_again(mark, shutdown, last, withdrawn, marking.ok());
    }
    let mark = mark.to_owned();
    let patience = patience.saturating_sub(withdrawn.elapsed());
    files::log_aside(patience, move || {
        tracing::warn!(
            path = %mark.display(),
            error = why,
            "cannot mark the withdrawal of readiness, which the owner would take for a \
             lost connection; if no context of this module is ready and none becomes so, \
             it stops itself in 2 s and is ended 2 s later, or left to the owner if it \
             can be marked then"
        );
    });
}

/// The mark beside `report`. The deployment owner looks for it under the same name.
pub(super) fn withdrawal_mark(report: &Path) -> PathBuf {
    let mut mark = report.as_os_str().to_owned();
    mark.push(".withdrawn");
    mark.into()
}

/// The file beside `mark` whose presence says that the transport closed. The deployment owner
/// looks for it under the same name.
pub(super) fn transport_closed_mark(mark: &Path) -> PathBuf {
    let mut closed = mark.as_os_str().to_owned();
    closed.push(".transport-closed");
    closed.into()
}

/// Publish `report` at `path`.
fn publish_report(path: &Path, report: &ModuleReport) -> Result<()> {
    let mark = withdrawal_mark(path);
    // A report path can outlive the readiness that left a mark beside it.
    for left in [&mark, &transport_closed_mark(&mark)] {
        if let Err(error) = std::fs::remove_file(left)
            && error.kind() != ErrorKind::NotFound
        {
            return Err(error).with_context(|| format!("removing {}", left.display()));
        }
    }
    config::write_report(path, report)
}

impl ModuleContext {
    /// Write the compiled report and announce readiness after all ports and owned children are live.
    ///
    /// Every declared child must have completed [`super::OwnedChild::wait_ready`]. Losing a child's
    /// readiness or process invalidates this module's readiness and requests shutdown.
    ///
    /// When the SDK withdraws the readiness itself (this context or a port handle is dropped, or
    /// an owned child is lost or ends), a deployment owner stops the process if it does not exit.
    /// Where the SDK cannot leave the mark that tells the owner so, it requests shutdown itself
    /// and ends the process, without exit handlers, 2 s later. If the mark can be written at
    /// that last moment, the owner is given 5 s to stop it first, so the process may live
    /// about 9 s from the withdrawal.
    ///
    /// Waits for the disk as long as it takes to write the report, but only 500 ms once shutdown
    /// is requested.
    pub fn ready(&self) -> Result<()> {
        let path = self.module.report_path.as_deref();
        // What has been written to the report file by this call.
        let mut published = None;
        // Whether this call is listed as writing, which a port dropped meanwhile looks at.
        let mut writing = false;
        loop {
            let mut ports = self
                .module
                .ports
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            // Unlisted only under the lock that is then held until the module is announced.
            if std::mem::take(&mut writing) {
                ports.writing.pop();
            }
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
            // Files are written without the lock: a disk that hangs must not keep a port from
            // being released. The ports are looked at again afterwards.
            if let Some(path) = path
                && published.as_ref() != Some(&report)
            {
                // Handed over under the lock, so what marks a lost transport comes after it.
                let mark = withdrawal_mark(path);
                unmarked::handed_over(&mark);
                let publishing = files::start(&mark, {
                    let (path, report) = (path.to_owned(), report.clone());
                    move || publish_report(&path, &report)
                })
                .context("publishing the module report")?;
                ports.writing.push(mark.clone());
                writing = true;
                drop(ports);
                let written = files::wait_unless_stopping(&publishing, &self.shutdown);
                if let Err(error) = written.and_then(|written| written) {
                    self.module
                        .ports
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .writing
                        .pop();
                    // A module that was ready before is left with nobody ready.
                    if !self.shutdown.is_triggered()
                        && let Some(last) = unmarked::abandoned(&mark)
                    {
                        withdraw(&mark, &self.shutdown, Some(last));
                    }
                    return Err(error);
                }
                published = Some(report);
                continue;
            }
            let token = self.engine.declare_alive(&Key::module(
                &self.domain,
                Some(&self.id),
                READY_CHUNK,
            ))?;
            let mark = path.map(|path| (withdrawal_mark(path), self.shutdown.clone()));
            ports.ready = Some(Announced::new(token, mark));
            return Ok(());
        }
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
