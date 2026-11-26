//! Observations distinguish host process ownership from local task completion.

use std::collections::BTreeMap;

use reiny_core::host_protocol::HostPhase;

use super::super::{ComponentHostStatus, ComponentStatus, DeploymentStatus, PreparedDeployment};

pub(in crate::deployment) fn install(
    desired: &PreparedDeployment,
    deployment: &mut DeploymentStatus,
) {
    deployment.component_hosts = desired
        .component_hosts
        .iter()
        .map(|(name, host)| {
            (
                name.clone(),
                ComponentHostStatus {
                    pid: None,
                    generation: 0,
                    graph_generation: 0,
                    desired_fingerprint: host.fingerprint.clone(),
                    phase: HostPhase::Authenticating,
                    error: None,
                    failure: None,
                    outcome: None,
                    exit: None,
                    cleanup_errors: Vec::new(),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    deployment.components = desired
        .components
        .iter()
        .map(|component| {
            (
                component.namespace.clone(),
                ComponentStatus {
                    host: component.host.clone(),
                    desired_fingerprint: component.fingerprint.clone(),
                    phase: HostPhase::Authenticating,
                    report: None,
                    error: None,
                },
            )
        })
        .collect();
}

pub(super) fn phase(deployment: &mut DeploymentStatus, host: &str, phase: HostPhase) {
    if let Some(status) = deployment.component_hosts.get_mut(host) {
        status.phase = phase;
    }
    for status in deployment
        .components
        .values_mut()
        .filter(|status| status.host == host)
    {
        status.phase = phase;
    }
}
