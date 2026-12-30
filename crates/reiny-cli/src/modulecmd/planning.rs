use super::{
    BTreeMap, DeploymentClient, DeploymentPlan, IsTerminal, Path, Result, Serialize, print_json,
};
use anyhow::Context as _;

pub(crate) fn plan(path: &Path, update: bool, json: bool) -> Result<()> {
    let plan = DeploymentPlan::load(path, update)?;
    crate::control::ensure_watchable(plan.engine.as_deref())?;
    let reported = report(&plan, json);
    if update {
        // Whatever fails now, the revisions have been taken.
        reported.context("the lock file of the Git modules has been written")
    } else {
        reported
    }
}

fn report(plan: &DeploymentPlan, json: bool) -> Result<()> {
    let current = DeploymentClient::find(&plan.workspace_path(""))?
        .map(|client| client.status())
        .transpose()?;
    if let Some(current) = &current {
        anyhow::ensure!(
            current.deployment == plan.deployment && current.domain == plan.domain,
            "stop the existing owner before changing deployment or domain"
        );
    }
    let changes = planned_changes(plan, current.as_ref());
    if json {
        print_json(&PlanView {
            declaration: plan,
            changes: &changes,
        })?;
    } else {
        result!("deployment {} (domain {})", plan.deployment, plan.domain);
        for (namespace, binary, builds, bindings) in plan.native_processes() {
            let preparation = if builds {
                "check declared build"
            } else {
                "verify installed binary"
            };
            result!("  {namespace}: {binary} — {preparation}");
            for (port, input) in &bindings.inputs {
                let routes = plan
                    .routes_to(namespace, port)
                    .map(|route| {
                        let via = route
                            .via
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>();
                        if via.is_empty() {
                            route.source.to_string()
                        } else {
                            format!("{} via {}", route.source, via.join(" <- "))
                        }
                    })
                    .collect::<Vec<_>>();
                result!(
                    "    in.{port}: {} <- {}",
                    input.contract.type_name,
                    routes.join(", ")
                );
            }
            for (port, output) in &bindings.outputs {
                result!(
                    "    out.{port}: {} {:?}",
                    output.contract.type_name,
                    output.contract.kind
                );
            }
        }
        for (address, source) in plan.resource_origins() {
            result!("  artifact {address} ← {}", source.display());
        }
        for (name, binary) in plan.host_executables() {
            result!("  host {name}: {binary}");
        }
        for (namespace, factory, revision, host) in plan.component_placements() {
            result!("  {namespace}: {factory}@{revision} on {host}");
        }
        for change in &changes {
            result!("  {}: {}", change.action, change.namespace);
        }
        print_flow(plan)?;
    }
    Ok(())
}

fn planned_changes(
    plan: &DeploymentPlan,
    current: Option<&reiny_launch::DeploymentStatus>,
) -> Vec<PlannedChange> {
    let mut changes = Vec::new();
    for (namespace, _, builds, _) in plan.native_processes() {
        let active = current
            .and_then(|state| state.modules.get(namespace))
            .is_some_and(|module| module.pid.is_some());
        changes.push(PlannedChange {
            namespace: namespace.to_owned(),
            action: if !active {
                "create"
            } else if builds {
                "prepare_and_compare"
            } else {
                "verify_and_compare"
            },
        });
    }
    for (namespace, _, _, _) in plan.component_placements() {
        let active = current
            .and_then(|state| state.components.get(namespace))
            .and_then(|instance| current?.component_hosts.get(&instance.host))
            .is_some_and(|host| host.pid.is_some());
        changes.push(PlannedChange {
            namespace: namespace.to_owned(),
            action: if active {
                "prepare_and_compare"
            } else {
                "create"
            },
        });
    }
    if let Some(current) = current {
        for (namespace, module) in &current.modules {
            if module.pid.is_some()
                && !plan
                    .native_processes()
                    .any(|(planned, ..)| planned == namespace)
            {
                changes.push(PlannedChange {
                    namespace: namespace.clone(),
                    action: "remove",
                });
            }
        }
        for namespace in current.components.keys() {
            if !plan
                .component_placements()
                .any(|(planned, ..)| planned == namespace)
            {
                changes.push(PlannedChange {
                    namespace: namespace.clone(),
                    action: "remove",
                });
            }
        }
    }
    changes
}

fn print_flow(plan: &DeploymentPlan) -> Result<()> {
    let namespaces: Vec<_> = plan
        .native_processes()
        .map(|(namespace, ..)| namespace)
        .chain(plan.component_placements().map(|(namespace, ..)| namespace))
        .collect();
    let indices: BTreeMap<_, _> = namespaces
        .iter()
        .enumerate()
        .map(|(index, namespace)| (*namespace, index))
        .collect();
    let mut connections: BTreeMap<(String, String, String, Option<String>), Vec<usize>> =
        BTreeMap::new();
    for (source, contract, destination) in plan.module_flows() {
        let index = indices[destination];
        let subscribers = connections
            .entry((
                source.namespace.clone(),
                source.name.clone(),
                contract.type_name.clone(),
                contract.response.clone(),
            ))
            .or_default();
        if !subscribers.contains(&index) {
            subscribers.push(index);
        }
    }
    let edges: Vec<_> = connections
        .into_iter()
        .map(|((source, port, ty, reply), clients)| {
            let server = vec![indices[source.as_str()]];
            let (pubs, subs) = if reply.is_some() {
                (clients, server)
            } else {
                (server, clients)
            };
            crate::flowart::Edge {
                ty: format!("{port}: {ty}"),
                pubs,
                subs,
                reply,
            }
        })
        .collect();
    let prefix = format!("{}/", plan.deployment);
    let names: Vec<_> = namespaces
        .iter()
        .map(|namespace| {
            namespace
                .strip_prefix(&prefix)
                .unwrap_or(namespace)
                .to_string()
        })
        .collect();
    let color = std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none();
    for line in crate::flowart::render(&names, &edges, color) {
        result!("{line}");
    }
    Ok(())
}

#[derive(Serialize)]
struct PlannedChange {
    namespace: String,
    action: &'static str,
}

#[derive(Serialize)]
struct PlanView<'a> {
    #[serde(flatten)]
    declaration: &'a DeploymentPlan,
    changes: &'a [PlannedChange],
}
