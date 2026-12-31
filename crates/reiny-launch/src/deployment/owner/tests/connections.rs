//! What the owner does when connected modules report schemas that differ.

use serde_json::{Value, json};

use super::failed_starts::{Deployment, EXIT_WHEN_TOLD, STAY_UP};
use super::*;
use crate::FailurePolicy;

struct AlwaysReady;

impl ModuleObserver for AlwaysReady {
    fn ready(&self, _namespace: &str) -> Result<bool> {
        Ok(true)
    }

    fn request_stop(&self, _namespace: &str) -> Result<()> {
        Ok(())
    }
}

/// Modules named after the first, `module`, which each test wires as it needs.
struct Graph(Deployment);

impl Graph {
    fn start(others: &[&str]) -> Result<Self> {
        let others: Vec<_> = others.iter().map(|name| (*name, STAY_UP)).collect();
        let mut deployment = Deployment::start_beside(STAY_UP, &others)?;
        deployment.owner.observer = &AlwaysReady;
        Ok(Self(deployment))
    }

    fn namespace(&self, module: &str) -> String {
        format!("{}/{module}", self.0.owner.desired.deployment)
    }

    /// The desired plan with `module` added when it is not part of it yet.
    fn plan_with(&self, module: &str) -> PreparedDeployment {
        let mut plan = self.0.owner.desired.clone();
        let namespace = self.namespace(module);
        if !plan.nodes.iter().any(|node| node.namespace == namespace) {
            let mut node = plan.nodes[0].clone();
            node.namespace.clone_from(&namespace);
            node.bindings.namespace.clone_from(&namespace);
            node.bindings.endpoint_namespace = namespace;
            node.bindings.inputs.clear();
            node.bindings.outputs.clear();
            plan.nodes.push(node);
        }
        plan
    }

    fn publishes(&self, plan: &mut PreparedDeployment, module: &str) -> Result<()> {
        let namespace = self.namespace(module);
        for node in plan
            .nodes
            .iter_mut()
            .filter(|node| node.namespace == namespace)
        {
            node.bindings.outputs.insert(
                "value".into(),
                serde_json::from_value(json!({ "contract": { "type": "t.Value" } }))?,
            );
        }
        Ok(())
    }

    fn subscribes(&self, plan: &mut PreparedDeployment, module: &str, source: &str) -> Result<()> {
        let namespace = self.namespace(module);
        for node in plan
            .nodes
            .iter_mut()
            .filter(|node| node.namespace == namespace)
        {
            node.bindings.inputs.insert(
                "value".into(),
                serde_json::from_value(json!({
                    "contract": { "type": "t.Value" },
                    "sources": [{ "namespace": self.namespace(source), "port": "value" }],
                }))?,
            );
        }
        Ok(())
    }

    /// Apply the desired plan again, unchanged.
    fn apply_again(&mut self) -> Result<()> {
        let plan = self.0.owner.desired.clone();
        self.0.owner.apply(plan)
    }

    /// Kill the process of `module` and let the owner see that it is gone.
    fn crash(&mut self, module: &str) -> Result<()> {
        let namespace = self.namespace(module);
        let pid = self.pid(module).context("running module")?;
        let killed = std::process::Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status()?;
        ensure!(killed.success(), "killing {module}");
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.0.owner.children.contains_key(&namespace) {
            ensure!(Instant::now() < deadline, "{module} did not exit");
            std::thread::sleep(Duration::from_millis(5));
            self.0.owner.observe()?;
        }
        Ok(())
    }

    /// Add `source` to the input `module` already has.
    fn also_subscribes(
        &self,
        plan: &mut PreparedDeployment,
        module: &str,
        source: &str,
    ) -> Result<()> {
        let address: reiny_core::bindings::EndpointAddress = serde_json::from_value(json!({
            "namespace": self.namespace(source), "port": "value",
        }))?;
        let namespace = self.namespace(module);
        for node in plan.nodes.iter_mut().filter(|n| n.namespace == namespace) {
            for input in node.bindings.inputs.values_mut() {
                input.sources.push(address.clone());
            }
        }
        Ok(())
    }

    /// Deliver the report of `module`, compiled with `schema`, and let the owner see it.
    fn reports(&mut self, module: &str, schema: u64) -> Result<()> {
        let namespace = self.namespace(module);
        let owner = &mut self.0.owner;
        let node = owner
            .desired
            .nodes
            .iter()
            .find(|node| node.namespace == namespace)
            .context("desired module")?;
        let port = |endpoint: Value| {
            json!({
                "endpoint": endpoint, "type": "t.Value", "schema": schema,
                "contract": { "type": "t.Value" }, "response": null,
            })
        };
        let mut inputs = serde_json::Map::new();
        for (name, input) in &node.bindings.inputs {
            let endpoint = json!({ "direction": "input", "sources": input.sources });
            inputs.insert(name.clone(), port(endpoint));
        }
        let mut outputs = serde_json::Map::new();
        for name in node.bindings.outputs.keys() {
            let endpoint = json!({
                "direction": "output",
                "address": { "namespace": namespace, "port": name },
            });
            outputs.insert(name.clone(), port(endpoint));
        }
        let report: ModuleReport = serde_json::from_value(json!({
            "version": reiny_core::bindings::MODULE_REPORT_VERSION,
            "engine": "zenoh",
            "fingerprint_version": reiny_core::SCHEMA_FINGERPRINT_VERSION,
            "namespace": namespace, "endpoint_namespace": namespace,
            "inputs": inputs, "outputs": outputs,
        }))?;
        let generation = owner.status.modules[&namespace].generation;
        let directory = owner.launcher.directory(generation);
        atomic_json(&directory.join("report.json"), &report)?;
        owner.observe()
    }

    fn pid(&self, module: &str) -> Option<u32> {
        self.0.owner.status.modules[&self.namespace(module)].pid
    }

    /// `module` is stopped, `Failed` with the schema error, and stays so.
    #[track_caller]
    fn assert_rejected(&mut self, module: &str) -> Result<()> {
        self.0.owner.observe()?;
        let namespace = self.namespace(module);
        let status = &self.0.owner.status.modules[&namespace];
        assert_eq!(status.phase, DeploymentPhase::Failed, "{status:?}");
        assert_eq!(status.pid, None);
        let error = status.error.as_deref().unwrap_or_default();
        assert!(error.contains("schema mismatch"), "{error}");
        assert!(!self.0.owner.retries.contains_key(&namespace));
        assert!(!self.0.owner.children.contains_key(&namespace));
        Ok(())
    }

    #[track_caller]
    fn assert_everything_stopped(&self, phase: DeploymentPhase) {
        assert!(self.0.owner.children.is_empty());
        assert_eq!(self.0.owner.status.phase, phase);
    }
}

/// `module` publishes and is ready, as after a first apply.
fn producing() -> Result<Graph> {
    let mut graph = Graph::start(&[])?;
    let mut plan = graph.0.owner.desired.clone();
    graph.publishes(&mut plan, "module")?;
    graph.0.owner.desired = plan;
    graph.reports("module", 1)?;
    assert_eq!(graph.0.owner.status.phase, DeploymentPhase::Ready);
    Ok(graph)
}

/// `module` publishes and a `bystander` without connections runs beside it.
fn producing_beside_a_bystander() -> Result<Graph> {
    let mut graph = Graph::start(&["bystander"])?;
    let mut plan = graph.0.owner.desired.clone();
    graph.publishes(&mut plan, "module")?;
    graph.0.owner.desired = plan;
    graph.reports("module", 1)?;
    graph.reports("bystander", 1)?;
    assert_eq!(graph.0.owner.status.phase, DeploymentPhase::Ready);
    Ok(graph)
}

/// `module` subscribes to `producer`, and both have been checked against each other.
fn connected_to_a_producer() -> Result<Graph> {
    let mut graph = Graph::start(&["producer", "bystander"])?;
    let mut plan = graph.0.owner.desired.clone();
    graph.publishes(&mut plan, "producer")?;
    graph.subscribes(&mut plan, "module", "producer")?;
    graph.0.owner.desired = plan;
    graph.reports("producer", 1)?;
    graph.reports("module", 1)?;
    graph.reports("bystander", 1)?;
    assert_eq!(graph.0.owner.status.phase, DeploymentPhase::Ready);
    Ok(graph)
}

/// Apply a new version of `module` whose report is still to come.
fn change(graph: &mut Graph, module: &str) -> Result<()> {
    let namespace = graph.namespace(module);
    let mut plan = graph.0.owner.desired.clone();
    for node in plan.nodes.iter_mut().filter(|n| n.namespace == namespace) {
        node.fingerprint = "changed".into();
    }
    graph.0.owner.apply(plan)
}

fn apply_consumers(graph: &mut Graph, consumers: &[&str]) -> Result<()> {
    for consumer in consumers {
        let mut plan = graph.plan_with(consumer);
        graph.subscribes(&mut plan, consumer, "module")?;
        graph.0.owner.desired.nodes = plan.nodes;
    }
    let plan = graph.0.owner.desired.clone();
    // The owner has not been told about the new modules yet.
    graph.0.owner.desired.nodes.truncate(1);
    graph.0.owner.apply(plan)
}

#[test]
fn an_added_consumer_with_another_schema_is_stopped_alone() -> Result<()> {
    let mut graph = producing()?;
    let producer = graph.pid("module");
    apply_consumers(&mut graph, &["consumer"])?;
    graph.reports("consumer", 2)?;
    graph.assert_rejected("consumer")?;
    assert_eq!(graph.pid("module"), producer);
    assert_eq!(graph.0.owner.status.phase, DeploymentPhase::Degraded);
    graph.0.owner.stop_all()
}

#[test]
fn every_mismatched_connection_is_handled() -> Result<()> {
    let mut graph = producing()?;
    let producer = graph.pid("module");
    apply_consumers(&mut graph, &["first", "second"])?;
    // Both reports are on disk before the owner sees either mismatch.
    graph.0.owner.observer = &NoProcesses;
    graph.reports("first", 2)?;
    graph.reports("second", 3)?;
    graph.0.owner.observer = &AlwaysReady;
    graph.assert_rejected("first")?;
    graph.assert_rejected("second")?;
    assert_eq!(graph.pid("module"), producer);
    graph.0.owner.stop_all()
}

#[test]
fn a_mismatch_is_handled_while_another_module_has_not_reported() -> Result<()> {
    let mut graph = producing()?;
    let producer = graph.pid("module");
    let silent = graph.plan_with("silent");
    graph.0.owner.apply(silent)?;
    let mut plan = graph.plan_with("consumer");
    graph.subscribes(&mut plan, "consumer", "module")?;
    graph.0.owner.apply(plan)?;
    graph.reports("consumer", 2)?;
    graph.assert_rejected("consumer")?;
    assert_eq!(graph.pid("module"), producer);
    assert!(graph.pid("silent").is_some());
    graph.0.owner.stop_all()
}

#[test]
fn a_changed_producer_is_stopped_and_the_kept_consumer_stays() -> Result<()> {
    let mut graph = Graph::start(&["producer"])?;
    let mut plan = graph.0.owner.desired.clone();
    graph.publishes(&mut plan, "producer")?;
    graph.subscribes(&mut plan, "module", "producer")?;
    graph.0.owner.desired = plan.clone();
    graph.reports("producer", 1)?;
    graph.reports("module", 1)?;
    let consumer = graph.pid("module");
    let producer = graph.namespace("producer");
    for node in plan.nodes.iter_mut().filter(|n| n.namespace == producer) {
        node.fingerprint = "changed".into();
    }
    graph.0.owner.apply(plan)?;
    graph.reports("producer", 2)?;
    graph.assert_rejected("producer")?;
    assert_eq!(graph.pid("module"), consumer);
    graph.0.owner.stop_all()
}

#[test]
fn a_module_that_never_reported_is_not_kept_by_repeating_apply() -> Result<()> {
    let mut graph = producing()?;
    let producer = graph.pid("module");
    apply_consumers(&mut graph, &["consumer"])?;
    graph.apply_again()?;
    graph.apply_again()?;
    graph.reports("consumer", 2)?;
    graph.assert_rejected("consumer")?;
    assert_eq!(graph.pid("module"), producer);
    graph.0.owner.stop_all()
}

#[test]
fn a_rejected_module_is_not_kept_by_repeating_apply() -> Result<()> {
    let mut graph = producing()?;
    let producer = graph.pid("module");
    apply_consumers(&mut graph, &["consumer"])?;
    graph.reports("consumer", 2)?;
    graph.assert_rejected("consumer")?;
    graph.apply_again()?;
    graph.apply_again()?;
    graph.reports("consumer", 2)?;
    graph.assert_rejected("consumer")?;
    assert_eq!(graph.pid("module"), producer);
    graph.0.owner.stop_all()
}

#[test]
fn a_restarting_module_stays_kept_over_repeated_applies() -> Result<()> {
    let mut graph = producing()?;
    graph.crash("module")?;
    apply_consumers(&mut graph, &["consumer"])?;
    graph.apply_again()?;
    graph.apply_again()?;
    let producer = graph.pid("module");
    graph.reports("consumer", 2)?;
    graph.reports("module", 1)?;
    graph.assert_rejected("consumer")?;
    assert_eq!(graph.pid("module"), producer);
    graph.0.owner.stop_all()
}

#[test]
fn modules_that_never_reported_are_both_stopped_without_the_others() -> Result<()> {
    let mut graph = producing()?;
    let bystander = graph.pid("module");
    let mut plan = graph.plan_with("source");
    graph.publishes(&mut plan, "source")?;
    graph.0.owner.apply(plan)?;
    let mut plan = graph.plan_with("sink");
    graph.subscribes(&mut plan, "sink", "source")?;
    graph.0.owner.apply(plan)?;
    graph.apply_again()?;
    graph.reports("source", 1)?;
    graph.reports("sink", 2)?;
    graph.assert_rejected("source")?;
    graph.assert_rejected("sink")?;
    assert_eq!(graph.pid("module"), bystander);
    graph.0.owner.stop_all()
}

#[test]
fn suspend_deployment_still_stops_every_module() -> Result<()> {
    let mut graph = producing()?;
    graph.0.owner.desired.nodes[0].run.on_failure = FailurePolicy::SuspendDeployment;
    apply_consumers(&mut graph, &["consumer"])?;
    graph.reports("consumer", 2)?;
    graph.assert_everything_stopped(DeploymentPhase::Suspended);
    Ok(())
}

#[test]
fn a_mismatch_without_a_repeated_apply_stops_every_module() -> Result<()> {
    let mut graph = Graph::start(&["consumer"])?;
    let mut plan = graph.0.owner.desired.clone();
    graph.publishes(&mut plan, "module")?;
    graph.subscribes(&mut plan, "consumer", "module")?;
    graph.0.owner.desired = plan;
    graph.reports("module", 1)?;
    graph.reports("consumer", 2)?;
    graph.assert_everything_stopped(DeploymentPhase::Failed);
    Ok(())
}

/// Both ends report during the first desired state, which stops nothing before all
/// are ready; a second `apply` then must not count the consumer as checked.
#[test]
fn a_consumer_that_failed_the_check_is_stopped_alone_by_a_second_apply() -> Result<()> {
    let mut graph = Graph::start(&["consumer", "silent"])?;
    let mut plan = graph.0.owner.desired.clone();
    graph.publishes(&mut plan, "module")?;
    graph.subscribes(&mut plan, "consumer", "module")?;
    graph.0.owner.desired = plan;
    graph.reports("module", 1)?;
    graph.reports("consumer", 2)?;
    let producer = graph.pid("module");
    graph.apply_again()?;
    graph.assert_rejected("consumer")?;
    assert_eq!(graph.pid("module"), producer);
    assert!(graph.pid("silent").is_some());
    graph.0.owner.stop_all()
}

#[test]
fn a_consumer_never_checked_while_its_source_restarted_is_stopped_alone() -> Result<()> {
    let mut graph = producing_beside_a_bystander()?;
    let bystander = graph.pid("bystander");
    graph.crash("module")?;
    apply_consumers(&mut graph, &["consumer"])?;
    graph.reports("consumer", 2)?;
    graph.apply_again()?;
    let producer = graph.pid("module");
    graph.reports("module", 1)?;
    graph.assert_rejected("consumer")?;
    assert_eq!(graph.pid("module"), producer);
    assert_eq!(graph.pid("bystander"), bystander);
    graph.0.owner.stop_all()
}

#[test]
fn a_checked_consumer_stays_kept_when_it_restarts_beside_a_changed_producer() -> Result<()> {
    let mut graph = connected_to_a_producer()?;
    change(&mut graph, "producer")?;
    graph.crash("module")?;
    graph.apply_again()?;
    graph.reports("module", 1)?;
    let consumer = graph.pid("module");
    graph.apply_again()?;
    graph.reports("producer", 2)?;
    graph.assert_rejected("producer")?;
    assert_eq!(graph.pid("module"), consumer);
    graph.0.owner.stop_all()
}

#[test]
fn a_consumer_is_checked_only_when_every_source_passed() -> Result<()> {
    let mut graph = producing_beside_a_bystander()?;
    let bystander = graph.pid("bystander");
    let mut plan = graph.plan_with("second");
    graph.publishes(&mut plan, "second")?;
    graph.0.owner.apply(plan)?;
    let mut plan = graph.plan_with("consumer");
    graph.subscribes(&mut plan, "consumer", "module")?;
    graph.also_subscribes(&mut plan, "consumer", "second")?;
    graph.0.owner.apply(plan)?;
    graph.reports("consumer", 1)?;
    graph.apply_again()?;
    graph.reports("second", 2)?;
    graph.assert_rejected("second")?;
    graph.assert_rejected("consumer")?;
    assert_eq!(graph.pid("bystander"), bystander);
    graph.0.owner.stop_all()
}

/// A module without inputs that was given up has to report again to be kept.
#[test]
fn a_producer_that_was_down_is_not_kept_by_repeating_apply() -> Result<()> {
    let mut graph = producing_beside_a_bystander()?;
    let bystander = graph.pid("bystander");
    graph.0.owner.desired.nodes[0].run.restart = RestartPolicy::Manual;
    graph.crash("module")?;
    graph.apply_again()?;
    apply_consumers_beside(&mut graph, "consumer")?;
    graph.reports("consumer", 2)?;
    graph.reports("module", 1)?;
    graph.assert_rejected("module")?;
    graph.assert_rejected("consumer")?;
    assert_eq!(graph.pid("bystander"), bystander);
    graph.0.owner.stop_all()
}

fn apply_consumers_beside(graph: &mut Graph, consumer: &str) -> Result<()> {
    let mut plan = graph.plan_with(consumer);
    graph.subscribes(&mut plan, consumer, "module")?;
    graph.0.owner.apply(plan)
}

/// Both ends checked earlier, then one restarts with another schema.
fn kept_modules_that_mismatch() -> Result<Graph> {
    let mut graph = producing()?;
    apply_consumers(&mut graph, &["consumer"])?;
    graph.reports("consumer", 1)?;
    let silent = graph.plan_with("silent");
    graph.0.owner.apply(silent)?;
    graph.crash("consumer")?;
    graph.apply_again()?;
    graph.reports("consumer", 2)?;
    Ok(graph)
}

#[test]
fn a_mismatch_between_kept_modules_waits_until_all_are_ready() -> Result<()> {
    for on_failure in [FailurePolicy::Report, FailurePolicy::SuspendDeployment] {
        let mut graph = kept_modules_that_mismatch()?;
        graph.0.owner.desired.nodes[0].run.on_failure = on_failure;
        let pids = [graph.pid("module"), graph.pid("consumer")];
        graph.0.owner.observe()?;
        assert_eq!([graph.pid("module"), graph.pid("consumer")], pids);
        assert_eq!(graph.0.owner.status.error, None);
        graph.reports("silent", 1)?;
        graph.assert_everything_stopped(match on_failure {
            FailurePolicy::Report => DeploymentPhase::Failed,
            FailurePolicy::SuspendDeployment => DeploymentPhase::Suspended,
        });
    }
    Ok(())
}

/// A known limit: a producer has nothing to check, so its report alone proves it.
#[test]
fn a_changed_producer_that_reports_while_its_consumer_restarts_is_kept() -> Result<()> {
    let mut graph = connected_to_a_producer()?;
    change(&mut graph, "producer")?;
    graph.crash("module")?;
    graph.reports("producer", 2)?;
    graph.apply_again()?;
    graph.reports("module", 1)?;
    graph.assert_everything_stopped(DeploymentPhase::Failed);
    Ok(())
}

#[test]
fn a_kept_module_that_restarts_with_another_schema_stops_every_module() -> Result<()> {
    let mut graph = producing()?;
    apply_consumers(&mut graph, &["consumer"])?;
    graph.reports("consumer", 1)?;
    graph.apply_again()?;
    graph.crash("module")?;
    graph.apply_again()?;
    graph.reports("module", 2)?;
    graph.assert_everything_stopped(DeploymentPhase::Failed);
    Ok(())
}

#[test]
fn a_changed_module_with_a_mismatch_is_stopped_alone() -> Result<()> {
    for restarting in [false, true] {
        let mut graph = connected_to_a_producer()?;
        let others = [graph.pid("module"), graph.pid("bystander")];
        if restarting {
            graph.crash("producer")?;
        }
        change(&mut graph, "producer")?;
        graph.reports("producer", 2)?;
        graph.assert_rejected("producer")?;
        assert_eq!([graph.pid("module"), graph.pid("bystander")], others);
        graph.0.owner.stop_all()?;
    }
    Ok(())
}

#[test]
fn every_apply_decides_anew_which_modules_are_kept() -> Result<()> {
    let mut graph = producing()?;
    apply_consumers(&mut graph, &["consumer"])?;
    graph.reports("consumer", 1)?;
    graph.apply_again()?;
    let consumer = graph.pid("consumer");
    change(&mut graph, "module")?;
    graph.reports("module", 2)?;
    graph.assert_rejected("module")?;
    assert_eq!(graph.pid("consumer"), consumer);
    graph.0.owner.stop_all()
}

#[test]
fn a_first_apply_checks_connections_only_once_all_are_ready() -> Result<()> {
    let mut graph = Graph::start(&["consumer", "silent"])?;
    let mut plan = graph.0.owner.desired.clone();
    graph.publishes(&mut plan, "module")?;
    graph.subscribes(&mut plan, "consumer", "module")?;
    graph.0.owner.desired = plan;
    graph.reports("module", 1)?;
    graph.reports("consumer", 2)?;
    let pids = [graph.pid("module"), graph.pid("consumer")];
    graph.0.owner.observe()?;
    assert_eq!([graph.pid("module"), graph.pid("consumer")], pids);
    assert_eq!(graph.0.owner.status.phase, DeploymentPhase::Starting);
    graph.reports("silent", 1)?;
    graph.assert_everything_stopped(DeploymentPhase::Failed);
    Ok(())
}

#[test]
fn a_completed_task_is_kept() -> Result<()> {
    let mut deployment = Deployment::start_beside(EXIT_WHEN_TOLD, &[("bystander", STAY_UP)])?;
    deployment.owner.observer = &AlwaysReady;
    let mut graph = Graph(deployment);
    let mut plan = graph.0.owner.desired.clone();
    plan.nodes[0].run.kind = RunKind::Task;
    graph.publishes(&mut plan, "module")?;
    graph.0.owner.desired = plan;
    graph.reports("module", 1)?;
    graph.reports("bystander", 1)?;
    graph.0.exit_with(0)?;
    let task = graph.namespace("module");
    let mut plan = graph.plan_with("consumer");
    let service = plan.nodes[1].run.clone();
    if let Some(consumer) = plan.nodes.last_mut() {
        consumer.run = service;
    }
    graph.subscribes(&mut plan, "consumer", "module")?;
    graph.0.owner.apply(plan)?;
    graph.reports("consumer", 2)?;
    graph.assert_rejected("consumer")?;
    let status = &graph.0.owner.status.modules[&task];
    assert_eq!(status.phase, DeploymentPhase::Completed, "{status:?}");
    graph.0.owner.stop_all()
}

/// A working `module` and a `bystander`; then `apply` adds a `controller` of `module`
/// and of a `sensor` that does not report, so the controller is never checked.
fn controller_waiting_for_a_sensor() -> Result<Graph> {
    let mut graph = producing_beside_a_bystander()?;
    let mut plan = graph.plan_with("sensor");
    graph.publishes(&mut plan, "sensor")?;
    graph.0.owner.apply(plan)?;
    let mut plan = graph.plan_with("controller");
    graph.publishes(&mut plan, "controller")?;
    graph.subscribes(&mut plan, "controller", "module")?;
    graph.also_subscribes(&mut plan, "controller", "sensor")?;
    graph.0.owner.apply(plan)?;
    graph.reports("controller", 1)?;
    Ok(graph)
}

/// Known limitation, not intended behaviour: the controller works with its other
/// source, but was never checked against all of them, so it is stopped as well.
#[test]
fn a_never_checked_consumer_is_stopped_with_its_repaired_sensor() -> Result<()> {
    let mut graph = controller_waiting_for_a_sensor()?;
    let others = [graph.pid("module"), graph.pid("bystander")];
    change(&mut graph, "sensor")?;
    graph.reports("sensor", 2)?;
    graph.assert_rejected("sensor")?;
    graph.assert_rejected("controller")?;
    assert_eq!([graph.pid("module"), graph.pid("bystander")], others);
    graph.0.owner.stop_all()
}

/// Known limitation, not intended behaviour: a module that was never checked is
/// stopped together with a new consumer that does not match it.
#[test]
fn a_never_checked_module_is_stopped_with_its_mismatching_new_consumer() -> Result<()> {
    let mut graph = controller_waiting_for_a_sensor()?;
    let others = [graph.pid("module"), graph.pid("sensor")];
    let mut plan = graph.plan_with("logger");
    graph.subscribes(&mut plan, "logger", "controller")?;
    graph.0.owner.apply(plan)?;
    graph.reports("logger", 2)?;
    graph.assert_rejected("logger")?;
    graph.assert_rejected("controller")?;
    assert_eq!([graph.pid("module"), graph.pid("sensor")], others);
    graph.0.owner.stop_all()
}

/// Every module but the named one, which has lost its readiness.
struct Unready(String);

impl ModuleObserver for Unready {
    fn ready(&self, namespace: &str) -> Result<bool> {
        Ok(namespace != self.0)
    }

    fn request_stop(&self, _namespace: &str) -> Result<()> {
        Ok(())
    }
}

/// The stop of a wrong connection also retires a module that reported a fault. That is not
/// why the deployment stops, neither on record nor to whoever waits for it.
#[test]
fn a_wrong_connection_stays_the_reason_beside_a_module_that_reported_a_fault() -> Result<()> {
    let mut graph = producing_beside_a_bystander()?;
    let bystander = graph.namespace("bystander");
    let nodes = graph.0.owner.desired.nodes.iter_mut();
    for node in nodes.filter(|node| node.namespace == bystander) {
        node.run.on_failure = FailurePolicy::SuspendDeployment;
    }
    apply_consumers(&mut graph, &["consumer"])?;
    let owner = &mut graph.0.owner;
    let generation = owner.status.modules[&bystander].generation;
    let directory = owner.launcher.directory(generation);
    std::fs::write(directory.join("report.json.withdrawn"), "")?;
    owner.observer = Box::leak(Box::new(Unready(bystander.clone())));
    owner.observe()?;
    assert_eq!(
        owner.status.modules[&bystander].phase,
        DeploymentPhase::Degraded
    );
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
    let mut client = std::net::TcpStream::connect(listener.local_addr()?)?;
    client.set_read_timeout(Some(IO_TIMEOUT))?;
    owner.waiters.push(Waiter {
        stream: listener.accept()?.0,
        action: Action::WaitReady { timeout_ms: 60_000 },
        deadline: Some(Instant::now() + Duration::from_secs(60)),
    });
    graph.reports("consumer", 2)?;
    graph.assert_everything_stopped(DeploymentPhase::Suspended);
    let error = graph.0.owner.status.error.clone().unwrap_or_default();
    assert!(error.contains("schema mismatch"), "{error}");
    let mut answer = Vec::new();
    std::io::Read::read_to_end(&mut client, &mut answer)?;
    let answer = String::from_utf8_lossy(&answer);
    assert!(answer.contains("schema mismatch"), "{answer}");
    Ok(())
}
