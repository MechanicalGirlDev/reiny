//! What the owner does when connected modules report schemas that differ.

use serde_json::{Value, json};

use super::failed_starts::{Deployment, STAY_UP};
use super::*;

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

/// Both ends reported during the first desired state, which checks them only once
/// every module is ready; `apply` then keeps both.
#[test]
fn a_mismatch_between_kept_modules_waits_until_all_are_ready() -> Result<()> {
    let mut graph = Graph::start(&["consumer", "silent"])?;
    let mut plan = graph.0.owner.desired.clone();
    graph.publishes(&mut plan, "module")?;
    graph.subscribes(&mut plan, "consumer", "module")?;
    graph.0.owner.desired = plan;
    graph.reports("module", 1)?;
    graph.reports("consumer", 2)?;
    let pids = [graph.pid("module"), graph.pid("consumer")];
    graph.apply_again()?;
    graph.0.owner.observe()?;
    assert_eq!([graph.pid("module"), graph.pid("consumer")], pids);
    assert_eq!(graph.0.owner.status.phase, DeploymentPhase::Starting);
    assert_eq!(graph.0.owner.status.error, None);
    graph.reports("silent", 1)?;
    graph.assert_everything_stopped(DeploymentPhase::Failed);
    let error = graph.0.owner.status.error.as_deref().unwrap_or_default();
    assert!(error.contains("schema mismatch"), "{error}");
    Ok(())
}

/// A known limit: the consumer counts as kept although it was never checked.
#[test]
fn a_consumer_that_reported_while_its_source_restarted_is_kept_unchecked() -> Result<()> {
    let mut graph = producing()?;
    graph.crash("module")?;
    apply_consumers(&mut graph, &["consumer"])?;
    graph.reports("consumer", 2)?;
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
