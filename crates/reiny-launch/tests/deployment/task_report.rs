//! A finite task whose consumer waits for its report to check the connection.

use super::*;

/// A service and a task that reads its output, publishes its report and exits at
/// once, as `examples/owned-child`'s probe does.
#[test]
fn a_task_that_reports_and_ends_at_once_leaves_the_deployment_ready() -> Result<()> {
    let mut harness = Harness::new()?;
    let mut prepared = harness.prepared(2)?;
    let contract = EndpointContract {
        type_name: "test.Ping".into(),
        ..EndpointContract::default()
    };
    let address = EndpointAddress {
        namespace: prepared.nodes[0].namespace.clone(),
        port: "out".into(),
    };
    let output = PortReport {
        endpoint: PortEndpoint::Output {
            address: address.clone(),
        },
        type_name: "test.Ping".into(),
        schema: 42,
        contract: contract.clone(),
        response: None,
    };
    let mut input = output.clone();
    input.endpoint = PortEndpoint::Input {
        sources: vec![address.clone()],
    };

    let service = &mut prepared.nodes[0];
    service.bindings.outputs.insert(
        "out".into(),
        OutputBinding {
            contract: contract.clone(),
        },
    );
    let mut report: ModuleReport = serde_json::from_str(&service.run.args[5])?;
    report.outputs.insert("out".into(), output);
    service.run.args[5] = serde_json::to_string(&report)?;

    let task = &mut prepared.nodes[1];
    task.bindings.inputs.insert(
        "in".into(),
        InputBinding {
            contract,
            sources: vec![address],
        },
    );
    let mut report: ModuleReport = serde_json::from_str(&task.run.args[5])?;
    report.inputs.insert("in".into(), input);
    task.run.kind = RunKind::Task;
    task.executable = "/bin/sh".into();
    task.bundle_dir = "/bin".into();
    task.run.args = vec![
        "-c".into(),
        // Published by rename, as the SDK does: the owner polls while this runs.
        "printf %s \"$0\" > \"$REINY_MODULE_REPORT.tmp\"; mv \"$REINY_MODULE_REPORT.tmp\" \"$REINY_MODULE_REPORT\""
            .into(),
        serde_json::to_string(&report)?,
    ];

    let client = harness.start(prepared)?;
    assert_eq!(client.wait_ready(DEADLINE)?.phase, DeploymentPhase::Ready);
    Ok(())
}
