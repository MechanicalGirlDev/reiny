use super::super::{DeploymentPlan, fixture, write};
use reiny_launch::ComponentTransport;

#[test]
fn default_transport_keeps_frozen_shape_and_mutated_plans_cannot_bypass_isolation()
-> anyhow::Result<()> {
    let root = fixture()?;
    for name in ["sensor-host", "control-host"] {
        write(
            root.path(),
            &format!("absent-binaries/{name}{}", std::env::consts::EXE_SUFFIX),
            name,
        )?;
    }
    let mut plan = DeploymentPlan::load(root.path(), false)?;
    let host = plan
        .component_hosts
        .get_mut("control")
        .ok_or_else(|| anyhow::anyhow!("control host"))?;
    assert_eq!(host.spec.transport, ComponentTransport::RoutedZenoh);
    assert!(serde_json::to_value(&host.spec)?.get("transport").is_none());
    host.spec.transport = ComponentTransport::Local;
    let error = plan
        .prepare()
        .err()
        .ok_or_else(|| anyhow::anyhow!("public plan bypassed Local boundary validation"))?;
    assert!(format!("{error:#}").contains("local-only host boundary"));
    Ok(())
}
