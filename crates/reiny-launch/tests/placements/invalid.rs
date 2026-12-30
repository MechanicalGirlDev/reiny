use super::super::{CONTROLLER, DeploymentPlan, ROOT, SENSOR, fixture, write};

/// The refusal of the fixture with `text` in `file`.
fn refused(file: &str, text: &str) -> anyhow::Result<String> {
    let root = fixture()?;
    write(root.path(), file, text)?;
    DeploymentPlan::load(root.path(), false)
        .err()
        .map(|error| error.to_string())
        .ok_or_else(|| anyhow::anyhow!("accepted: {text}"))
}

#[test]
fn a_component_is_called_with_exactly_one_known_host() -> anyhow::Result<()> {
    for (label, before, after, why) in [
        (
            "no-host",
            "    host: control\n",
            "",
            "is a component and needs `host:`",
        ),
        (
            "unknown-host",
            "    host: control",
            "    host: unknown",
            "modules.controller.host names the unknown host `unknown`",
        ),
        (
            "empty-host",
            "    host: control",
            "    host: ''",
            "modules.controller.host names the unknown host ``",
        ),
        (
            "unused-host",
            "    host: control",
            "    host: sensors",
            "every component host must have at least one instance",
        ),
        (
            "host-twice",
            "    host: control",
            "    host: sensors\n    host: control",
            r#"modules.controller: duplicate entry with key "host""#,
        ),
        (
            "host-declared-twice",
            "  control: {bin: control-host}",
            "  control: {bin: control-host}\n  control: {bin: other-host}",
            r#"hosts: duplicate entry with key "control""#,
        ),
        (
            "unknown-provider",
            "control: {bin: control-host}",
            "control: {provider: missing, bin: control-host}",
            "hosts.control.provider names the unknown provider `missing`",
        ),
        (
            "bin-escapes",
            "bin: control-host",
            "bin: ../escape",
            "invalid host binary name",
        ),
    ] {
        assert!(ROOT.contains(before), "{label}");
        let error = refused("main.yaml", &ROOT.replace(before, after))?;
        assert!(error.contains(why), "{label}: {why}: {error}");
    }
    Ok(())
}

#[test]
fn a_component_leaf_and_a_host_say_only_what_is_theirs() -> anyhow::Result<()> {
    for (label, invalid, why) in [
        (
            "version-3",
            SENSOR.replace("version: 5", "version: 3"),
            "sensor/main.yaml: this file is version 3",
        ),
        (
            "empty-factory",
            SENSOR.replace("component: sensor", "component: ''"),
            "invalid name `` in impl",
        ),
        (
            "empty-revision",
            SENSOR.replace("revision: '1'", "revision: ''"),
            "impl.component needs a nonempty impl.revision",
        ),
        (
            "blank-revision",
            SENSOR.replace("revision: '1'", "revision: ' '"),
            "impl.component needs a nonempty impl.revision",
        ),
        (
            "args",
            SENSOR.replace("revision: '1'", "revision: '1', args: []"),
            "impl: unknown field `args`",
        ),
        (
            "companions",
            SENSOR.replace("revision: '1'", "revision: '1', companions: [helper]"),
            "impl.companions is allowed only with impl.bin",
        ),
        (
            "config-assets",
            SENSOR.replace("revision: '1'", "revision: '1', config_assets: [missing]"),
            "impl: unknown field `config_assets`",
        ),
        (
            "run",
            format!("{SENSOR}run: {{provider: local, bin: sensor}}\n"),
            "unknown field `run`",
        ),
        (
            "modules",
            format!("{SENSOR}modules: {{nested: {{source: nested}}}}\n"),
            "a composite, which has `modules`, has no `impl`",
        ),
        (
            "build",
            format!("{SENSOR}build: {{type: cargo}}\n"),
            "unknown field `build`",
        ),
        (
            "owned-children",
            format!("{SENSOR}owned_children: {{child: {{outputs: [state]}}}}\n"),
            "unknown field `owned_children`",
        ),
        (
            "placement",
            format!("{SENSOR}placement: {{robot/branch/left: sensors}}\n"),
            "unknown field `placement`",
        ),
    ] {
        let error = refused("sensor/main.yaml", &invalid)?;
        assert!(error.contains(why), "{label}: {why}: {error}");
    }
    for (label, extra, why) in [
        (
            "restart-on-failure",
            ", restart: on_failure",
            "hosts.control: unknown field `restart`",
        ),
        (
            "restart-always",
            ", restart: always",
            "hosts.control: unknown field `restart`",
        ),
        (
            "rolling",
            ", rolling: true",
            "hosts.control: unknown field `rolling`",
        ),
        (
            "type",
            ", type: in_process",
            "hosts.control: unknown field `type`",
        ),
    ] {
        let manifest = ROOT.replace("bin: control-host}", &format!("bin: control-host{extra}}}"));
        let error = refused("main.yaml", &manifest)?;
        assert!(error.contains(why), "{label}: {why}: {error}");
    }
    Ok(())
}

#[test]
fn processes_and_hosted_components_are_not_mixed() -> anyhow::Result<()> {
    let root = fixture()?;
    write(
        root.path(),
        "controller/main.yaml",
        &CONTROLLER.replace(
            "{component: controller, revision: '2'}",
            "{bin: legacy-controller}",
        ),
    )?;
    write(
        root.path(),
        "main.yaml",
        &ROOT
            .replace("    host: control\n", "")
            .replace("  control: {bin: control-host}\n", ""),
    )?;

    let error = DeploymentPlan::load(root.path(), false)
        .err()
        .ok_or_else(|| anyhow::anyhow!("accepted"))?
        .to_string();
    let why = "mixed binaries and hosted components are unsupported";
    assert!(error.contains(why), "{why}: {error}");
    Ok(())
}

#[test]
fn component_call_args_and_a_version_3_root_are_refused() -> anyhow::Result<()> {
    for (label, text, why) in [
        (
            "version-3-root",
            ROOT.replace("version: 5", "version: 3"),
            "main.yaml: this file is version 3",
        ),
        (
            "call-args",
            ROOT.replace("    host: control", "    host: control\n    args: []"),
            "modules.controller.args does not apply to a component",
        ),
    ] {
        let error = refused("main.yaml", &text)?;
        assert!(error.contains(why), "{label}: {why}: {error}");
    }
    Ok(())
}
