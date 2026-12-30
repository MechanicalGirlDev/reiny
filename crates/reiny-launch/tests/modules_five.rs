//! What `modules.rs` checks of connections and contracts, in version 5. The names are the
//! same; what version 5 cannot express has no test here.

#![allow(clippy::expect_used)]

use std::path::Path;

use reiny_core::bindings::{EndpointAddress, QosProfile, ReceiveBuffer, Replay, Retention};
use reiny_launch::{DeploymentPlan, ModuleError, PortAddress};

fn write(dir: &Path, name: &str, text: &str) {
    let path = dir.join(name);
    std::fs::create_dir_all(path.parent().expect("fixture directory")).expect("create fixture");
    std::fs::write(path, text).expect("write fixture");
}

/// A directory with `modules` as the calls of its root.
fn project(modules: &str) -> tempfile::TempDir {
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "deployment.yaml",
        &format!("{ROOT}modules:\n{modules}"),
    );
    fixture
}

fn load(fixture: &tempfile::TempDir) -> Result<DeploymentPlan, ModuleError> {
    DeploymentPlan::load(fixture.path(), false)
}

fn refused(fixture: &tempfile::TempDir) -> String {
    let error = load(fixture).map(|plan| format!("accepted: {:?}", plan.connections));
    error.expect_err("refused").to_string()
}

/// The refusal of `fixture` says `why`.
fn refused_for(fixture: &tempfile::TempDir, why: &str) {
    let error = refused(fixture);
    assert!(error.contains(why), "{why}: {error}");
}

const ROOT: &str =
    "version: 5\ndeployment: test\nengine: zenoh\nproviders:\n  process: {bin_dir: bin}\n";
const PRODUCER: &str = "version: 5\nimpl: {bin: producer}\nout:\n  state: test.State\n";
const CONSUMER: &str = "version: 5\nimpl: {bin: consumer}\nin:\n  state: test.State\n";

fn address(namespace: &str, input: bool, name: &str) -> PortAddress {
    PortAddress {
        namespace: namespace.to_string(),
        input,
        name: name.to_string(),
    }
}

fn endpoint(namespace: &str, port: &str) -> EndpointAddress {
    EndpointAddress {
        namespace: namespace.to_string(),
        port: port.to_string(),
    }
}

#[test]
fn manifest_qos_profiles_are_explicit_and_legacy_reliable_is_rejected() {
    for (tag, expected) in [
        ("default", QosProfile::Default),
        ("command", QosProfile::Command),
        ("sensor", QosProfile::Sensor),
    ] {
        let fixture = project("  a: {source: a}\n");
        let leaf = |qos: &str| {
            format!(
                "version: 5\nimpl: {{bin: producer}}\nout:\n  state: {{type: test.State, qos: {qos}}}\n"
            )
        };
        write(fixture.path(), "a/main.yaml", &leaf(tag));
        let plan = load(&fixture).expect("profile is valid");
        assert_eq!(
            plan.nodes[0].bindings.outputs["state"].contract.qos,
            expected
        );
        write(fixture.path(), "a/main.yaml", &leaf("reliable"));
        refused_for(&fixture, "unknown variant `reliable`");
    }
}

#[test]
fn same_type_outputs_and_same_request_services_keep_distinct_source_ports() {
    let fixture = project(
        "  a: {source: a}\n  c:\n    source: c\n    in:\n      state: [a.left, a.right]\n      first: a.first\n      second: a.second\n",
    );
    let rpc = "{type: test.Request, response: test.Response}";
    write(
        fixture.path(),
        "a/main.yaml",
        &format!(
            "version: 5\nimpl: {{bin: producer}}\nout:\n  left: test.State\n  right: test.State\n  first: {rpc}\n  second: {rpc}\n"
        ),
    );
    write(
        fixture.path(),
        "c/main.yaml",
        &format!(
            "version: 5\nimpl: {{bin: consumer}}\nin:\n  state: test.State\n  first: {rpc}\n  second: {rpc}\n"
        ),
    );
    let plan = load(&fixture).expect("distinct output addresses");
    let consumer = &plan.nodes[1].bindings;
    assert_eq!(
        consumer.inputs["state"].sources,
        [endpoint("test/a", "left"), endpoint("test/a", "right")]
    );
    assert_eq!(
        consumer.inputs["first"].sources,
        [endpoint("test/a", "first")]
    );
    assert_eq!(
        consumer.inputs["second"].sources,
        [endpoint("test/a", "second")]
    );
    assert_eq!(plan.connections.len(), 4);
}

#[test]
fn sibling_connection_resolves_exact_namespace_when_types_match() {
    let fixture = project(
        "  a: {source: ./a}\n  b: {source: ./b}\n  c:\n    source: ./c\n    in: {first: b.state, second: a.state}\n",
    );
    write(fixture.path(), "a/main.yaml", PRODUCER);
    write(fixture.path(), "b/main.yaml", PRODUCER);
    write(
        fixture.path(),
        "c/main.yaml",
        "version: 5\nimpl: {bin: consumer}\nin:\n  second: test.State\n  first: test.State\n",
    );
    let plan = load(&fixture).expect("valid plan");
    let consumer = plan
        .nodes
        .iter()
        .find(|node| node.namespace == "test/c")
        .expect("consumer");
    assert_eq!(
        consumer.bindings.inputs["first"].sources,
        vec![endpoint("test/b", "state")]
    );
    assert_eq!(
        consumer.bindings.inputs["second"].sources,
        vec![endpoint("test/a", "state")]
    );
    assert_eq!(plan.connections.len(), 2);
    assert_eq!(
        plan.connections[0].source,
        address("test/b", false, "state")
    );
    assert_eq!(
        plan.connections[0].destination,
        address("test/c", true, "first")
    );
    assert_eq!(
        plan.connections[1].source,
        address("test/a", false, "state")
    );
    assert_eq!(
        plan.connections[1].destination,
        address("test/c", true, "second")
    );
    assert!(
        plan.connections
            .iter()
            .all(|connection| connection.via.is_empty())
    );
    assert_eq!(plan.nodes.len(), 3);
}

/// A composite of version 5 forwards outputs only; it has no inputs of its own.
#[test]
fn parent_forwarding_resolves_original_publisher_without_relay() {
    let fixture =
        project("  branch: {source: ./branch}\n  c: {source: ./c, in: {state: branch.state}}\n");
    write(
        fixture.path(),
        "branch/main.yaml",
        "version: 5\nmodules:\n  producer: {source: ./producer}\nout:\n  state: producer.state\n",
    );
    write(fixture.path(), "branch/producer/main.yaml", PRODUCER);
    write(fixture.path(), "c/main.yaml", CONSUMER);
    let plan = load(&fixture).expect("valid plan");
    assert_eq!(plan.nodes.len(), 2);
    assert_eq!(
        plan.nodes[1].bindings.inputs["state"].sources,
        vec![endpoint("test/branch/producer", "state")]
    );
    assert_eq!(plan.connections.len(), 1);
    let connection = &plan.connections[0];
    assert_eq!(
        connection.source,
        address("test/branch/producer", false, "state")
    );
    assert_eq!(connection.destination, address("test/c", true, "state"));
    assert_eq!(connection.via, [address("test/branch", false, "state")]);
    assert_eq!(
        connection.contract,
        plan.nodes[0].bindings.outputs["state"].contract
    );
    let json = serde_json::to_value(&plan).expect("serialized plan");
    assert_eq!(
        json["connections"][0]["source"]["namespace"],
        "test/branch/producer"
    );
    assert_eq!(json["connections"][0]["destination"]["input"], true);
    assert_eq!(json["connections"][0]["via"][0]["name"], "state");
}

#[test]
fn fan_in_preserves_declared_order_through_cached_aliases() {
    let fixture = project(
        "  branch: {source: branch}\n  c: {source: c, in: {state: [branch.second, branch.first]}}\n",
    );
    write(
        fixture.path(),
        "branch/main.yaml",
        "version: 5\nmodules:\n  a: {source: producer}\n  b: {source: producer}\nout:\n  first: a.state\n  second: b.state\n",
    );
    write(fixture.path(), "branch/producer/main.yaml", PRODUCER);
    write(fixture.path(), "c/main.yaml", CONSUMER);
    let plan = load(&fixture).expect("fan-in");
    assert_eq!(
        plan.nodes[2].bindings.inputs["state"].sources,
        [
            endpoint("test/branch/b", "state"),
            endpoint("test/branch/a", "state")
        ]
    );
    assert_eq!(plan.connections.len(), 2);
    for (connection, (publisher, alias)) in plan
        .connections
        .iter()
        .zip([("test/branch/b", "second"), ("test/branch/a", "first")])
    {
        assert_eq!(connection.source, address(publisher, false, "state"));
        assert_eq!(connection.destination, address("test/c", true, "state"));
        assert_eq!(connection.via, [address("test/branch", false, alias)]);
    }

    write(
        fixture.path(),
        "branch/main.yaml",
        "version: 5\nmodules:\n  a: {source: producer}\nout:\n  first: a.state\n  second: a.state\n",
    );
    let error = refused(&fixture);
    assert!(
        error.contains("multiple aliases resolve to the same publisher"),
        "{error}"
    );
}

/// The two sides declare the types: a root of version 5 declares none.
#[test]
fn mismatched_connection_fails_before_any_process_is_started() {
    let fixture = project("  a: {source: a}\n  c: {source: c, in: {state: a.state}}\n");
    write(fixture.path(), "a/main.yaml", PRODUCER);
    write(
        fixture.path(),
        "c/main.yaml",
        &CONSUMER.replace("test.State", "test.Other"),
    );
    let error = refused(&fixture);
    assert!(
        error.contains("modules.c.in.state: expected Stream test.Other"),
        "{error}"
    );
}

#[test]
fn undefined_output_fails_when_app_does_not_declare_it() {
    let fixture = project("  a: {source: ./a}\n  c: {source: ./c, in: {state: a.private}}\n");
    write(fixture.path(), "a/main.yaml", PRODUCER);
    write(fixture.path(), "c/main.yaml", CONSUMER);
    let error = refused(&fixture);
    assert!(
        error.contains("reference 'a.private': sibling output is not declared by its app"),
        "{error}"
    );
}

#[test]
fn feedback_between_executable_modules_is_not_an_alias_cycle() {
    let fixture = project(
        "  a: {source: ./a, in: {state: b.state}}\n  b: {source: ./b, in: {state: a.state}}\n",
    );
    let both =
        "version: 5\nimpl: {bin: peer}\nin:\n  state: test.State\nout:\n  state: test.State\n";
    write(fixture.path(), "a/main.yaml", both);
    write(fixture.path(), "b/main.yaml", both);
    let plan = load(&fixture).expect("feedback is valid");
    assert_eq!(
        plan.nodes[0].bindings.inputs["state"].sources,
        vec![endpoint("test/b", "state")]
    );
    assert_eq!(
        plan.nodes[1].bindings.inputs["state"].sources,
        vec![endpoint("test/a", "state")]
    );
}

#[test]
fn unknown_fields_and_old_launch_tables_are_rejected() {
    let fixture = project("  a: {source: a}\nlaunch: {old: {bin: old}}\n");
    write(fixture.path(), "a/main.yaml", PRODUCER);
    assert!(matches!(load(&fixture), Err(ModuleError::Yaml { .. })));
}

#[test]
fn run_and_modules_cannot_share_one_instance() {
    let fixture = project("  a: {source: a}\n");
    write(
        fixture.path(),
        "a/main.yaml",
        "version: 5\nimpl: {bin: a}\nmodules:\n  child: {source: ./child}\n",
    );
    refused_for(&fixture, "has no `impl`");
}

#[test]
fn build_time_schema_is_rejected_even_on_executable_manifests() {
    for (schema, why) in [
        ("{}", "unknown field `schema`"),
        ("null", "`schema` has no value"),
        ("{project: {name: catalog}}", "unknown field `schema`"),
    ] {
        let fixture = project("  a: {source: a}\n");
        write(
            fixture.path(),
            "a/main.yaml",
            &format!("{PRODUCER}schema: {schema}\n"),
        );
        refused_for(&fixture, why);
    }
}

#[test]
fn manifests_without_executable_or_child_composition_are_rejected() {
    let fixture = tempfile::tempdir().expect("fixture");
    for (modules, why) in [
        ("", "missing field `modules`"),
        (
            "modules: {}\n",
            "module requires exactly one of run, component or nonempty modules",
        ),
    ] {
        write(
            fixture.path(),
            "deployment.yaml",
            &format!("{ROOT}{modules}"),
        );
        refused_for(&fixture, why);
    }
    let fixture = project("  catalog: {source: ./catalog}\n");
    write(fixture.path(), "catalog/main.yaml", "version: 5\n");
    refused_for(&fixture, "missing field `impl`");
}

#[test]
fn runtime_planning_does_not_read_schema_yaml() {
    let fixture = project("  app: {source: .}\n");
    write(fixture.path(), "main.yaml", PRODUCER);
    write(fixture.path(), "schema.yaml", "not valid yaml: [");
    let plan = load(&fixture).expect("runtime-only plan");
    assert_eq!(plan.nodes.len(), 1);
}

/// Version 5 names the provider on the call, not by a slot of the module.
#[test]
fn provider_mapping_selects_parent_configuration_without_child_redefinition() {
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "deployment.yaml",
        "version: 5\ndeployment: test\nengine: zenoh\nproviders:\n  process: {bin_dir: bin}\n  remote: {bin_dir: remote-bin}\nmodules:\n  child: {source: ./child, provider: remote}\n",
    );
    write(fixture.path(), "child/main.yaml", PRODUCER);
    let plan = load(&fixture).expect("mapped provider");
    assert!(plan.nodes[0].provider.bin_dir.ends_with("remote-bin"));
    assert!(plan.nodes[0].provider.bin_dir.is_absolute());
}

fn prebuilt() -> tempfile::TempDir {
    let fixture = project("  producer: {source: .}\n");
    write(fixture.path(), "main.yaml", PRODUCER);
    let binary = format!("bin/producer{}", std::env::consts::EXE_SUFFIX);
    write(fixture.path(), &binary, "binary content");
    fixture
}

#[test]
fn companion_library_changes_replace_prepared_fingerprint_without_overwriting_old_bundle() {
    let fixture = prebuilt();
    write(fixture.path(), "bin/companion.dll", "first library");
    let plan = load(&fixture).expect("plan");
    let first = plan.prepare().expect("prepare first");
    write(fixture.path(), "bin/companion.dll", "second library");
    let second = plan.prepare().expect("prepare updated library");
    assert_ne!(first.nodes[0].fingerprint, second.nodes[0].fingerprint);
    assert_ne!(first.nodes[0].executable, second.nodes[0].executable);
    let first_dir = first.nodes[0].executable.parent().expect("first bundle");
    assert_eq!(
        std::fs::read_to_string(first_dir.join("companion.dll")).expect("old library"),
        "first library"
    );
}

#[test]
fn working_directory_changes_replace_prepared_fingerprint_with_identical_binary() {
    let fixture = prebuilt();
    let mut plan = load(&fixture).expect("plan");
    assert!(!fixture.path().join("lock.yaml").exists());
    let first = plan.prepare().expect("prepare original directory");
    let moved = fixture.path().join("moved");
    std::fs::create_dir(&moved).expect("new working directory");
    plan.nodes[0].module_dir = moved;

    let second = plan.prepare().expect("prepare moved directory");
    assert_eq!(first.nodes[0].executable, second.nodes[0].executable);
    assert_ne!(first.nodes[0].fingerprint, second.nodes[0].fingerprint);
}

#[test]
fn app_contract_is_reused_without_caller_type_or_output_redeclarations() {
    let fixture = project(
        "  a: {source: apps/producer}\n  b: {source: apps/producer}\n  c: {source: apps/consumer, in: {state: [a.state, b.state]}}\n",
    );
    write(fixture.path(), "apps/producer/main.yaml", PRODUCER);
    write(fixture.path(), "apps/consumer/main.yaml", CONSUMER);
    let plan = load(&fixture).expect("reusable contract");
    assert_eq!(
        plan.nodes[2].bindings.inputs["state"].sources,
        [endpoint("test/a", "state"), endpoint("test/b", "state")]
    );
    assert_eq!(
        plan.nodes[2].bindings.inputs["state"].contract.type_name,
        "test.State"
    );
}

/// A leaf of version 5 has no config or args of its own to be replaced.
#[test]
fn instance_config_assets_and_args_replace_app_defaults_relative_to_caller() {
    let fixture = project(
        "  a: {source: apps/app, config: settings/a.yaml, config_assets: [a.bin], args: [project-a]}\n  b: {source: apps/app, config: settings/b.yaml, config_assets: [], args: []}\n  c: {source: apps/app}\n",
    );
    write(fixture.path(), "apps/app/main.yaml", PRODUCER);
    write(fixture.path(), "settings/a.yaml", "instance: a");
    write(fixture.path(), "settings/b.yaml", "instance: b");
    let plan = load(&fixture).expect("instance settings");
    let root = fixture.path().canonicalize().expect("canonical fixture");
    assert_eq!(plan.nodes[0].run.config, Some(root.join("settings/a.yaml")));
    assert_eq!(plan.nodes[1].run.config, Some(root.join("settings/b.yaml")));
    assert_eq!(plan.nodes[0].run.args, ["project-a"]);
    assert_eq!(plan.nodes[1].run.args.len(), 0);
    assert_eq!(
        plan.nodes[0].run.config_assets,
        [std::path::PathBuf::from("a.bin")]
    );
    assert_eq!(
        plan.nodes[1].run.config_assets,
        [] as [std::path::PathBuf; 0]
    );
    assert_eq!(plan.nodes[2].run.config, None);
    assert_eq!(plan.nodes[2].run.args.len(), 0);
}

#[test]
fn instance_overrides_require_an_executable_and_assets_require_config() {
    for (overrides, why) in [
        ("config: settings.yaml", "modules.app.config"),
        ("args: []", "modules.app.args"),
        ("config_assets: []", "modules.app.config_assets"),
        ("config_assets: [asset.bin]", "modules.app.config_assets"),
    ] {
        let fixture = project(&format!("  app: {{source: app, {overrides}}}\n"));
        write(
            fixture.path(),
            "app/main.yaml",
            "version: 5\nmodules:\n  child: {source: child}\n",
        );
        write(fixture.path(), "app/child/main.yaml", PRODUCER);
        refused_for(&fixture, why);
    }
    let fixture = project("  app: {source: app, config_assets: [asset.bin]}\n");
    write(fixture.path(), "app/main.yaml", PRODUCER);
    refused_for(
        &fixture,
        "config_assets requires the selected instance config",
    );
    let fixture = project("  app: {source: app, config_assets: []}\n");
    write(fixture.path(), "app/main.yaml", PRODUCER);
    load(&fixture).expect("an empty list needs no config");
}

#[test]
fn replay_last_rejects_volatile_source_before_startup() {
    let fixture = project("  a: {source: a}\n  c: {source: c, in: {state: a.state}}\n");
    write(fixture.path(), "a/main.yaml", PRODUCER);
    write(
        fixture.path(),
        "c/main.yaml",
        "version: 5\nimpl: {bin: consumer}\nin:\n  state: {type: test.State, replay: last, buffer: {latest: 1}}\n",
    );
    assert!(matches!(load(&fixture), Err(ModuleError::Invalid { .. })));
}

#[test]
fn app_policy_is_carried_in_bindings_without_becoming_project_policy() {
    let fixture = project("  a: {source: a}\n  c: {source: c, in: {state: a.state}}\n");
    write(
        fixture.path(),
        "a/main.yaml",
        "version: 5\nimpl: {bin: producer}\nout:\n  state: {type: test.State, qos: sensor, retention: last}\n",
    );
    write(
        fixture.path(),
        "c/main.yaml",
        "version: 5\nimpl: {bin: consumer}\nin:\n  state: {type: test.State, replay: last, buffer: {latest: 3}}\n",
    );
    let plan = load(&fixture).expect("policy-compatible plan");
    let output = &plan.nodes[0].bindings.outputs["state"].contract;
    assert_eq!(output.qos, QosProfile::Sensor);
    assert_eq!(output.retention, Retention::Last);
    let input = &plan.nodes[1].bindings.inputs["state"].contract;
    assert_eq!(input.replay, Replay::Last);
    assert_eq!(input.buffer, ReceiveBuffer::Latest(3));
}

#[test]
fn rpc_fan_in_is_rejected_instead_of_broadcasting() {
    let fixture = project(
        "  a: {source: server}\n  b: {source: server}\n  c: {source: client, in: {command: [a.command, b.command]}}\n",
    );
    let rpc = "command: {type: test.Request, response: test.Response}";
    write(
        fixture.path(),
        "server/main.yaml",
        &format!("version: 5\nimpl: {{bin: server}}\nout:\n  {rpc}\n"),
    );
    write(
        fixture.path(),
        "client/main.yaml",
        &format!("version: 5\nimpl: {{bin: client}}\nin:\n  {rpc}\n"),
    );
    assert!(matches!(load(&fixture), Err(ModuleError::Invalid { .. })));
}

#[test]
fn child_delegation_rejects_duplicate_endpoint_ownership() {
    let fixture = project("  host: {source: .}\n");
    write(
        fixture.path(),
        "main.yaml",
        "version: 5\nimpl:\n  bin: host\n  owned_children:\n    first: {outputs: [state]}\n    second: {outputs: [state]}\nout:\n  state: test.State\n",
    );
    refused_for(
        &fixture,
        "delegates `state`, which is not a port of this leaf or is delegated twice",
    );
}

#[test]
fn legacy_manifest_is_rejected_at_the_explicit_version_boundary() {
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "deployment.yaml",
        &format!("{ROOT}modules:\n  a: {{source: a}}\n"),
    );
    write(
        fixture.path(),
        "a/main.yaml",
        "version: 1\nimpl: {bin: old}\n",
    );
    let error = refused(&fixture);
    assert!(error.contains("write `version: 5`"), "{error}");
}

#[test]
fn rpc_alias_preserves_request_and_response_without_caller_redeclarations() {
    let fixture = project(
        "  service: {source: service}\n  client: {source: client, in: {command: service.command}}\n",
    );
    write(
        fixture.path(),
        "service/main.yaml",
        "version: 5\nmodules:\n  server: {source: server}\nout:\n  command: server.command\n",
    );
    let rpc = "command: {type: test.Request, response: test.Response}";
    write(
        fixture.path(),
        "service/server/main.yaml",
        &format!("version: 5\nimpl: {{bin: server}}\nout:\n  {rpc}\n"),
    );
    write(
        fixture.path(),
        "client/main.yaml",
        &format!("version: 5\nimpl: {{bin: client}}\nin:\n  {rpc}\n"),
    );
    let plan = load(&fixture).expect("RPC alias");
    let input = &plan.nodes[0].bindings.inputs["command"];
    assert_eq!(input.sources, [endpoint("test/service/server", "command")]);
    assert_eq!(input.contract.response.as_deref(), Some("test.Response"));
    assert_eq!(
        plan.connections[0].contract,
        plan.nodes[1].bindings.outputs["command"].contract
    );
    assert_eq!(
        plan.connections[0].source,
        address("test/service/server", false, "command")
    );
}

#[test]
fn caller_cannot_change_app_owned_receive_policy() {
    let fixture = project(
        "  a: {source: a}\n  c: {source: c, in: {state: {from: a.state, buffer: {latest: 1}}}}\n",
    );
    write(fixture.path(), "a/main.yaml", PRODUCER);
    write(fixture.path(), "c/main.yaml", CONSUMER);
    refused_for(&fixture, "modules.c.in.state: write `state: child.port`");
}

#[test]
fn reusable_definition_is_checked_without_caller_bindings_or_executable_files() {
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        "version: 5\nimpl: {bin: missing}\nin: {state: test.State}\n",
    );
    let checked = reiny_launch::check_manifest(fixture.path()).expect("definition");
    assert!(checked.is_none());
    assert!(!fixture.path().join(".reiny").exists());
}

#[test]
fn malformed_reusable_definitions_are_rejected_without_a_deployment() {
    for (definition, why) in [
        ("version: 1\nimpl: {bin: app}\n", "unknown field `impl`"),
        ("version: 5\n", "missing field `impl`"),
        (
            "version: 5\nimpl: {bin: app}\nmodules: {child: {source: child}}\n",
            "has no `impl`",
        ),
        (
            "version: 5\nimpl: {bin: app}\nbuild: {type: cargo}\n",
            "unknown field `build`",
        ),
        (
            "version: 5\nimpl: {bin: app}\nin: {request: {response: test.Response}}\n",
            "port `request` needs a type",
        ),
        (
            "version: 5\nimpl: {bin: app, owned_children: {worker: {inputs: [missing]}}}\n",
            "delegates `missing`, which is not a port of this leaf",
        ),
    ] {
        let fixture = tempfile::tempdir().expect("fixture");
        write(fixture.path(), "main.yaml", definition);
        let error = reiny_launch::check_manifest(fixture.path())
            .map(|plan| format!("accepted: {}", plan.is_some()))
            .expect_err(definition)
            .to_string();
        assert!(error.contains(why), "{why}: {error}");
    }
}

/// What a host, the call of a component and its leaf may not say.
#[test]
#[allow(clippy::too_many_lines)] // one table
fn what_does_not_apply_to_a_component_is_refused_with_its_reason() {
    for (case, root, leaf, why) in [
        (
            "a host without a component",
            "hosts: {h: {bin: h}, idle: {bin: h}}\nmodules: {a: {source: a, host: h}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "every component host must have at least one instance",
        ),
        (
            "an empty host name",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: \"\"}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "names the unknown host ``",
        ),
        (
            "an empty host entry",
            "hosts: {h: {}}\nmodules: {a: {source: a, host: h}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "missing field `bin`",
        ),
        (
            "hosts.h.restart",
            "hosts: {h: {bin: h, restart: always}}\nmodules: {a: {source: a, host: h}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "unknown field `restart`",
        ),
        (
            "hosts.h.transport",
            "hosts: {h: {bin: h, transport: local}}\nmodules: {a: {source: a, host: h}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "unknown field `transport`",
        ),
        (
            "hosts.h.build",
            "hosts: {h: {bin: h, build: {type: cargo}}}\nmodules: {a: {source: a, host: h}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "unknown field `build`",
        ),
        (
            "a component call with provider",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h, provider: p}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "modules.a.provider does not apply to a component",
        ),
        (
            "a component call with on_failure",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h, on_failure: report}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "modules.a.on_failure does not apply to a component",
        ),
        (
            "a component call with kind",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h, kind: task}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "modules.a.kind does not apply to a component",
        ),
        (
            "a component call with args",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h, args: [x]}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "modules.a.args does not apply to a component",
        ),
        (
            "a component call with engine_config",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h, engine_config: e.json}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "modules.a.engine_config does not apply to a component",
        ),
        (
            "a component call with config_assets and no config",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h, config_assets: [x]}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\"}\n",
            "config_assets requires the selected instance config",
        ),
        (
            "an empty revision",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h}}\n",
            "version: 5\nimpl: {component: c, revision: \"\"}\n",
            "needs a nonempty impl.revision",
        ),
        (
            "a blank revision",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h}}\n",
            "version: 5\nimpl: {component: c, revision: \" \"}\n",
            "needs a nonempty impl.revision",
        ),
        (
            "companions of a component",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\", companions: [w]}\n",
            "impl.companions is allowed only with impl.bin",
        ),
        (
            "owned children of a component",
            "hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h}}\n",
            "version: 5\nimpl: {component: c, revision: \"1\", owned_children: {}}\n",
            "impl.owned_children is allowed only with impl.bin",
        ),
    ] {
        let fixture = tempfile::tempdir().expect("fixture");
        write(fixture.path(), "deployment.yaml", &format!("{ROOT}{root}"));
        write(fixture.path(), "a/main.yaml", leaf);
        let error = refused(&fixture);
        assert!(error.contains(why), "{case}: {why}: {error}");
    }
}
