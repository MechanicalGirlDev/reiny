//! Module connections are resolved independently of process startup order.

#![allow(clippy::expect_used)]

use reiny_core::bindings::{EndpointAddress, QosProfile, ReceiveBuffer, Replay, Retention};
use reiny_launch::{DeploymentPlan, ModuleError, PortAddress};

fn write(dir: &std::path::Path, name: &str, text: &str) {
    let path = dir.join(name);
    std::fs::create_dir_all(path.parent().expect("fixture directory")).expect("create fixture");
    std::fs::write(path, text).expect("write fixture");
}

const PROVIDER: &str = "version: 3\ndeployment: test\nproviders:\n  process: {type: process}\n";
const PRODUCER: &str =
    "version: 3\nrun: {provider: process, bin: producer}\nout:\n  state: {type: test.State}\n";
const CONSUMER: &str =
    "version: 3\nrun: {provider: process, bin: consumer}\nin:\n  state: {type: test.State}\n";

#[test]
fn semantic_assertions_parse_resolve_and_reject_mismatch_or_caller_override() {
    let fixture = tempfile::tempdir().expect("fixture");
    let root = format!(
        "{PROVIDER}modules:\n  a: {{source: a}}\n  c:\n    source: c\n    in:\n      state: {{from: a.state}}\n"
    );
    write(fixture.path(), "main.yaml", &root);
    let assertions = "{units: 'app.si.v1', identity: 'app.target.v1', ordering: 'app.xy.v1', time: 'app.clock.v1', update: 'app.step.v1'}";
    let producer = PRODUCER.replace(
        "{type: test.State}",
        &format!("{{type: test.State, semantics: {assertions}}}"),
    );
    let consumer = CONSUMER.replace(
        "{type: test.State}",
        &format!("{{type: test.State, semantics: {assertions}}}"),
    );
    write(fixture.path(), "a/main.yaml", &producer);
    write(fixture.path(), "c/main.yaml", &consumer);
    let plan = DeploymentPlan::load(fixture.path(), false).expect("matching assertions");
    let output = &plan.nodes[0].bindings.outputs["state"].contract;
    let input = &plan.nodes[1].bindings.inputs["state"].contract;
    assert_eq!(input.semantics, output.semantics);
    assert_eq!(input.semantics.len(), 5);
    let json = serde_json::to_string(&plan.nodes[1].bindings).expect("serialize");
    let decoded: reiny_core::bindings::ModuleBindings =
        serde_json::from_str(&json).expect("bindings roundtrip");
    assert_eq!(decoded, plan.nodes[1].bindings);
    for key in ["si", "target", "xy", "clock", "step"] {
        write(
            fixture.path(),
            "c/main.yaml",
            &consumer.replace(&format!("app.{key}.v1"), &format!("app.{key}.v2")),
        );
        assert!(DeploymentPlan::load(fixture.path(), false).is_err());
    }
    write(fixture.path(), "c/main.yaml", CONSUMER);
    assert!(DeploymentPlan::load(fixture.path(), false).is_err());
    write(fixture.path(), "a/main.yaml", PRODUCER);
    let legacy = DeploymentPlan::load(fixture.path(), false).expect("legacy absent");
    assert!(serde_json::to_value(&legacy.nodes[0].bindings).expect("json")
        ["outputs"]["state"]["contract"].get("semantics").is_none());
    write(
        fixture.path(),
        "main.yaml",
        &root.replace(
            "{from: a.state}",
            &format!("{{from: a.state, semantics: {assertions}}}"),
        ),
    );
    assert!(DeploymentPlan::load(fixture.path(), false).is_err());
}

#[test]
fn blank_semantic_assertions_fail_contract_validation() {
    for assertions in ["{'': v1}", "{units: ''}", "{' ': v1}", "{units: ' '}"] {
        let fixture = tempfile::tempdir().expect("fixture");
        write(
            fixture.path(),
            "main.yaml",
            &format!(
                "{PROVIDER}run: {{provider: process, bin: app}}\nout:\n  state: {{type: test.State, semantics: {assertions}}}\n"
            ),
        );
        assert!(DeploymentPlan::load(fixture.path(), false).is_err());
    }
}

#[test]
fn semantic_contracts_survive_typed_composite_output_aliases() {
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  branch: {{source: branch}}\n  c:\n    source: c\n    in: {{state: {{from: branch.state}}}}\n"
        ),
    );
    write(
        fixture.path(),
        "branch/main.yaml",
        "version: 3\nmodules:\n  a: {source: a}\nout:\n  state: {type: test.State, from: a.state}\n",
    );
    for (path, definition) in [("branch/a/main.yaml", PRODUCER), ("c/main.yaml", CONSUMER)] {
        write(
            fixture.path(),
            path,
            &definition.replace(
                "{type: test.State}",
                "{type: test.State, semantics: {units: app.si.v1}}",
            ),
        );
    }
    let plan = DeploymentPlan::load(fixture.path(), false).expect("forwarded semantics");
    assert_eq!(
        plan.nodes[1].bindings.inputs["state"].sources,
        vec![endpoint("test/branch/a", "state")]
    );
    assert_eq!(plan.connections[0].contract.semantics["units"], "app.si.v1");
}

#[test]
fn manifest_qos_profiles_are_explicit_and_legacy_reliable_is_rejected() {
    for (tag, expected) in [
        ("default", QosProfile::Default),
        ("command", QosProfile::Command),
        ("sensor", QosProfile::Sensor),
    ] {
        let fixture = tempfile::tempdir().expect("fixture");
        write(
            fixture.path(),
            "main.yaml",
            &format!("{PROVIDER}modules:\n  a: {{source: a}}\n"),
        );
        write(
            fixture.path(),
            "a/main.yaml",
            &format!(
                "version: 3\nrun: {{provider: process, bin: producer}}\nout:\n  state: {{type: test.State, qos: {tag}}}\n"
            ),
        );
        let plan = DeploymentPlan::load(fixture.path(), false).expect("profile is valid");
        assert_eq!(
            plan.nodes[0].bindings.outputs["state"].contract.qos,
            expected
        );
        write(
            fixture.path(),
            "a/main.yaml",
            "version: 3\nrun: {provider: process, bin: producer}\nout:\n  state: {type: test.State, qos: reliable}\n",
        );
        assert!(DeploymentPlan::load(fixture.path(), false).is_err());
    }
}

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
fn same_type_outputs_and_same_request_services_keep_distinct_source_ports() {
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a: {{source: a}}\n  c:\n    source: c\n    in:\n      state: {{from: [a.left, a.right]}}\n      first: {{from: a.first}}\n      second: {{from: a.second}}\n"
        ),
    );
    write(
        fixture.path(),
        "a/main.yaml",
        "version: 3\nrun: {provider: process, bin: producer}\nout:\n  left: {type: test.State}\n  right: {type: test.State}\n  first: {kind: rpc, type: test.Request, response: test.Response}\n  second: {kind: rpc, type: test.Request, response: test.Response}\n",
    );
    write(
        fixture.path(),
        "c/main.yaml",
        "version: 3\nrun: {provider: process, bin: consumer}\nin:\n  state: {type: test.State}\n  first: {kind: rpc, type: test.Request, response: test.Response}\n  second: {kind: rpc, type: test.Request, response: test.Response}\n",
    );
    let plan = DeploymentPlan::load(fixture.path(), false).expect("distinct output addresses");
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
    // Given two same-type publishers, only one is explicitly connected.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a:\n    source: ./a\n    out: {{state: {{type: test.State}}}}\n  b:\n    source: ./b\n    out: {{state: {{type: test.State}}}}\n  c:\n    source: ./c\n    in: {{first: {{from: b.state}}, second: {{from: a.state}}}}\n"
        ),
    );
    write(fixture.path(), "a/main.yaml", PRODUCER);
    write(fixture.path(), "b/main.yaml", PRODUCER);
    write(
        fixture.path(),
        "c/main.yaml",
        "version: 3\nrun: {provider: process, bin: consumer}\nin:\n  second: {type: test.State}\n  first: {type: test.State}\n",
    );
    // When the deployment is planned.
    let plan = DeploymentPlan::load(fixture.path(), false).expect("valid plan");
    // Then the input is bound to a, never a wildcard or b.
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

#[test]
fn parent_forwarding_resolves_original_publisher_without_relay() {
    // Given exports and parent inputs cross two nested module boundaries.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  branch:\n    source: ./branch\n    out: {{state: {{type: test.State}}}}\n  c:\n    source: ./c\n    in: {{state: {{type: test.State, from: branch.state}}}}\n"
        ),
    );
    write(
        fixture.path(),
        "branch/main.yaml",
        "version: 3\nmodules:\n  producer:\n    source: ./producer\n    out: {state: {type: test.State}}\nout:\n  state: {type: test.State, from: producer.state}\n",
    );
    write(fixture.path(), "branch/producer/main.yaml", PRODUCER);
    write(
        fixture.path(),
        "c/main.yaml",
        "version: 3\nin:\n  state: {type: test.State}\nmodules:\n  consumer:\n    source: ./consumer\n    in: {state: {type: test.State, from: in.state}}\n",
    );
    write(fixture.path(), "c/consumer/main.yaml", CONSUMER);
    // When aliases are resolved.
    let plan = DeploymentPlan::load(fixture.path(), false).expect("valid plan");
    // Then no intermediate module has become a publisher process.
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
    assert_eq!(
        connection.destination,
        address("test/c/consumer", true, "state")
    );
    assert_eq!(
        connection.via,
        [
            address("test/c", true, "state"),
            address("test/branch", false, "state"),
        ]
    );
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
    assert_eq!(json["connections"][0]["via"][1]["name"], "state");
}

#[test]
fn fan_in_preserves_declared_order_through_cached_aliases() {
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  branch: {{source: branch}}\n  c: {{source: c, in: {{state: {{from: [branch.second, branch.first]}}}}}}\n"
        ),
    );
    write(
        fixture.path(),
        "branch/main.yaml",
        "version: 3\nmodules:\n  a: {source: producer}\n  b: {source: producer}\nout:\n  first: {from: a.state}\n  second: {from: b.state}\n",
    );
    write(fixture.path(), "branch/producer/main.yaml", PRODUCER);
    write(fixture.path(), "c/main.yaml", CONSUMER);
    let plan = DeploymentPlan::load(fixture.path(), false).expect("fan-in");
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

    // Different aliases must not conceal a repeated concrete publisher.
    write(
        fixture.path(),
        "branch/main.yaml",
        "version: 3\nmodules:\n  a: {source: producer}\nout:\n  first: {from: a.state}\n  second: {from: a.state}\n",
    );
    assert!(matches!(
        DeploymentPlan::load(fixture.path(), false),
        Err(ModuleError::Invalid { message, .. })
            if message == "multiple aliases resolve to the same publisher"
    ));
}

#[test]
fn unused_export_still_checks_its_declared_contract() {
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!("{PROVIDER}modules:\n  branch: {{source: branch}}\n"),
    );
    write(
        fixture.path(),
        "branch/main.yaml",
        "version: 3\nmodules:\n  a: {source: producer}\nout:\n  unused: {type: test.Other, from: a.state}\n",
    );
    write(fixture.path(), "branch/producer/main.yaml", PRODUCER);
    assert!(matches!(
        DeploymentPlan::load(fixture.path(), false),
        Err(ModuleError::TypeMismatch { port, .. }) if port == "test/branch.out.unused"
    ));
}

#[test]
fn mismatched_connection_fails_before_any_process_is_started() {
    // Given a caller declares the child's input with the wrong type.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  c:\n    source: ./c\n    in: {{state: {{type: test.Other, from: absent.state}}}}\n"
        ),
    );
    write(fixture.path(), "c/main.yaml", CONSUMER);
    // When the declaration is loaded.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then type mismatch is reported instead of selecting another publisher.
    assert!(matches!(result, Err(ModuleError::TypeMismatch { .. })));
}

#[test]
fn undefined_output_fails_when_app_does_not_declare_it() {
    // Given a caller references an output absent from the app's public contract.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a: {{source: ./a}}\n  c:\n    source: ./c\n    in: {{state: {{type: test.State, from: a.private}}}}\n"
        ),
    );
    write(fixture.path(), "a/main.yaml", PRODUCER);
    write(fixture.path(), "c/main.yaml", CONSUMER);
    // When the connection is resolved.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then internal outputs are inaccessible.
    assert!(matches!(result, Err(ModuleError::Reference { .. })));
}

#[test]
fn feedback_between_executable_modules_is_not_an_alias_cycle() {
    // Given two processes exchange the same message type in both directions.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a:\n    source: ./a\n    in: {{state: {{type: test.State, from: b.state}}}}\n    out: {{state: {{type: test.State}}}}\n  b:\n    source: ./b\n    in: {{state: {{type: test.State, from: a.state}}}}\n    out: {{state: {{type: test.State}}}}\n"
        ),
    );
    let both = "version: 3\nrun: {provider: process, bin: peer}\nin:\n  state: {type: test.State}\nout:\n  state: {type: test.State}\n";
    write(fixture.path(), "a/main.yaml", both);
    write(fixture.path(), "b/main.yaml", both);
    // When the communication graph is resolved.
    let plan = DeploymentPlan::load(fixture.path(), false).expect("feedback is valid");
    // Then both exact-source connections exist without a startup order.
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
fn pure_alias_cycle_fails_when_no_executable_can_publish() {
    // Given two composites forward each other's input indefinitely.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a:\n    source: ./a\n    in: {{state: {{type: test.State, from: b.state}}}}\n    out: {{state: {{type: test.State}}}}\n  b:\n    source: ./b\n    in: {{state: {{type: test.State, from: a.state}}}}\n    out: {{state: {{type: test.State}}}}\n  producer: {{source: ./producer}}\n"
        ),
    );
    let alias = "version: 3\nmodules:\n  producer: {source: ../producer}\nin:\n  state: {type: test.State}\nout:\n  state: {type: test.State, from: in.state}\n";
    write(fixture.path(), "a/main.yaml", alias);
    write(fixture.path(), "b/main.yaml", alias);
    write(fixture.path(), "producer/main.yaml", PRODUCER);
    // When aliases are followed.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then the cycle is rejected.
    assert!(matches!(result, Err(ModuleError::Cycle(_))));
}

#[test]
fn recursive_local_module_source_is_rejected() {
    // Given a module tries to instantiate its own source recursively.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!("{PROVIDER}modules:\n  again: {{source: .}}\n"),
    );
    // When source traversal begins.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then the recursion is rejected before expanding forever.
    assert!(matches!(result, Err(ModuleError::Cycle(_))));
}

#[test]
fn unknown_fields_and_old_launch_tables_are_rejected() {
    // Given a retired launch table is present.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!("{PROVIDER}launch: {{old: {{bin: old}}}}\n"),
    );
    // When strict YAML parsing runs.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then it cannot silently become an empty deployment.
    assert!(matches!(result, Err(ModuleError::Yaml { .. })));
}

#[test]
fn run_and_modules_cannot_share_one_instance() {
    // Given a module ambiguously declares both a process and child modules.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}run: {{provider: process, bin: root}}\nmodules:\n  child: {{source: ./child}}\n"
        ),
    );
    // When the module invariant is checked.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then it fails without looking for the nonexistent child.
    assert!(matches!(result, Err(ModuleError::Invalid { .. })));
}

#[test]
fn build_time_schema_is_rejected_even_on_executable_manifests() {
    let fixture = tempfile::tempdir().expect("fixture");
    for schema in ["{}", "null", "{project: {name: catalog}}"] {
        write(
            fixture.path(),
            "main.yaml",
            &format!("{PROVIDER}run: {{provider: process, bin: app}}\nschema: {schema}\n"),
        );
        assert!(matches!(
            DeploymentPlan::load(fixture.path(), false),
            Err(ModuleError::Yaml { .. })
        ));
    }
}

#[test]
fn manifests_without_executable_or_child_composition_are_rejected() {
    let fixture = tempfile::tempdir().expect("fixture");
    for composition in ["", "modules: {}\n"] {
        write(
            fixture.path(),
            "main.yaml",
            &format!("{PROVIDER}{composition}"),
        );
        assert!(matches!(
            DeploymentPlan::load(fixture.path(), false),
            Err(ModuleError::Invalid { .. })
        ));
    }
    write(
        fixture.path(),
        "main.yaml",
        &format!("{PROVIDER}modules:\n  catalog: {{source: ./catalog}}\n"),
    );
    write(fixture.path(), "catalog/main.yaml", "version: 3\n");
    assert!(matches!(
        DeploymentPlan::load(fixture.path(), false),
        Err(ModuleError::Invalid { .. })
    ));
}

#[test]
fn runtime_planning_does_not_read_schema_yaml() {
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!("{PROVIDER}run: {{provider: process, bin: app}}\n"),
    );
    write(fixture.path(), "schema.yaml", "not valid yaml: [");
    let plan = DeploymentPlan::load(fixture.path(), false).expect("runtime-only plan");
    assert_eq!(plan.nodes.len(), 1);
}

#[test]
fn provider_mapping_selects_parent_configuration_without_child_redefinition() {
    // Given the caller supplies another process configuration under the child's slot.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        "version: 3\ndeployment: test\nproviders:\n  remote: {type: process, bin_dir: remote-bin}\nmodules:\n  child:\n    source: ./child\n    providers: {process: remote}\n    out: {state: {type: test.State}}\n",
    );
    write(fixture.path(), "child/main.yaml", PRODUCER);
    // When provider slots are resolved.
    let plan = DeploymentPlan::load(fixture.path(), false).expect("mapped provider");
    // Then the child uses the caller's absolute binary directory.
    assert!(plan.nodes[0].provider.bin_dir.ends_with("remote-bin"));
    assert!(plan.nodes[0].provider.bin_dir.is_absolute());
}

#[test]
fn companion_library_changes_replace_prepared_fingerprint_without_overwriting_old_bundle() {
    // Given a prebuilt module whose native runtime library changes independently.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        "version: 3\ndeployment: test\nproviders:\n  process: {type: process, bin_dir: bin}\nrun: {provider: process, bin: producer}\n",
    );
    let binary = format!("bin/producer{}", std::env::consts::EXE_SUFFIX);
    write(fixture.path(), &binary, "binary content");
    write(fixture.path(), "bin/companion.dll", "first library");
    let plan = DeploymentPlan::load(fixture.path(), false).expect("plan");
    let first = plan.prepare().expect("prepare first");
    write(fixture.path(), "bin/companion.dll", "second library");
    // When the same declaration is prepared after the library update.
    let second = plan.prepare().expect("prepare updated library");
    // Then the immutable address and reconciliation fingerprint change.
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
    // Given identical binaries and bindings with a different module source directory.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        "version: 3\ndeployment: test\nproviders:\n  process: {type: process, bin_dir: bin}\nrun: {provider: process, bin: producer}\n",
    );
    let binary = format!("bin/producer{}", std::env::consts::EXE_SUFFIX);
    write(fixture.path(), &binary, "binary content");
    let mut plan = DeploymentPlan::load(fixture.path(), false).expect("plan");
    assert!(!fixture.path().join("lock.yaml").exists());
    let first = plan.prepare().expect("prepare original directory");
    let moved = fixture.path().join("moved");
    std::fs::create_dir(&moved).expect("new working directory");
    plan.nodes[0].module_dir = moved;

    // When the execution directory moves, then reconciliation must replace the process.
    let second = plan.prepare().expect("prepare moved directory");
    assert_eq!(first.nodes[0].executable, second.nodes[0].executable);
    assert_ne!(first.nodes[0].fingerprint, second.nodes[0].fingerprint);
}

#[test]
fn app_contract_is_reused_without_caller_type_or_output_redeclarations() {
    // Given an app-local contract shared by two instances and an inferred export.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a: {{source: apps/producer}}\n  b: {{source: apps/producer}}\n  c:\n    source: apps/consumer\n    in: {{state: {{from: [a.state, b.state]}}}}\nout:\n  state: {{from: a.state}}\n"
        ),
    );
    write(fixture.path(), "apps/producer/main.yaml", PRODUCER);
    write(fixture.path(), "apps/consumer/main.yaml", CONSUMER);
    // When the project is resolved.
    let plan = DeploymentPlan::load(fixture.path(), false).expect("reusable contract");
    // Then only the two explicitly wired sources are selected.
    assert_eq!(
        plan.nodes[2].bindings.inputs["state"].sources,
        [endpoint("test/a", "state"), endpoint("test/b", "state")]
    );
    assert_eq!(
        plan.nodes[2].bindings.inputs["state"].contract.type_name,
        "test.State"
    );
}

#[test]
fn instance_config_assets_and_args_replace_app_defaults_relative_to_caller() {
    // Given instances use one app with defaults and distinct project settings.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a: {{source: apps/app, config: settings/a.yaml, config_assets: [a.bin], args: [project-a]}}\n  b: {{source: apps/app, config: settings/b.yaml, config_assets: [], args: []}}\n  c: {{source: apps/app}}\n  d: {{source: apps/app, config_assets: [d.bin]}}\n  e: {{source: apps/app, config: settings/a.yaml}}\n"
        ),
    );
    write(
        fixture.path(),
        "apps/app/main.yaml",
        "version: 3\nrun: {provider: process, bin: app, config: defaults.yaml, config_assets: [default.bin], args: [app-default]}\n",
    );
    write(fixture.path(), "apps/app/defaults.yaml", "default: true");
    write(fixture.path(), "settings/a.yaml", "instance: a");
    write(fixture.path(), "settings/b.yaml", "instance: b");
    // When per-instance settings are applied.
    let plan = DeploymentPlan::load(fixture.path(), false).expect("instance settings");
    // Then config uses caller paths and args replace rather than append.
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
    assert_eq!(
        plan.nodes[2].run.config,
        Some(root.join("apps/app/defaults.yaml"))
    );
    assert_eq!(
        plan.nodes[2].run.config_assets,
        [std::path::PathBuf::from("default.bin")]
    );
    assert_eq!(plan.nodes[2].run.args, ["app-default"]);
    assert_eq!(plan.nodes[3].run.config, plan.nodes[2].run.config);
    assert_eq!(
        plan.nodes[3].run.config_assets,
        [std::path::PathBuf::from("d.bin")]
    );
    assert_eq!(plan.nodes[4].run.config, plan.nodes[0].run.config);
    assert_eq!(
        plan.nodes[4].run.config_assets,
        plan.nodes[2].run.config_assets
    );
}

#[test]
fn instance_overrides_require_an_executable_and_assets_require_config() {
    let fixture = tempfile::tempdir().expect("fixture");
    for overrides in [
        "config: settings.yaml",
        "args: []",
        "config_assets: []",
        "config_assets: [asset.bin]",
    ] {
        write(
            fixture.path(),
            "main.yaml",
            &format!("{PROVIDER}modules:\n  app: {{source: app, {overrides}}}\n"),
        );
        write(fixture.path(), "app/main.yaml", "version: 3\n");
        assert!(matches!(
            DeploymentPlan::load(fixture.path(), false),
            Err(ModuleError::Invalid { module, .. }) if module == "test/app"
        ));
    }
    write(
        fixture.path(),
        "app/main.yaml",
        "version: 3\nrun: {provider: process, bin: app}\n",
    );
    assert!(matches!(
        DeploymentPlan::load(fixture.path(), false),
        Err(ModuleError::Invalid { module, .. }) if module == "test/app"
    ));
    write(
        fixture.path(),
        "main.yaml",
        &format!("{PROVIDER}modules:\n  app: {{source: app, config_assets: []}}\n"),
    );
    assert!(DeploymentPlan::load(fixture.path(), false).is_ok());
}

#[test]
fn replay_last_rejects_volatile_source_before_startup() {
    // Given a retained-data consumer connected to a live-only publisher.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a: {{source: a}}\n  c: {{source: c, in: {{state: {{from: a.state}}}}}}\n"
        ),
    );
    write(fixture.path(), "a/main.yaml", PRODUCER);
    write(
        fixture.path(),
        "c/main.yaml",
        "version: 3\nrun: {provider: process, bin: consumer}\nin:\n  state: {type: test.State, replay: last, buffer: {latest: 1}}\n",
    );
    // When the compatibility of the connection is checked.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then impossible startup replay fails before any process is created.
    assert!(matches!(result, Err(ModuleError::Invalid { .. })));
}

#[test]
fn app_policy_is_carried_in_bindings_without_becoming_project_policy() {
    // Given retained sensor state and a latest-wins consumer.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a: {{source: a}}\n  c: {{source: c, in: {{state: {{from: a.state}}}}}}\n"
        ),
    );
    write(
        fixture.path(),
        "a/main.yaml",
        "version: 3\nrun: {provider: process, bin: producer}\nout:\n  state: {type: test.State, qos: sensor, retention: last}\n",
    );
    write(
        fixture.path(),
        "c/main.yaml",
        "version: 3\nrun: {provider: process, bin: consumer}\nin:\n  state: {type: test.State, replay: last, buffer: {latest: 3}}\n",
    );
    // When app policies are resolved.
    let plan = DeploymentPlan::load(fixture.path(), false).expect("policy-compatible plan");
    // Then the app-owned publication and receive policies survive resolution.
    assert_eq!(
        plan.nodes[0].bindings.outputs["state"].contract.qos,
        QosProfile::Sensor
    );
    assert_eq!(
        plan.nodes[0].bindings.outputs["state"].contract.retention,
        Retention::Last
    );
    assert_eq!(
        plan.nodes[1].bindings.inputs["state"].contract.replay,
        Replay::Last
    );
    assert_eq!(
        plan.nodes[1].bindings.inputs["state"].contract.buffer,
        ReceiveBuffer::Latest(3)
    );
}

#[test]
fn rpc_fan_in_is_rejected_instead_of_broadcasting() {
    // Given two servers and an RPC input explicitly wired to both.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a: {{source: server}}\n  b: {{source: server}}\n  c: {{source: client, in: {{command: {{from: [a.command, b.command]}}}}}}\n"
        ),
    );
    write(
        fixture.path(),
        "server/main.yaml",
        "version: 3\nrun: {provider: process, bin: server}\nout:\n  command: {kind: rpc, type: test.Request, response: test.Response}\n",
    );
    write(
        fixture.path(),
        "client/main.yaml",
        "version: 3\nrun: {provider: process, bin: client}\nin:\n  command: {kind: rpc, type: test.Request, response: test.Response}\n",
    );
    // When a deployment is planned.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then no first-response broadcast call can be created.
    assert!(matches!(result, Err(ModuleError::Invalid { .. })));
}

#[test]
fn child_delegation_rejects_duplicate_endpoint_ownership() {
    // Given two private children claim one public output.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}run: {{provider: process, bin: host}}\nout:\n  state: {{type: test.State}}\nowned_children:\n  first: {{outputs: [state]}}\n  second: {{outputs: [state]}}\n"
        ),
    );
    // When ownership is validated.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then a source cannot be implemented by two delegated processes.
    assert!(matches!(result, Err(ModuleError::Invalid { .. })));
}

#[test]
fn legacy_manifest_is_rejected_at_the_explicit_version_boundary() {
    // Given a v1 root previously accepted by 0.7.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        "version: 1\ndeployment: legacy\nproviders:\n  process: {type: process}\nrun: {provider: process, bin: old}\n",
    );
    // When the v3 planner loads it.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then it cannot silently use the weaker v1 contract.
    assert!(matches!(result, Err(ModuleError::Invalid { .. })));
}

#[test]
fn rpc_alias_preserves_request_and_response_without_caller_redeclarations() {
    // Given a reusable composite exports its server's RPC endpoint.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  service: {{source: service}}\n  client: {{source: client, in: {{command: {{from: service.command}}}}}}\n"
        ),
    );
    write(
        fixture.path(),
        "service/main.yaml",
        "version: 3\nmodules:\n  server: {source: server}\nout:\n  command: {from: server.command}\n",
    );
    write(
        fixture.path(),
        "service/server/main.yaml",
        "version: 3\nrun: {provider: process, bin: server}\nout:\n  command: {kind: rpc, type: test.Request, response: test.Response}\n",
    );
    write(
        fixture.path(),
        "client/main.yaml",
        "version: 3\nrun: {provider: process, bin: client}\nin:\n  command: {kind: rpc, type: test.Request, response: test.Response}\n",
    );
    // When the alias is resolved.
    let plan = DeploymentPlan::load(fixture.path(), false).expect("RPC alias");
    // Then both type halves and the exact server identity survive.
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
    // Given a caller tries to change its app's queue behavior.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a: {{source: a}}\n  c: {{source: c, in: {{state: {{from: a.state, buffer: {{latest: 1}}}}}}}}\n"
        ),
    );
    write(fixture.path(), "a/main.yaml", PRODUCER);
    write(fixture.path(), "c/main.yaml", CONSUMER);
    // When the caller connection is parsed.
    let result = DeploymentPlan::load(fixture.path(), false);
    // Then app-owned policy cannot enter the invocation representation.
    assert!(matches!(result, Err(ModuleError::Yaml { .. })));
}

#[test]
fn reusable_definition_is_checked_without_caller_bindings_or_executable_files() {
    // Given an app requiring a caller's input, provider slot and selected config.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        "version: 3\nrun: {provider: external, bin: missing, config_assets: [model.bin]}\nin: {state: {type: test.State}}\n",
    );
    // When the definition alone is checked.
    let checked = reiny_launch::check_manifest(fixture.path()).expect("definition");
    // Then no executable preparation or deployment bindings are required.
    assert!(checked.is_none());
    assert!(!fixture.path().join(".reiny").exists());
}

#[test]
fn malformed_reusable_definitions_are_rejected_without_a_deployment() {
    // Given definitions that previously bypassed the deployment-only CLI checks.
    for definition in [
        "version: 1\nrun: {provider: process, bin: app}\n",
        "version: 3\n",
        "version: 3\nrun: {provider: process, bin: app}\nmodules: {child: {source: child}}\n",
        "version: 3\nbuild: {type: cargo}\n",
        "version: 3\nrun: {provider: process, bin: app}\nin: {request: {kind: rpc, type: test.Request}}\n",
        "version: 3\nrun: {provider: process, bin: app}\nowned_children: {worker: {inputs: [missing]}}\n",
    ] {
        let fixture = tempfile::tempdir().expect("fixture");
        write(fixture.path(), "main.yaml", definition);
        // When its runtime definition is checked.
        let checked = reiny_launch::check_manifest(fixture.path());
        // Then invalid structure, policies or delegation cannot pass.
        assert!(matches!(checked, Err(ModuleError::Invalid { .. })));
    }
}

#[test]
fn explicit_caller_defaults_preserve_app_owned_endpoint_policies() {
    // Given an invocation that explicitly serializes default policies.
    let fixture = tempfile::tempdir().expect("fixture");
    write(
        fixture.path(),
        "main.yaml",
        &format!(
            "{PROVIDER}modules:\n  a: {{source: a}}\n  c:\n    source: c\n    in:\n      state: {{type: test.State, from: a.state, kind: stream, response: null, qos: default, retention: volatile, replay: live, buffer: fifo}}\n"
        ),
    );
    write(
        fixture.path(),
        "a/main.yaml",
        "version: 3\nrun: {provider: process, bin: producer}\nout: {state: {type: test.State, qos: sensor, retention: last}}\n",
    );
    write(
        fixture.path(),
        "c/main.yaml",
        "version: 3\nrun: {provider: process, bin: consumer}\nin: {state: {type: test.State, replay: last, buffer: {latest: 3}}}\n",
    );
    // When the invocation is parsed and resolved.
    let plan = DeploymentPlan::load(fixture.path(), false).expect("compatible defaults");
    // Then only wiring is taken from the invocation; policies remain app-owned.
    assert_eq!(
        plan.nodes[1].bindings.inputs["state"].contract.buffer,
        ReceiveBuffer::Latest(3)
    );
    assert_eq!(
        plan.nodes[1].bindings.inputs["state"].contract.replay,
        Replay::Last
    );
    assert_eq!(
        plan.nodes[0].bindings.outputs["state"].contract.qos,
        QosProfile::Sensor
    );
    assert_eq!(
        plan.nodes[1].bindings.inputs["state"].sources,
        [endpoint("test/a", "state")]
    );
}

/// A mapping the called module never looks up would leave it on the inherited provider,
/// for instance a simulator where hardware was meant.
#[test]
fn a_provider_slot_the_called_module_does_not_use_is_refused() {
    let fixture = tempfile::tempdir().expect("fixture");
    let dir = fixture.path();
    write(dir, "leaf/main.yaml", PRODUCER);
    write(
        dir,
        "renamed/main.yaml",
        "version: 3\nmodules:\n  leaf: {source: ../leaf, providers: {process: gpu}}\n",
    );
    for (source, slot, used) in [
        ("leaf", "proces", "'process'"),
        ("renamed", "process", "'gpu'"),
    ] {
        write(
            dir,
            "main.yaml",
            &format!(
                "{PROVIDER}  gpu: {{type: process}}\n  remote: {{type: process}}\nmodules:\n  child: {{source: {source}, providers: {{{slot}: remote}}}}\n"
            ),
        );
        let error = DeploymentPlan::load(dir, false).expect_err(slot);
        assert!(
            matches!(&error, ModuleError::Invalid { module, message }
                if module == "test/child" && message.contains(&format!("'{slot}'")) && message.contains(used)),
            "{slot}: {error}"
        );
    }
}

/// A slot is used by the module itself or by a module below it, also under another name.
#[test]
fn a_provider_slot_used_further_down_may_be_mapped() {
    let fixture = tempfile::tempdir().expect("fixture");
    let dir = fixture.path();
    write(dir, "leaf/main.yaml", PRODUCER);
    write(
        dir,
        "passed/main.yaml",
        "version: 3\nmodules:\n  leaf: {source: ../leaf}\n",
    );
    write(
        dir,
        "renamed/main.yaml",
        "version: 3\nmodules:\n  leaf: {source: ../leaf, providers: {process: gpu}}\n",
    );
    write(dir, "stored/table.bin", "table");
    write(
        dir,
        "stored/main.yaml",
        "version: 3\nrun: {provider: process, bin: consumer}\nresources:\n  table: {type: artifact.file, provider: files, source: table.bin}\n",
    );
    write(
        dir,
        "main.yaml",
        &format!(
            "{PROVIDER}  gpu: {{type: process}}\n  remote: {{type: process, bin_dir: remote-bin}}\n  files: {{type: artifact}}\n  other: {{type: artifact}}\nmodules:\n  passed: {{source: passed, providers: {{process: remote}}}}\n  renamed: {{source: renamed, providers: {{gpu: remote}}}}\n  stored: {{source: stored, providers: {{files: other}}}}\n"
        ),
    );
    let plan = DeploymentPlan::load(dir, false).expect("every slot is used");
    for namespace in ["test/passed/leaf", "test/renamed/leaf"] {
        let node = plan.nodes.iter().find(|node| node.namespace == namespace);
        assert!(
            node.expect(namespace)
                .provider
                .bin_dir
                .ends_with("remote-bin"),
            "{namespace}"
        );
    }
}

/// `bundle` renames every executable's slot and keeps the mappings it replaced, also in
/// bundles that exist already.
#[test]
fn mappings_left_over_in_a_bundle_are_accepted() {
    let fixture = tempfile::tempdir().expect("fixture");
    let dir = fixture.path();
    write(
        dir,
        "child/main.yaml",
        &PRODUCER.replace("provider: process", "provider: __bundle_0"),
    );
    write(
        dir,
        "main.yaml",
        &format!(
            "{PROVIDER}  remote: {{type: process}}\n  __bundle_0: {{type: process}}\nmodules:\n  child: {{source: child, providers: {{process: remote}}}}\n"
        ),
    );
    DeploymentPlan::load(dir, false).expect("a bundle");
}

/// One bundled module among source ones does not switch the check off for the others.
#[test]
fn a_bundled_module_does_not_exempt_the_others() {
    let fixture = tempfile::tempdir().expect("fixture");
    let dir = fixture.path();
    write(
        dir,
        "bundled/main.yaml",
        &PRODUCER.replace("provider: process", "provider: __bundle_0"),
    );
    write(dir, "leaf/main.yaml", PRODUCER);
    write(
        dir,
        "main.yaml",
        &format!(
            "{PROVIDER}  remote: {{type: process}}\n  __bundle_0: {{type: process}}\nmodules:\n  bundled: {{source: bundled, providers: {{process: remote}}}}\n  typo: {{source: leaf, providers: {{proces: remote}}}}\n"
        ),
    );
    let error = DeploymentPlan::load(dir, false)
        .expect_err("proces")
        .to_string();
    assert!(
        error.contains("test/typo") && error.contains("'proces'"),
        "{error}"
    );
}
