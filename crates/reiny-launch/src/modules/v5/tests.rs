use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use serde_json::Value;

use super::*;

pub(super) fn write(directory: &Path, name: &str, text: &str) {
    let path = directory.join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

/// The manifests and engine settings of an example, without its code.
fn copy_example(name: &str, to: &Path) {
    fn copy(from: &Path, to: &Path) {
        for entry in fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            if entry.file_type().unwrap().is_dir() {
                if name != "target" && name != "src" && name != ".reiny" {
                    copy(&entry.path(), &to.join(name));
                }
            } else if [".yaml", ".json", ".json5"]
                .iter()
                .any(|suffix| name.to_string_lossy().ends_with(suffix))
            {
                fs::create_dir_all(to).unwrap();
                fs::copy(entry.path(), to.join(name)).unwrap();
            }
        }
    }
    copy(
        &Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples")
            .join(name),
        to,
    );
}

/// The JSON pointers at which two values differ.
fn differences(old: &Value, new: &Value, at: &str, found: &mut BTreeSet<String>) {
    match (old, new) {
        (Value::Object(old), Value::Object(new)) => {
            for key in old.keys().chain(new.keys()) {
                let at = format!("{at}/{}", key.replace('~', "~0").replace('/', "~1"));
                differences(
                    old.get(key).unwrap_or(&Value::Null),
                    new.get(key).unwrap_or(&Value::Null),
                    &at,
                    found,
                );
            }
        }
        (Value::Array(old), Value::Array(new)) if old.len() == new.len() => {
            for (index, (old, new)) in old.iter().zip(new).enumerate() {
                differences(old, new, &format!("{at}/{index}"), found);
            }
        }
        _ if old == new => {}
        _ => {
            found.insert(at.to_owned());
        }
    }
}

/// Load an example as it is, then as written in version 5 in the same directory.
pub(super) fn convert(
    directory: &Path,
    example: &str,
    files: &[(&str, &str)],
) -> (Value, Loaded, BTreeSet<String>) {
    copy_example(example, directory);
    let old = DeploymentPlan::load(directory, false).unwrap();
    let old = serde_json::to_value(old).unwrap();
    for (name, text) in files {
        write(directory, name, text);
    }
    let loaded = load(directory, false).unwrap();
    let new = serde_json::to_value(&loaded.plan).unwrap();
    let mut found = BTreeSet::new();
    differences(&old, &new, "", &mut found);
    (old, loaded, found)
}

pub(super) fn expected(pointers: &[&str]) -> BTreeSet<String> {
    pointers.iter().map(|&pointer| pointer.to_owned()).collect()
}

#[test]
fn ping_pong_config_becomes_the_same_plan() {
    let directory = tempfile::tempdir().unwrap();
    let (old, loaded, found) = convert(
        directory.path(),
        "ping-pong-config",
        &[
            (
                "main.yaml",
                "version: 5\ndeployment: ping-pong-config\nengine: zenoh\n\
                 providers:\n  process: {cargo: {profile: dev}}\nmodules:\n\
                 \x20 pong: {source: pong, restart: always, config: pong.config.yaml, in: {ping: ping.ping}}\n\
                 \x20 ping: {source: ping, in: {pong: pong.pong}}\n",
            ),
            (
                "ping/main.yaml",
                "version: 5\nimpl: {bin: ping}\nin: {pong: pong.Pong}\nout: {ping: ping.Ping}\n",
            ),
            (
                "pong/main.yaml",
                "version: 5\nimpl: {bin: pong}\nin: {ping: ping.Ping}\nout: {pong: pong.Pong}\n",
            ),
        ],
    );
    assert_eq!(
        found,
        expected(&[
            // Cargo is not asked while loading; preparation fills the build in.
            "/nodes/0/build",
            "/nodes/1/build",
            // A cargo provider has no directory of binaries.
            "/nodes/0/provider/bin_dir",
            "/nodes/1/provider/bin_dir",
            // Written from the root instead of from the leaf: `pong/../pong.config.yaml`.
            "/nodes/1/run/config",
        ])
    );
    let same_file = |path: &str| fs::canonicalize(path).unwrap();
    let old = old["nodes"][1]["run"]["config"].as_str().unwrap();
    let new = loaded.plan.nodes[1].run.config.as_ref().unwrap();
    assert_eq!(same_file(old), same_file(new.to_str().unwrap()));
    assert_eq!(loaded.engine, "zenoh");
    assert_eq!(loaded.cargo_profiles["process"], "dev");
    assert!(loaded.node_engine_configs.is_empty());
}

#[test]
fn owned_child_becomes_the_same_plan() {
    let directory = tempfile::tempdir().unwrap();
    let (_, loaded, found) = convert(
        directory.path(),
        "owned-child",
        &[
            (
                "main.yaml",
                "version: 5\ndeployment: owned-child-example\nengine: zenoh\n\
                 providers:\n  process: {cargo: {profile: dev}}\nmodules:\n\
                 \x20 host: {source: apps/host}\n\
                 \x20 probe: {source: apps/probe, kind: task, in: {state: host.state, adder: host.adder}}\n",
            ),
            (
                "apps/host/main.yaml",
                "version: 5\nimpl: {bin: host, companions: [driver], owned_children: {driver: {outputs: [state, adder]}}}\n\
                 out:\n  state: {type: owned.State, retention: last}\n  adder: {type: owned.Add, response: owned.Sum}\n",
            ),
            (
                "apps/probe/main.yaml",
                "version: 5\nimpl: {bin: probe}\n\
                 in:\n  state: {type: owned.State, replay: last}\n  adder: {type: owned.Add, response: owned.Sum}\n",
            ),
        ],
    );
    assert_eq!(
        found,
        expected(&[
            "/nodes/0/build",
            "/nodes/1/build",
            "/nodes/0/provider/bin_dir",
            "/nodes/1/provider/bin_dir",
        ])
    );
    assert_eq!(
        loaded.plan.nodes[0].bindings.executables,
        ["host", "driver"]
    );
}

#[test]
fn component_placement_becomes_the_same_plan() {
    let directory = tempfile::tempdir().unwrap();
    let (_, loaded, found) = convert(
        directory.path(),
        "component-placement",
        &[
            (
                "main.yaml",
                "version: 5\ndeployment: placement\nengine: zenoh\nproviders:\n\
                 \x20 process: {bin_dir: target/debug}\nhosts:\n\
                 \x20 producer: {bin: placement-sender, engine_config: sender-zenoh.json}\n\
                 \x20 consumer: {bin: placement-receiver, engine_config: zenoh.json}\nmodules:\n\
                 \x20 sender: {source: sender, host: producer, in: {acknowledgement: receiver.acknowledgement}}\n\
                 \x20 receiver: {source: receiver, host: consumer, in: {data: sender.data}}\n",
            ),
            (
                "sender/main.yaml",
                "version: 5\nimpl: {component: sender, revision: \"1\"}\n\
                 in:\n  acknowledgement: {type: placement.Tick, replay: last}\n\
                 out:\n  data: {type: placement.Tick, retention: last}\n",
            ),
            (
                "receiver/main.yaml",
                "version: 5\nimpl: {component: receiver, revision: \"1\"}\n\
                 in:\n  data: {type: placement.Tick, replay: last}\n\
                 out:\n  acknowledgement: {type: placement.Tick, retention: last}\n",
            ),
        ],
    );
    let mut pointers = Vec::new();
    for host in ["consumer", "producer"] {
        // Two providers that differed only in their engine settings become one, and the
        // settings move to the hosts.
        for field in ["spec/provider", "provider/zenoh_config"] {
            pointers.push(format!("/component_hosts/{host}/{field}"));
        }
    }
    assert_eq!(found, pointers.into_iter().collect());
    assert!(loaded.host_engine_configs["producer"].ends_with("sender-zenoh.json"));
    assert!(loaded.host_engine_configs["consumer"].ends_with("zenoh.json"));
    assert!(loaded.node_engine_configs.is_empty() && loaded.cargo_profiles.is_empty());
}

#[test]
fn ping_pong_service_becomes_the_same_plan() {
    let directory = tempfile::tempdir().unwrap();
    let (_, loaded, found) = convert(
        directory.path(),
        "ping-pong-service",
        &[
            (
                "main.yaml",
                "version: 5\ndeployment: ping-pong-service\nengine: zenoh\nengine_config: root.json5\n\
                 providers:\n  process: {cargo: {}}\nmodules:\n\
                 \x20 calc: {source: calc, restart: always, engine_config: calc.json5}\n\
                 \x20 asker: {source: asker, in: {adder: calc.adder}}\n",
            ),
            (
                "calc/main.yaml",
                "version: 5\nimpl: {bin: calc}\nout:\n  adder: {type: calc.Add, response: calc.Sum}\n",
            ),
            (
                "asker/main.yaml",
                "version: 5\nimpl: {bin: asker}\nin:\n  adder: {type: calc.Add, response: calc.Sum}\n",
            ),
        ],
    );
    assert_eq!(
        found,
        expected(&[
            "/nodes/0/build",
            "/nodes/1/build",
            "/nodes/0/provider/bin_dir",
            "/nodes/1/provider/bin_dir",
        ])
    );
    // A call's settings replace the root's.
    let config = |namespace: &str| {
        loaded.node_engine_configs[&format!("ping-pong-service/{namespace}")].clone()
    };
    assert!(config("calc").ends_with("calc.json5"));
    assert!(config("asker").ends_with("root.json5"));
    assert_eq!(loaded.cargo_profiles["process"], "release");
}

#[test]
fn a_list_of_sources_is_a_fan_in() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    write(
        path,
        "main.yaml",
        "version: 5\ndeployment: d\nengine: zenoh\nproviders: {p: {bin_dir: bin}}\nmodules:\n\
         \x20 one: {source: out}\n  two: {source: out}\n\
         \x20 sink: {source: in, in: {x: [two.x, one.x]}}\n",
    );
    write(
        path,
        "out/main.yaml",
        "version: 5\nimpl: {bin: a}\nout: {x: a.A}\n",
    );
    write(
        path,
        "in/main.yaml",
        "version: 5\nimpl: {bin: b}\nin: {x: a.A}\n",
    );
    let plan = load(path, false).unwrap().plan;
    let sink = plan
        .nodes
        .iter()
        .find(|node| node.namespace == "d/sink")
        .unwrap();
    let sources: Vec<_> = sink.bindings.inputs["x"]
        .sources
        .iter()
        .map(|source| source.namespace.as_str())
        .collect();
    assert_eq!(sources, ["d/two", "d/one"]);
}

#[test]
fn named_ports_becomes_the_same_plan() {
    let directory = tempfile::tempdir().unwrap();
    let request = "{type: named.Request, response: named.Value}";
    let leaf = format!(
        "version: 5\nimpl: {{bin: named-ports}}\n\
         in: {{left: named.Value, right: named.Value, call_first: {request}, call_second: {request}}}\n\
         out: {{first: named.Value, second: named.Value, rpc_first: {request}, rpc_second: {request}}}\n"
    );
    let (_, _, found) = convert(
        directory.path(),
        "named-ports",
        &[
            (
                "main.yaml",
                "version: 5\ndeployment: named-ports\nengine: zenoh\nproviders: {process: {cargo: {profile: dev}}}\n\
                 modules:\n  proof: {source: apps/proof, in: {left: proof.first, right: proof.second, \
                 call_first: proof.rpc_first, call_second: proof.rpc_second}}\n",
            ),
            ("apps/proof/main.yaml", &leaf),
        ],
    );
    assert_eq!(
        found,
        expected(&["/nodes/0/build", "/nodes/0/provider/bin_dir"])
    );
}

#[test]
fn ping_pong_fanout_becomes_the_same_plan() {
    let directory = tempfile::tempdir().unwrap();
    let (_, _, found) = convert(
        directory.path(),
        "ping-pong-fanout",
        &[
            (
                "main.yaml",
                "version: 5\ndeployment: ping-pong-fanout\nengine: zenoh\nproviders: {process: {cargo: {profile: dev}}}\n\
                 modules:\n\
                 \x20 pong-1: {source: pong, restart: always, in: {ping: ping.ping}}\n\
                 \x20 pong-2: {source: pong, restart: always, in: {ping: ping.ping}}\n\
                 \x20 pong-3: {source: pong, restart: always, in: {ping: ping.ping}}\n\
                 \x20 ping: {source: ping, in: {pong_1: pong-1.pong, pong_2: pong-2.pong, pong_3: pong-3.pong}}\n",
            ),
            (
                "ping/main.yaml",
                "version: 5\nimpl: {bin: ping}\n\
                 in: {pong_1: pong.Pong, pong_2: pong.Pong, pong_3: pong.Pong}\nout: {ping: ping.Ping}\n",
            ),
            (
                "pong/main.yaml",
                "version: 5\nimpl: {bin: pong}\nin: {ping: ping.Ping}\nout: {pong: pong.Pong}\n",
            ),
        ],
    );
    let pointers: Vec<_> = (0..4)
        .flat_map(|node| {
            ["build", "provider/bin_dir"].map(|field| format!("/nodes/{node}/{field}"))
        })
        .collect();
    assert_eq!(found, pointers.into_iter().collect());
}

/// Load `old`, then `new` over it in the same directory, and expect the same plan.
fn assert_same_plan(old: &[(&str, &str)], new: &[(&str, &str)]) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    for (name, text) in old {
        write(path, name, text);
    }
    let before = serde_json::to_value(DeploymentPlan::load(path, false).unwrap()).unwrap();
    for (name, text) in new {
        write(path, name, text);
    }
    let after = serde_json::to_value(load(path, false).unwrap().plan).unwrap();
    let mut found = BTreeSet::new();
    differences(&before, &after, "", &mut found);
    assert_eq!(found, BTreeSet::new());
}

/// Every setting of a call with a value that is not its default, so that losing one shows.
#[test]
fn settings_of_a_call_that_are_not_the_default_become_the_same_plan() {
    assert_same_plan(
        &[
            ("a/c.toml", ""),
            ("a/asset.txt", ""),
            (
                "main.yaml",
                "version: 3\ndeployment: d\nproviders: {p: {type: process, bin_dir: bin}}\n\
                 modules: {a: {source: a}, b: {source: b}}\n",
            ),
            (
                "a/main.yaml",
                "version: 3\nrun: {provider: p, bin: a, kind: task, args: [--fast], \
                 config: c.toml, config_assets: [asset.txt], on_failure: suspend_deployment}\n",
            ),
            (
                "b/main.yaml",
                "version: 3\nrun: {provider: p, bin: b, restart: always}\n",
            ),
        ],
        &[
            (
                "main.yaml",
                "version: 5\ndeployment: d\nengine: zenoh\nproviders: {p: {bin_dir: bin}}\n\
                 modules:\n  a: {source: a, kind: task, args: [--fast], config: a/c.toml, \
                 config_assets: [asset.txt], on_failure: suspend_deployment}\n  \
                 b: {source: b, restart: always}\n",
            ),
            ("a/main.yaml", "version: 5\nimpl: {bin: a}\n"),
            ("b/main.yaml", "version: 5\nimpl: {bin: b}\n"),
        ],
    );
}

#[test]
fn the_failure_policy_of_a_host_becomes_the_same_plan() {
    assert_same_plan(
        &[
            (
                "main.yaml",
                "version: 4\ndeployment: d\nproviders: {p: {type: process, bin_dir: bin}}\n\
                 component_hosts: {h: {provider: p, bin: h, on_failure: suspend_deployment}}\n\
                 placement: {d/c: h}\nmodules: {c: {source: c}}\n",
            ),
            (
                "c/main.yaml",
                "version: 4\ncomponent: {factory: c, factory_revision: \"1\"}\n",
            ),
        ],
        &[
            (
                "main.yaml",
                "version: 5\ndeployment: d\nengine: zenoh\nproviders: {p: {bin_dir: bin}}\n\
                 hosts: {h: {bin: h, on_failure: suspend_deployment}}\n\
                 modules: {c: {source: c, host: h}}\n",
            ),
            ("c/main.yaml", COMPONENT),
        ],
    );
}

/// Who only replaces `run` by `impl` would lose what is named here, without an error.
#[test]
fn an_older_definition_says_which_of_its_keys_move_to_the_root() {
    for (leaf, moved) in [
        (
            "version: 3\nrun: {provider: p, bin: a, on_failure: suspend_deployment, restart: always}\n",
            "move `provider`, `restart`, `on_failure`",
        ),
        (
            "version: 4\ncomponent: {factory: c, factory_revision: \"1\", config: c.toml}\n",
            "move `config`",
        ),
        (
            "version: 3\nmodules: {x: {source: ../b, args: [a], providers: {x: y}}}\n",
            "move `providers`, `args`",
        ),
    ] {
        let error = refused(ROOT, leaf);
        assert!(error.contains(moved), "{moved}: {error}");
        assert!(
            error.contains("to the call in the root") && error.contains("composite"),
            "{error}"
        );
    }
    let composite = refused(ROOT, "version: 3\nmodules: {x: {source: ../b}}\n");
    assert!(
        composite.contains("keep `modules`") && composite.contains("`out: {port: child.port}`"),
        "{composite}"
    );
    assert!(!composite.contains("`impl: {"), "{composite}");
    let error = refused(ROOT, "version: 3\nrun: {bin: a}\n");
    assert!(!error.contains("to the call in the root"), "{error}");
}

#[test]
fn the_public_loader_reads_version_5() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    write(
        path,
        "main.yaml",
        "version: 5\ndeployment: d\nengine: zenoh\nengine_config: z.json5\n\
         providers: {p: {bin_dir: bin}, c: {cargo: {}}}\n\
         modules: {a: {source: a, provider: p}, b: {source: a, provider: c}}\n",
    );
    write(path, "a/main.yaml", BIN);

    let plan = DeploymentPlan::load(path, false).unwrap();

    assert_eq!(plan.engine.as_deref(), Some("zenoh"));
    let config = plan.nodes[0].engine_config.as_ref().unwrap();
    assert!(config.ends_with("z.json5"));
    let json = serde_json::to_value(&plan).unwrap();
    assert!(json["nodes"][0]["provider"].get("bin_dir").is_some());
    // A `cargo` provider has no directory of binaries to report.
    assert!(json["nodes"][1]["provider"].get("bin_dir").is_none());
    assert!(plan.native_processes().any(|(_, _, builds, _)| builds));
}

const ROOT: &str = "version: 5\ndeployment: d\nengine: zenoh\n\
    providers: {p: {bin_dir: bin}}\nmodules: {a: {source: a}}\n";
const BIN: &str = "version: 5\nimpl: {bin: a}\n";
const COMPONENT: &str = "version: 5\nimpl: {component: c, revision: \"1\"}\n";

fn refused(root: &str, leaf: &str) -> String {
    let directory = tempfile::tempdir().unwrap();
    write(directory.path(), "main.yaml", root);
    write(directory.path(), "a/main.yaml", leaf);
    write(directory.path(), "b/main.yaml", COMPONENT);
    load(directory.path(), false)
        .map(drop)
        .unwrap_err()
        .to_string()
}

#[test]
#[allow(clippy::too_many_lines)] // one table
fn errors_name_the_file_the_key_and_the_way_on() {
    let root = |from: &str, to: &str| {
        assert!(ROOT.contains(from), "{from}");
        ROOT.replace(from, to)
    };
    let two = "{p: {bin_dir: bin}, q: {cargo: {}}}";
    let hosted = "version: 5\ndeployment: d\nengine: zenoh\nproviders: {p: {bin_dir: bin}}\n\
                  hosts: {h: {bin: h}}\nmodules: {a: {source: a, host: h}}\n";
    let cases: Vec<(String, &str, &[&str])> = vec![
        (
            "version: 3\ndeployment: d\n".into(),
            BIN,
            &["main.yaml", "version 3", "version: 5"],
        ),
        (
            ROOT.into(),
            "version: 4\ncomponent: {factory: c, factory_revision: \"1\"}\n",
            &["a/main.yaml", "version 4", "impl"],
        ),
        (BIN.into(), BIN, &["main.yaml", "deployment"]),
        (
            format!("{ROOT}impl: {{bin: a}}\n"),
            BIN,
            &["main.yaml", "impl", "two files"],
        ),
        (root("engine: zenoh\n", ""), BIN, &["main.yaml", "engine"]),
        (root("zenoh\n", "\"\"\n"), BIN, &["main.yaml", "engine"]),
        (
            root("engine: zenoh\n", "engine: zenoh\nengine_config: ~\n"),
            BIN,
            &[
                "main.yaml",
                "`engine_config` has no value",
                "leave the key out",
            ],
        ),
        (
            root("source: a}", "source: a, on_failure: ~}"),
            BIN,
            &["`modules.a.on_failure` has no value"],
        ),
        (
            root("{bin_dir: bin}", "{bin_dir: bin, cargo: {}}"),
            BIN,
            &["providers.p", "exactly one of bin_dir or cargo"],
        ),
        (
            root("{bin_dir: bin}", "{type: process, bin_dir: bin}"),
            BIN,
            &["main.yaml", "type", "bin_dir"],
        ),
        (
            root("{p: {bin_dir: bin}}", two),
            BIN,
            &["modules.a", "provider", "p, q"],
        ),
        (
            root("source: a}", "source: a, provider: x}"),
            BIN,
            &["modules.a.provider", "`x`"],
        ),
        (
            root("source: a}", "source: a, host: h}"),
            BIN,
            &["modules.a.host", "a binary"],
        ),
        (ROOT.into(), COMPONENT, &["modules.a", "host"]),
        (
            hosted.replace("host: h}", "host: h, restart: always}"),
            COMPONENT,
            &["modules.a.restart", "hosts"],
        ),
        (
            hosted.replace("host: h}", "host: x}"),
            COMPONENT,
            &["modules.a.host", "`x`"],
        ),
        (
            root("source: a}", "source: a, in: {x: a.y}}"),
            BIN,
            &["modules.a.in", "a/main.yaml", "`x`"],
        ),
        (
            ROOT.into(),
            "version: 5\nimpl: {bin: a}\nin: {x: a.A}\n",
            &["modules.a.in", "a/main.yaml", "`x`"],
        ),
        (
            root("source: a}", "source: a, in: {x: [a.y]}}"),
            "version: 5\nimpl: {bin: a}\nin: {x: a.A}\n",
            &["modules.a.in.x", "two or more"],
        ),
        (
            root("source: a}", "source: a, in: {x: {from: a.y}}}"),
            "version: 5\nimpl: {bin: a}\nin: {x: a.A}\n",
            &["modules.a.in.x", "child.port"],
        ),
        (
            root("source: a}", "source: a, in: {x: a.gone}}"),
            "version: 5\nimpl: {bin: a}\nin: {x: a.A}\n",
            &["main.yaml", "a.gone"],
        ),
        (
            ROOT.into(),
            "version: 5\nimpl: {bin: a}\nin: {x: {type: a.A}}\n",
            &["a/main.yaml", "write `x: a.A`"],
        ),
        (
            root(
                "modules: {a: {source: a}}",
                "modules: {a: {source: a, config: none.toml}}",
            ),
            BIN,
            &["main.yaml", "none.toml"],
        ),
    ];
    for (root, leaf, parts) in cases {
        let error = refused(&root, leaf);
        for part in parts {
            assert!(error.contains(part), "{part}: {error}\n{root}\n{leaf}");
        }
    }
}

#[test]
fn a_component_host_takes_its_engine_config_into_the_prepared_file() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    write(
        path,
        "main.yaml",
        "version: 5\ndeployment: d\nengine: zenoh\nproviders: {p: {bin_dir: bin}}\n\
         hosts: {h: {bin: h, engine_config: z.json5}}\nmodules: {a: {source: a, host: h}}\n",
    );
    write(path, "a/main.yaml", COMPONENT);
    write(path, "z.json5", "{}");
    fs::create_dir_all(path.join("bin")).unwrap();
    fs::copy(std::env::current_exe().unwrap(), path.join("bin/h")).unwrap();

    let plan = DeploymentPlan::load(path, false).unwrap();
    let declared = plan.component_hosts["h"].engine_config.as_ref().unwrap();
    assert!(declared.ends_with("z.json5"));
    let prepared = plan.prepare().unwrap();

    let frozen = prepared.component_hosts["h"].engine_config.clone().unwrap();
    assert!(
        frozen.starts_with(path.canonicalize().unwrap().join(".reiny")),
        "{frozen:?}"
    );
    let file = path.join("plan.json");
    prepared.write_file(&file).unwrap();
    let written: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    assert_eq!(written["version"], 3);
    let read = crate::PreparedDeployment::load_file(&file).unwrap();
    assert_eq!(
        read.component_hosts["h"].engine_config,
        Some(frozen.clone())
    );
    // Its bytes are part of what is checked.
    fs::write(&frozen, "{ }").unwrap();
    assert!(read.verify().is_err());
}

/// The version is looked at only where looking takes nothing away from the loader.
#[cfg(unix)]
#[test]
fn a_manifest_that_is_a_pipe_is_read_once() {
    let directory = tempfile::tempdir().unwrap();
    let pipe = directory.path().join("pipe.yaml");
    let made = std::process::Command::new("mkfifo")
        .arg(&pipe)
        .status()
        .unwrap();
    assert!(made.success());
    let writer = pipe.clone();
    std::thread::spawn(move || {
        fs::write(
            writer,
            "version: 3\ndeployment: d\nproviders: {p: {type: process}}\nrun: {provider: p, bin: w}\n",
        )
    });
    let (sent, loaded) = std::sync::mpsc::channel();
    std::thread::spawn(move || sent.send(DeploymentPlan::load(&pipe, false).map(drop)));

    let loaded = loaded.recv_timeout(std::time::Duration::from_secs(10));

    assert!(matches!(loaded, Ok(Ok(()))), "{loaded:?}");
}

/// Also while another writer of the lock file is waited for.
#[test]
fn loading_version_5_can_be_cancelled() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().to_path_buf();
    write(&path, "main.yaml", ROOT);
    write(&path, "a/main.yaml", BIN);
    fs::create_dir_all(path.join(".reiny")).unwrap();
    let lock = fs::File::create(path.join(".reiny/source.lock")).unwrap();
    lock.lock().unwrap();
    let cancel = crate::CancelToken::default();
    let (sent, loaded) = std::sync::mpsc::channel();
    let token = cancel.clone();
    std::thread::spawn(move || {
        let outcome = DeploymentPlan::load_with(&path, false, &token);
        sent.send(outcome.map(drop))
    });
    // It waits for the lock rather than failing.
    let waited = loaded.recv_timeout(std::time::Duration::from_millis(500));
    assert!(waited.is_err(), "{waited:?}");

    cancel.cancel();

    let outcome = loaded
        .recv_timeout(std::time::Duration::from_secs(10))
        .unwrap();
    assert!(
        matches!(outcome, Err(crate::PrepareError::Cancelled)),
        "{outcome:?}"
    );
}

/// A version 5 plan is given bindings that a program of an older reiny refuses, and its
/// engine is part of what decides whether a process is kept.
#[test]
fn a_version_5_plan_has_bindings_of_version_4_and_its_engine_in_the_fingerprint() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    fs::create_dir_all(path.join("bin")).unwrap();
    for bin in ["h", "a"] {
        fs::copy(std::env::current_exe().unwrap(), path.join("bin").join(bin)).unwrap();
    }
    write(path, "a/main.yaml", BIN);
    write(path, "c/main.yaml", COMPONENT);
    // Processes and hosted components cannot be mixed, so there is a plan of each.
    let prepare = |engine: &str, rest: &str| {
        write(
            path,
            "main.yaml",
            &format!(
                "version: 5\ndeployment: d\nengine: {engine}\nproviders: {{p: {{bin_dir: bin}}}}\n{rest}\n"
            ),
        );
        DeploymentPlan::load(path, false)
            .unwrap()
            .prepare()
            .unwrap()
    };
    let module = "modules: {a: {source: a}}";
    let component = "hosts: {h: {bin: h}}\nmodules: {c: {source: c, host: h}}";

    let (one, other) = (prepare("one", module), prepare("other", module));
    assert_eq!(one.nodes[0].bindings.version, 4);
    assert_ne!(one.nodes[0].fingerprint, other.nodes[0].fingerprint);

    let (one, other) = (prepare("one", component), prepare("other", component));
    assert_eq!(one.components[0].bindings.version, 4);
    assert_ne!(
        one.components[0].fingerprint,
        other.components[0].fingerprint
    );
    assert_ne!(
        one.component_hosts["h"].fingerprint,
        other.component_hosts["h"].fingerprint
    );
}

/// Another setting of the engine replaces what runs, and the frozen file is checked.
#[test]
fn an_engine_config_is_fingerprinted_and_verified() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    fs::create_dir_all(path.join("bin")).unwrap();
    for bin in ["h", "a"] {
        fs::copy(std::env::current_exe().unwrap(), path.join("bin").join(bin)).unwrap();
    }
    write(path, "a/main.yaml", BIN);
    write(path, "c/main.yaml", COMPONENT);
    let prepare = |settings: &str, rest: &str| {
        write(path, "z.json5", settings);
        write(
            path,
            "main.yaml",
            &format!(
                "version: 5\ndeployment: d\nengine: zenoh\nengine_config: z.json5\n\
                 providers: {{p: {{bin_dir: bin}}}}\n{rest}\n"
            ),
        );
        DeploymentPlan::load(path, false)
            .unwrap()
            .prepare()
            .unwrap()
    };

    let component =
        "hosts: {h: {bin: h, engine_config: z.json5}}\nmodules: {c: {source: c, host: h}}";
    let (one, other) = (prepare("{}", component), prepare("{ }", component));
    assert_ne!(
        one.component_hosts["h"].fingerprint,
        other.component_hosts["h"].fingerprint
    );

    let module = "modules: {a: {source: a}}";
    let (one, other) = (prepare("{}", module), prepare("{ }", module));
    assert_ne!(one.nodes[0].fingerprint, other.nodes[0].fingerprint);
    other.verify().unwrap();
    let frozen = other.nodes[0].engine_config.as_ref().unwrap();
    fs::write(frozen.with_file_name("beside"), "").unwrap();
    assert!(other.verify().is_err());
}

/// A plan that names its engine has bindings that a program of an older reiny refuses, and
/// one that names none has those of version 3.
#[test]
fn the_check_of_a_plan_holds_bindings_to_its_engine() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    write(
        path,
        "main.yaml",
        "version: 5\ndeployment: d\nengine: zenoh\nproviders: {p: {bin_dir: bin}}\n\
         modules: {a: {source: a}}\n",
    );
    write(path, "a/main.yaml", BIN);
    fs::create_dir_all(path.join("bin")).unwrap();
    fs::copy(std::env::current_exe().unwrap(), path.join("bin/a")).unwrap();
    let mut prepared = DeploymentPlan::load(path, false)
        .unwrap()
        .prepare()
        .unwrap();
    let check = |nodes: &[crate::PreparedModule], engine| {
        crate::prepared::validate_legacy("d", "d", nodes, engine).map_err(|error| error.to_string())
    };

    check(&prepared.nodes, Some("zenoh")).unwrap();
    assert!(
        check(&prepared.nodes, None)
            .unwrap_err()
            .contains("bindings")
    );
    prepared.nodes[0].bindings.version = 3;
    assert!(
        check(&prepared.nodes, Some("zenoh"))
            .unwrap_err()
            .contains("bindings")
    );
    check(&prepared.nodes, None).unwrap();
}
