use std::fs;
use std::path::Path;
use std::process::Command;

use super::tests::{convert, expected, write};
use super::*;

const LEAF_OUT: &str = "version: 5\nimpl: {bin: a}\nout: {x: a.A}\n";
const LEAF_IN: &str = "version: 5\nimpl: {bin: b}\nin: {x: a.A}\n";

fn root(modules: &str) -> String {
    format!(
        "version: 5\ndeployment: d\nengine: zenoh\nproviders: {{p: {{bin_dir: bin}}}}\n\
         modules: {modules}\n"
    )
}

fn files(directory: &Path, files: &[(&str, &str)]) {
    for (name, text) in files {
        write(directory, name, text);
    }
}

fn refused(path: &Path) -> String {
    load(path, false).map(drop).unwrap_err().to_string()
}

#[test]
fn ping_pong_relay_becomes_the_same_plan() {
    let directory = tempfile::tempdir().unwrap();
    let (_, _, found) = convert(
        directory.path(),
        "ping-pong-relay",
        &[
            (
                "main.yaml",
                "version: 5\ndeployment: ping-pong-relay\nengine: zenoh\n\
                 providers: {process: {cargo: {profile: dev}}}\n\
                 modules: {pipeline: {source: apps/pipeline}}\n",
            ),
            (
                "apps/pipeline/main.yaml",
                "version: 5\nmodules:\n\
                 \x20 relay: {source: ../relay, in: {ping: ping.ping}}\n\
                 \x20 pong: {source: ../pong, in: {relayed: relay.relayed}}\n\
                 \x20 ping: {source: ../ping}\n\
                 out: {relay_relayed: relay.relayed, ping_ping: ping.ping}\n",
            ),
            (
                "apps/ping/main.yaml",
                "version: 5\nimpl: {bin: ping}\nout: {ping: ping.Ping}\n",
            ),
            (
                "apps/pong/main.yaml",
                "version: 5\nimpl: {bin: pong}\nin: {relayed: relay.Relayed}\n",
            ),
            (
                "apps/relay/main.yaml",
                "version: 5\nimpl: {bin: relay}\nin: {ping: ping.Ping}\nout: {relayed: relay.Relayed}\n",
            ),
        ],
    );
    let pointers: Vec<_> = (0..3)
        .flat_map(|node| {
            ["build", "provider/bin_dir"].map(|field| format!("/nodes/{node}/{field}"))
        })
        .collect();
    assert_eq!(
        found,
        expected(&pointers.iter().map(String::as_str).collect::<Vec<_>>())
    );
}

#[test]
fn below_a_composite_the_root_calls_provider_and_the_defaults_apply() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    files(
        path,
        &[
            (
                "main.yaml",
                "version: 5\ndeployment: d\nengine: zenoh\nengine_config: z.json5\n\
                 providers: {p: {bin_dir: left}, q: {bin_dir: right}}\nmodules:\n\
                 \x20 outer: {source: outer, provider: q}\n\
                 \x20 sink: {source: in, provider: p, restart: always, in: {x: outer.both}}\n",
            ),
            (
                "outer/main.yaml",
                "version: 5\nmodules:\n  inner: {source: inner}\n  one: {source: ../out}\n\
                 out: {both: [one.x, inner.x]}\n",
            ),
            (
                "outer/inner/main.yaml",
                "version: 5\nmodules: {two: {source: ../../out}}\nout: {x: two.x}\n",
            ),
            ("out/main.yaml", LEAF_OUT),
            ("in/main.yaml", LEAF_IN),
        ],
    );
    let loaded = load(path, false).unwrap();
    let node = |namespace: &str| {
        loaded
            .plan
            .nodes
            .iter()
            .find(|node| node.namespace == namespace)
            .unwrap()
    };
    let nested = node("d/outer/inner/two");
    assert_eq!(nested.run.provider, "q");
    assert_eq!(nested.run.restart, RestartPolicy::Manual);
    assert!(loaded.node_engine_configs[&nested.namespace].ends_with("z.json5"));
    let sources: Vec<_> = node("d/sink").bindings.inputs["x"]
        .sources
        .iter()
        .map(|source| source.namespace.as_str())
        .collect();
    assert_eq!(sources, ["d/outer/one", "d/outer/inner/two"]);
}

#[test]
fn a_source_may_be_the_roots_own_directory_but_no_file_calls_itself() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    files(
        path,
        &[
            ("deployment.yaml", &root("{me: {source: .}}")),
            ("main.yaml", LEAF_OUT),
        ],
    );
    let plan = load(&path.join("deployment.yaml"), false).unwrap().plan;
    assert_eq!(plan.nodes[0].namespace, "d/me");

    files(
        path,
        &[
            ("deployment.yaml", &root("{a: {source: a}}")),
            ("a/main.yaml", "version: 5\nmodules: {b: {source: ../b}}\n"),
            ("b/main.yaml", "version: 5\nmodules: {a: {source: ../a}}\n"),
        ],
    );
    let error = refused(&path.join("deployment.yaml"));
    assert!(
        error.contains("b/main.yaml")
            && error.contains("leads back to")
            && error.contains("a/main.yaml"),
        "{error}"
    );
    write(
        path,
        "a/main.yaml",
        "version: 5\nmodules: {again: {source: .}}\n",
    );
    assert!(refused(&path.join("deployment.yaml")).contains("leads back to"));
}

#[test]
#[allow(clippy::too_many_lines)] // one table
fn composite_and_provider_rules_are_errors_that_name_file_and_key() {
    const COMPOSITE: &str = "version: 5\nmodules: {a: {source: ../out}}\n";
    const COMPONENT: &str = "version: 5\nimpl: {component: c, revision: \"1\"}\n";
    let two = |modules: &str| {
        root(modules).replace("{p: {bin_dir: bin}}", "{p: {bin_dir: bin}, q: {cargo: {}}}")
    };
    let one = root("{c: {source: c}}");
    let mut cases: Vec<(String, String, Vec<String>)> = Vec::new();
    let mut case = |root: String, composite: &str, parts: &[&str]| {
        cases.push((
            root,
            composite.to_owned(),
            parts.iter().map(|&part| part.to_owned()).collect(),
        ));
    };
    for key in [
        "restart: always",
        "on_failure: suspend_deployment",
        "kind: task",
        "config: x.toml",
        "config_assets: []",
        "args: []",
        "engine_config: z.json5",
        "host: h",
    ] {
        let name = key.split(':').next().unwrap();
        case(
            root(&format!("{{c: {{source: c, {key}}}}}")),
            COMPOSITE,
            &["main.yaml", &format!("modules.c.{name}"), "composite"],
        );
        let inner = format!("version: 5\nmodules: {{a: {{source: ../out, {key}}}}}\n");
        case(
            one.clone(),
            &inner,
            &["c/main.yaml", &format!("modules.a.{name}"), "source and in"],
        );
    }
    case(
        one.clone(),
        "version: 5\nmodules: {a: {source: ../out, provider: p}}\n",
        &["c/main.yaml", "modules.a.provider", "source and in"],
    );
    case(
        two("{c: {source: c}}"),
        COMPOSITE,
        &["main.yaml", "modules.c", "provider", "p, q"],
    );
    case(
        two("{c: {source: c, provider: p}}"),
        "version: 5\nmodules: {a: {source: ../component}}\n",
        &[
            "c/main.yaml",
            "a component inside a composite cannot be placed",
            "d/c/a",
        ],
    );
    case(
        root("{c: {source: c, provider: p}}"),
        "version: 5\nmodules: {}\n",
        &["c/main.yaml", "modules"],
    );
    for key in ["impl: {bin: a}", "in: {x: a.A}"] {
        let name = key.split(':').next().unwrap();
        case(
            one.clone(),
            &format!("{COMPOSITE}{key}\n"),
            &["c/main.yaml", &format!("`{name}`")],
        );
    }
    case(
        one.clone(),
        "version: 5\nmodules: {a: {source: ../out}}\nout: {y: [a.x]}\n",
        &["c/main.yaml", "out.y", "two or more"],
    );
    case(
        one.clone(),
        "version: 5\nmodules: {a: {source: ../out}}\nout: {y: a.gone}\n",
        &["c/main.yaml", "a.gone"],
    );
    case(
        one.clone(),
        "version: 5\nmodules: {r: {source: ../rpc}, s: {source: ../rpc}}\nout: {y: [r.x, s.x]}\n",
        &["c/main.yaml", "out.y", "RPC", "one server"],
    );
    for (root, composite, parts) in cases {
        let directory = tempfile::tempdir().unwrap();
        files(
            directory.path(),
            &[
                ("main.yaml", &root),
                ("c/main.yaml", &composite),
                ("out/main.yaml", LEAF_OUT),
                ("component/main.yaml", COMPONENT),
                (
                    "rpc/main.yaml",
                    "version: 5\nimpl: {bin: r}\nout: {x: {type: a.A, response: a.B}}\n",
                ),
            ],
        );
        let error = refused(directory.path());
        for part in parts {
            assert!(
                error.contains(&part),
                "{part}: {error}\n{root}\n{composite}"
            );
        }
    }
}

#[test]
fn connection_errors_name_the_file_the_key_and_the_cure() {
    let sink = |connection: &str| {
        root(&format!(
            "{{one: {{source: out}}, two: {{source: out}}, sink: {{source: in, in: {{x: {connection}}}}}}}"
        ))
    };
    let cases = [
        (
            "one.x",
            "version: 5\nimpl: {bin: b}\nin: {x: a.Other}\n",
            "connect a port of the same type",
        ),
        (
            "one.x",
            "version: 5\nimpl: {bin: b}\nin: {x: {type: a.A, replay: last}}\n",
            "add `retention: last`",
        ),
        ("[one.x, one.x]", LEAF_IN, "name each source once"),
        ("one.gone", LEAF_IN, "one.gone"),
    ];
    for (connection, leaf, cure) in cases {
        let directory = tempfile::tempdir().unwrap();
        files(
            directory.path(),
            &[
                ("main.yaml", &sink(connection)),
                ("out/main.yaml", LEAF_OUT),
                ("in/main.yaml", leaf),
            ],
        );
        let error = refused(directory.path());
        assert!(
            error.contains("main.yaml") && error.contains(cure),
            "{error}"
        );
        // A reference is wrong in the file as a whole, the rest at one key.
        if !connection.ends_with("gone") {
            assert!(error.contains("modules.sink.in.x"), "{error}");
        }
    }
}

fn git(directory: &Path, args: &[&str]) {
    let output = Command::new("git")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "user.name=f",
            "-c",
            "user.email=f@example.invalid",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(directory)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn commit(repository: &Path) {
    git(repository, &["add", "-A"]);
    git(repository, &["commit", "-q", "-m", "fixture"]);
}

/// A deployment whose root calls the composite `pipeline` of a local repository.
fn fetched(repository: &Path, deployment: &Path) {
    git(
        repository,
        &["init", "-q", "--initial-branch=main", "--template="],
    );
    let source = format!(
        "{{camera: {{source: {{git: \"{}\", ref: main, path: pipeline}}}}}}",
        repository.display()
    );
    write(deployment, "main.yaml", &root(&source));
}

#[test]
fn a_git_source_is_pinned_and_its_instances_know_their_checkout() {
    let repository = tempfile::tempdir().unwrap();
    let deployment = tempfile::tempdir().unwrap();
    fetched(repository.path(), deployment.path());
    files(
        repository.path(),
        &[
            (
                "pipeline/main.yaml",
                "version: 5\nmodules: {a: {source: ../leaf}}\n",
            ),
            ("leaf/main.yaml", LEAF_OUT),
        ],
    );
    commit(repository.path());

    let loaded = load(deployment.path(), false).unwrap();
    let checkout = &loaded.checkouts["d/camera/a"];
    assert!(loaded.plan.nodes[0].module_dir.starts_with(checkout));
    assert!(
        checkout.ends_with(
            loaded.plan.module_sources["d/camera"]
                .parent()
                .unwrap()
                .file_name()
                .unwrap()
        )
    );
    assert!(deployment.path().join("lock.yaml").is_file());
}

/// Whatever is wrong in a fetched file, the way to put it right is the same.
#[test]
fn a_later_error_of_a_fetched_file_says_where_to_change_it() {
    for (pipeline, expected) in [
        (
            "version: 5\nmodules: {a: {source: ../leaf, on_failure: suspend_deployment}}\n",
            "on_failure",
        ),
        (
            "version: 5\nmodules: {a: {source: ../leaf}}\nout: {y: a.gone}\n",
            "a.gone",
        ),
        ("version: 3\nrun: {provider: p, bin: a}\n", "version 3"),
    ] {
        let repository = tempfile::tempdir().unwrap();
        let deployment = tempfile::tempdir().unwrap();
        fetched(repository.path(), deployment.path());
        files(
            repository.path(),
            &[
                ("pipeline/main.yaml", pipeline),
                ("leaf/main.yaml", LEAF_OUT),
            ],
        );
        commit(repository.path());

        let error = refused(deployment.path());

        assert!(error.contains(expected), "{error}");
        assert_eq!(error.matches("`reiny update`").count(), 1, "{error}");
        assert_eq!(error.matches("pipeline/main.yaml").count(), 1, "{error}");
    }
    // What is wrong in the root is not put right in the repository.
    let repository = tempfile::tempdir().unwrap();
    let deployment = tempfile::tempdir().unwrap();
    fetched(repository.path(), deployment.path());
    write(repository.path(), "pipeline/main.yaml", LEAF_IN);
    commit(repository.path());
    let error = refused(deployment.path());
    assert!(!error.contains("`reiny update`"), "{error}");
}

#[test]
fn what_a_checkout_names_stays_inside_it() {
    let cases: [(&str, &str); 4] = [
        (
            "version: 5\nmodules: {a: {source: ../..}}\n",
            "leaves the Git checkout",
        ),
        (
            "version: 5\nmodules: {a: {source: {git: \"/srv/other\", ref: main}}}\n",
            "may not reference a local Git repository",
        ),
        ("version: 3\nrun: {provider: p, bin: a}\n", "reiny update"),
        ("", "leaves the Git checkout"),
    ];
    for (pipeline, expected) in cases {
        let repository = tempfile::tempdir().unwrap();
        let deployment = tempfile::tempdir().unwrap();
        fetched(repository.path(), deployment.path());
        fs::create_dir(repository.path().join("pipeline")).unwrap();
        if pipeline.is_empty() {
            // The manifest of the fetched module is a link to a file outside.
            #[cfg(unix)]
            {
                write(deployment.path(), "outside.yaml", LEAF_OUT);
                std::os::unix::fs::symlink(
                    deployment.path().join("outside.yaml"),
                    repository.path().join("pipeline/main.yaml"),
                )
                .unwrap();
            }
            #[cfg(not(unix))]
            continue;
        } else {
            write(repository.path(), "pipeline/main.yaml", pipeline);
        }
        commit(repository.path());
        let error = refused(deployment.path());
        assert!(error.contains(expected), "{expected}: {error}");
    }
}
