//! Build real crates against the generated code: `describe` alone cannot tell whether
//! the Rust that `compile` writes is valid.
#![cfg(feature = "compile")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn write(root: &Path, relative: &str, text: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

/// A fresh directory in Cargo's temporary directory, holding a Cargo project.
struct Project {
    root: PathBuf,
}

impl Project {
    fn new(name: &str) -> Self {
        let root = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("codegen-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        // The workspace lock keeps `--offline` to versions this test run already has.
        let lock = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock");
        std::fs::copy(lock, root.join("Cargo.lock")).unwrap();
        Self { root }
    }

    fn file(&self, relative: &str, text: &str) {
        write(&self.root, relative, text);
    }

    /// `Cargo.toml` and `build.rs` of the package in `directory`.
    fn package(&self, directory: &str, name: &str, extra: &str, dependencies: &str) {
        let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let crates = crates.display();
        self.file(
            &format!("{directory}/Cargo.toml"),
            &format!(
                "[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n{extra}\n\
                 [dependencies]\nprost = \"0.14\"\nreiny = {{ path = '{crates}/reiny' }}\n{dependencies}\n\
                 [build-dependencies]\nreiny-build = {{ path = '{crates}/reiny-build' }}\n"
            ),
        );
        self.file(
            &format!("{directory}/build.rs"),
            "fn main() { reiny_build::compile().expect(\"codegen\"); }\n",
        );
    }

    /// A single package whose `schema.yaml` lists `(alias, proto, message)`.
    fn single(name: &str, types: &[(&str, &str, &str)], extra: &str) -> Self {
        let project = Self::new(name);
        project.package(".", &format!("codegen-{name}"), "\n[workspace]\n", "");
        let mut schema =
            String::from("version: 3\nschema:\n  project: {name: app}\n  exported_types:\n");
        for (alias, proto, message) in types {
            writeln!(
                schema,
                "    {alias}: {{proto: {proto}, message: {message}}}"
            )
            .unwrap();
        }
        schema.push_str(extra);
        project.file("schema.yaml", &schema);
        project
    }

    fn main(&self, body: &str) {
        self.file(
            "src/main.rs",
            &format!(
                "#[allow(dead_code, unused_imports)]\n\
                 mod generated {{ include!(concat!(env!(\"OUT_DIR\"), \"/reiny_generated.rs\")); }}\n{body}"
            ),
        );
    }

    fn cargo(&self, subcommand: &str) -> Output {
        Command::new(env!("CARGO"))
            .args([subcommand, "--quiet", "--offline"])
            .current_dir(&self.root)
            .env(
                "CARGO_TARGET_DIR",
                Path::new(env!("CARGO_TARGET_TMPDIR")).join("codegen-target"),
            )
            .output()
            .unwrap()
    }

    fn succeed(&self, subcommand: &str) -> String {
        let output = self.cargo(subcommand);
        assert!(
            output.status.success(),
            "cargo {subcommand}:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    }
}

const PROTO: &str = "syntax = \"proto3\";\n";

/// Names that prost rewrites: acronyms, lower case, nesting, camel case and keyword
/// packages, and keywords that cannot be raw identifiers.
#[test]
fn generated_paths_follow_prost_names() {
    let types = [
        ("Imu", "proto/app.proto", "app.IMUData"),
        ("Server", "proto/app.proto", "app.HTTPServer"),
        ("Snake", "proto/app.proto", "app.joint_state"),
        ("Inner", "proto/app.proto", "app.Outer.Inner"),
        ("Deep", "proto/app.proto", "app.Outer.Inner.LEDState"),
        ("Keyword", "proto/app.proto", "app.Self"),
        ("Camel", "proto/camel.proto", "myRobot.armV2.State"),
        ("Typed", "proto/keyword.proto", "type.State"),
        ("Own", "proto/own.proto", "self.State"),
    ];
    let project = Project::single(
        "names",
        &types,
        "  services:\n    Calibrate: {request: Imu, response: Deep}\n",
    );
    project.file(
        "proto/app.proto",
        &format!(
            "{PROTO}package app;\nmessage IMUData {{}}\nmessage HTTPServer {{}}\nmessage joint_state {{}}\n\
             message Outer {{ message Inner {{ message LEDState {{}} LEDState led = 1; }} Inner inner = 1; }}\n\
             message Self {{}}\n"
        ),
    );
    project.file(
        "proto/camel.proto",
        &format!("{PROTO}package myRobot.armV2;\nmessage State {{}}\n"),
    );
    project.file(
        "proto/keyword.proto",
        &format!("{PROTO}package type;\nmessage State {{}}\n"),
    );
    project.file(
        "proto/own.proto",
        &format!("{PROTO}package self;\nmessage State {{}}\n"),
    );
    let mut body = String::from("fn main() {\n");
    for (alias, _, message) in types {
        writeln!(
            body,
            "    assert_eq!(<generated::exported_types::{alias} as reiny::MessageType>::TYPE_NAME, \"{message}\");"
        )
        .unwrap();
    }
    body.push_str("}\n");
    project.main(&body);
    project.succeed("run");
}

/// Schema crates point each other at types through `extern_path`, a second place that
/// has to spell prost's names.
#[test]
fn a_schema_crate_refers_to_prost_names_of_its_dependency() {
    let project = Project::new("parts");
    project.file(
        "Cargo.toml",
        "[workspace]\nmembers = [\"geometry\", \"msg\"]\nresolver = \"3\"\n",
    );
    project.package(
        "geometry",
        "parts-geometry",
        "links = \"parts-geometry\"\n",
        "",
    );
    project.package(
        "msg",
        "parts-msg",
        "links = \"parts-msg\"\n",
        "parts-geometry = { path = '../geometry' }\n",
    );
    for directory in ["geometry", "msg"] {
        project.file(&format!("{directory}/src/lib.rs"), "reiny::schema!();\n");
    }
    project.file(
        "schema.yaml",
        "version: 3\nschema:\n  shared_types:\n\
         \x20   Pose: {proto: proto/geometry/pose.proto, message: robotGeo.IMUPose}\n\
         \x20   Command: {proto: proto/msg/command.proto, message: robotMsg.Command}\n\
         \x20 schema_crates:\n\
         \x20   geometry: {crate: parts-geometry, protos: [proto/geometry/pose.proto]}\n\
         \x20   msg: {crate: parts-msg, protos: [proto/msg/command.proto], depends_on: [geometry]}\n",
    );
    project.file(
        "proto/geometry/pose.proto",
        &format!("{PROTO}package robotGeo;\nmessage IMUPose {{ message RPYAngles {{}} RPYAngles angles = 1; }}\n"),
    );
    project.file(
        "proto/msg/command.proto",
        &format!("{PROTO}package robotMsg;\nimport \"pose.proto\";\nmessage Command {{ robotGeo.IMUPose pose = 1; robotGeo.IMUPose.RPYAngles angles = 2; }}\n"),
    );
    project.succeed("build");
}

#[test]
fn editing_an_imported_proto_rebuilds() {
    let project = Project::single(
        "imports",
        &[("Command", "proto/app.proto", "app.Command")],
        "",
    );
    project.file(
        "proto/app.proto",
        &format!("{PROTO}package app;\nimport \"geo/vector.proto\";\nmessage Command {{ geo.Vector v = 1; }}\n"),
    );
    project.file(
        "proto/geo/vector.proto",
        &format!("{PROTO}package geo;\nmessage Vector {{ double x = 1; }}\n"),
    );
    project.main(
        "fn main() { println!(\"{:016x}\", <generated::exported_types::Command as reiny::MessageType>::SCHEMA_FINGERPRINT); }\n",
    );
    let before = project.succeed("run");
    // Cargo compares modification times.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    project.file(
        "proto/geo/vector.proto",
        &format!("{PROTO}package geo;\nmessage Vector {{ double x = 1; double y = 2; }}\n"),
    );
    assert_ne!(before, project.succeed("run"), "the old schema was kept");
}

/// `REINY_SOURCE_ROOT` bounds the build script's search, and setting it runs the script again.
#[test]
fn a_real_build_stops_its_search_at_the_source_root() {
    let project = Project::new("source-root");
    project.package(
        "checkout",
        "codegen-source-root",
        "
[workspace]
",
        "",
    );
    std::fs::copy(
        project.root.join("Cargo.lock"),
        project.root.join("checkout/Cargo.lock"),
    )
    .unwrap();
    project.file("checkout/src/lib.rs", "");
    project.file(
        "schema.yaml",
        "version: 3
schema:
  project: {name: app}
",
    );
    let run = |source_root: Option<&Path>| {
        let mut command = Command::new(env!("CARGO"));
        command
            .args(["build", "--quiet", "--offline"])
            .current_dir(project.root.join("checkout"))
            .env_remove("REINY_SOURCE_ROOT")
            .env(
                "CARGO_TARGET_DIR",
                Path::new(env!("CARGO_TARGET_TMPDIR")).join("codegen-target"),
            );
        if let Some(root) = source_root {
            command.env("REINY_SOURCE_ROOT", root);
        }
        let output = command.output().unwrap();
        (
            output.status.success(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    };
    let (built, stderr) = run(None);
    assert!(built, "{stderr}");
    let (built, stderr) = run(Some(&project.root.join("checkout")));
    assert!(
        !built && stderr.contains("inside the Git checkout"),
        "{stderr}"
    );
}

/// The leaves of a package are bounded by the variable too, read by the real build script.
#[cfg(unix)]
#[test]
fn a_real_build_reads_no_leaf_from_outside_the_source_root() {
    let project = Project::new("source-root-leaf");
    project.package(
        "checkout",
        "codegen-source-root-leaf",
        "
[workspace]
",
        "",
    );
    std::fs::copy(
        project.root.join("Cargo.lock"),
        project.root.join("checkout/Cargo.lock"),
    )
    .unwrap();
    project.file("checkout/src/lib.rs", "");
    project.file(
        "checkout/schema.yaml",
        "version: 3\nschema:\n  project: {name: app}\n",
    );
    project.file("outside.yaml", "version: 5\nimpl: {bin: a}\n");
    std::os::unix::fs::symlink(
        project.root.join("outside.yaml"),
        project.root.join("checkout/main.yaml"),
    )
    .unwrap();
    let output = Command::new(env!("CARGO"))
        .args(["build", "--quiet", "--offline"])
        .current_dir(project.root.join("checkout"))
        .env("REINY_SOURCE_ROOT", project.root.join("checkout"))
        .env(
            "CARGO_TARGET_DIR",
            Path::new(env!("CARGO_TARGET_TMPDIR")).join("codegen-target"),
        )
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && stderr.contains("main.yaml leaves the Git checkout"),
        "{stderr}"
    );
}

/// A `dependencies.<name>.path` of a package inside the checkout cannot name a catalog
/// outside it.
#[test]
fn a_catalog_dependency_cannot_leave_the_source_root() {
    let project = Project::new("source-root-dependency");
    project.package(
        "checkout",
        "codegen-source-root-dependency",
        "
[workspace]
",
        "",
    );
    std::fs::copy(
        project.root.join("Cargo.lock"),
        project.root.join("checkout/Cargo.lock"),
    )
    .unwrap();
    project.file("checkout/src/lib.rs", "");
    project.file(
        "checkout/schema.yaml",
        "version: 3
schema:
  project: {name: app}
  dependencies: {other: {path: ../other}}
",
    );
    project.file(
        "other/schema.yaml",
        "version: 3
schema:
  project: {name: other}
",
    );
    let run = |source_root: Option<&Path>| {
        let mut command = Command::new(env!("CARGO"));
        command
            .args(["build", "--quiet", "--offline"])
            .current_dir(project.root.join("checkout"))
            .env_remove("REINY_SOURCE_ROOT")
            .env(
                "CARGO_TARGET_DIR",
                Path::new(env!("CARGO_TARGET_TMPDIR")).join("codegen-target"),
            );
        if let Some(root) = source_root {
            command.env("REINY_SOURCE_ROOT", root);
        }
        let output = command.output().unwrap();
        (
            output.status.success(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    };
    let (built, stderr) = run(None);
    assert!(built, "{stderr}");
    let (built, stderr) = run(Some(&project.root.join("checkout")));
    assert!(
        !built
            && stderr.contains("dependency 'other'")
            && stderr.contains("leaves the Git checkout"),
        "{stderr}"
    );
}

/// prost gives both messages the struct `ImuData`, so the build cannot succeed and
/// `describe` (`reiny check`) has to say so too.
#[test]
fn describe_rejects_types_that_share_a_rust_name() {
    let project = Project::single(
        "samename",
        &[
            ("First", "proto/app.proto", "app.IMUData"),
            ("Second", "proto/app.proto", "app.ImuData"),
        ],
        "",
    );
    project.file(
        "proto/app.proto",
        &format!("{PROTO}package app;\nmessage IMUData {{}}\nmessage ImuData {{}}\n"),
    );
    let error = reiny_build::describe(&project.root)
        .map(|_| ())
        .expect_err("accepted");
    let error = format!("{error:#}");
    assert!(
        error.contains("app.IMUData") && error.contains("app.ImuData"),
        "{error}"
    );
}

/// `[config]` integers are signed: defaults and overrides keep their value, and a
/// wrong type still keeps the default.
#[test]
fn config_integers_are_i64() {
    let project = Project::single(
        "config",
        &[("State", "proto/app.proto", "app.State")],
        "  config:\n    offset: -5\n    most: 9223372036854775807\n    least: -9223372036854775808\n    ratio: 1.5\n",
    );
    project.file(
        "proto/app.proto",
        &format!("{PROTO}package app;\nmessage State {{}}\n"),
    );
    project.main(
        "fn main() {\n\
         let d = generated::config::Config::default();\n\
         let values: [i64; 3] = [d.offset, d.most, d.least];\n\
         let mut table = reiny::__toml::Table::new();\n\
         table.insert(\"offset\".into(), reiny::__toml::Value::Integer(-3));\n\
         table.insert(\"ratio\".into(), reiny::__toml::Value::Integer(2));\n\
         let c = generated::config::Config::__from_table(&table);\n\
         println!(\"{values:?} {} {}\", c.offset, c.ratio);\n}\n",
    );
    assert_eq!(
        project.succeed("run"),
        "[-5, 9223372036854775807, -9223372036854775808] -3 1.5"
    );
}

/// A default that does not fit is refused by `describe` (`reiny check`) with file and key.
#[test]
fn a_config_default_outside_i64_is_refused() {
    for value in [
        "9223372036854775808",
        "-9223372036854775809",
        "18446744073709551616",
    ] {
        let project = Project::single(
            &format!("range{}", value.len()),
            &[("State", "proto/app.proto", "app.State")],
            &format!("  config:\n    limit: {value}\n"),
        );
        project.file(
            "proto/app.proto",
            &format!("{PROTO}package app;\nmessage State {{}}\n"),
        );
        let error = reiny_build::describe(&project.root)
            .map(|_| ())
            .expect_err(value);
        let error = format!("{error:#}");
        assert!(
            error.contains("schema.yaml") && error.contains("limit"),
            "{error}"
        );
    }
}

/// A catalog that only consumes, or has not declared anything yet, still builds.
#[test]
fn a_catalog_without_types_builds() {
    let project = Project::single(
        "empty",
        &[],
        "  dependencies: {}\n  config:\n    rate: 10\n",
    );
    project.main("fn main() { println!(\"{}\", generated::config::Config::default().rate); }\n");
    assert_eq!(project.succeed("run"), "10");
}

/// Two bins with a leaf each, and a component leaf.
fn leaf_project(name: &str, response_of_add: &str) -> Project {
    let project = Project::new(name);
    project.package(
        ".",
        &format!("codegen-{name}"),
        "\n[workspace]\n\n[package.metadata.reiny]\n\
         leaves = [\"ping/main.yaml\", \"pong/main.yaml\", \"relay/main.yaml\"]\n",
        "tokio = { version = \"1\", features = [\"full\"] }\n",
    );
    project.file(
        "schema.yaml",
        "version: 3\nschema:\n  project: {name: app}\n  exported_types:\n\
         \x20   Ping: {proto: proto/app.proto, message: app.Ping}\n\
         \x20   Pong: {proto: proto/app.proto, message: app.Pong}\n\
         \x20   Add: {proto: proto/app.proto, message: app.Add}\n\
         \x20   Sum: {proto: proto/app.proto, message: app.Sum}\n\
         \x20 services:\n    Add: {request: Add, response: Sum}\n",
    );
    project.file(
        "proto/app.proto",
        &format!(
            "{PROTO}package app;\nmessage Ping {{ uint32 n = 1; }}\nmessage Pong {{ uint32 n = 1; }}\n\
             message Add {{ uint32 a = 1; }}\nmessage Sum {{ uint32 total = 1; }}\n"
        ),
    );
    project.file(
        "ping/main.yaml",
        &format!(
            "version: 5\nimpl: {{bin: ping}}\n\
             in:\n  pong: app.Pong\n  add: {{type: app.Add, response: {response_of_add}}}\n\
             out:\n  Ping: app.Ping\n"
        ),
    );
    project.file(
        "pong/main.yaml",
        "version: 5\nimpl: {bin: pong}\n\
         in:\n  ping: app.Ping\n\
         out:\n  pong: app.Pong\n  add: {type: app.Add, response: app.Sum}\n",
    );
    project.file(
        "relay/main.yaml",
        "version: 5\nimpl: {component: relay, revision: \"3\"}\nin:\n  type: app.Ping\n",
    );
    for (bin, body) in [("ping", PING_BIN), ("pong", PONG_BIN)] {
        project.file(
            &format!("src/bin/{bin}.rs"),
            &format!(
                "#[allow(dead_code, unused_imports)]\n\
                 mod generated {{ include!(concat!(env!(\"OUT_DIR\"), \"/reiny_generated.rs\")); }}\n{body}"
            ),
        );
    }
    project
}

/// Runs both ends over one in-process bus, each through its own generated ports.
const PING_BIN: &str = r#"
use std::collections::BTreeMap;
use std::sync::Arc;

use generated::exported_types::{Add, Ping, Pong, Sum};
use generated::ports;
use reiny::bindings::*;
use reiny::engine::Local;
use reiny::{ModuleContext, RuntimeOptions};

async fn open(
    bus: Arc<Local>,
    name: &str,
    inputs: &[(&str, &str, Option<&str>, &str)],
    outputs: &[(&str, &str, Option<&str>)],
) -> ModuleContext {
    let contract = |ty: &str, response: Option<&str>| EndpointContract {
        type_name: ty.into(),
        kind: if response.is_some() { PortKind::Rpc } else { PortKind::Stream },
        response: response.map(Into::into),
        ..EndpointContract::default()
    };
    let namespace = format!("d/{name}");
    let bindings = ModuleBindings {
        version: MODULE_BINDINGS_VERSION,
        namespace: namespace.clone(),
        endpoint_namespace: namespace.clone(),
        inputs: inputs
            .iter()
            .map(|(port, ty, response, source)| {
                let source = EndpointAddress {
                    namespace: format!("d/{}", source.split('.').next().unwrap()),
                    port: source.split('.').nth(1).unwrap().into(),
                };
                let binding = InputBinding {
                    contract: contract(ty, *response),
                    sources: vec![source],
                };
                ((*port).into(), binding)
            })
            .collect(),
        outputs: outputs
            .iter()
            .map(|(port, ty, response)| {
                let binding = OutputBinding {
                    contract: contract(ty, *response),
                };
                ((*port).into(), binding)
            })
            .collect(),
        children: BTreeMap::new(),
        executables: Vec::new(),
    };
    let mut options = RuntimeOptions::new(namespace, bus);
    options.domain = "leaf".into();
    options.module_report_path = None;
    options.module_bindings = Some(bindings);
    ModuleContext::open(options).await.unwrap()
}

/// A component context opens the same ports; only the types are checked here.
#[allow(dead_code)]
fn in_a_component(context: &reiny::component::ComponentContext) {
    let _ = ports::relay::input::r#type(context);
}

#[tokio::main]
async fn main() {
    let bus = Arc::new(Local::new());
    let pong = open(
        bus.clone(),
        "pong",
        &[("ping", "app.Ping", None, "ping.Ping")],
        &[("pong", "app.Pong", None), ("add", "app.Add", Some("app.Sum"))],
    )
    .await;
    let ping = open(
        bus,
        "ping",
        &[
            ("pong", "app.Pong", None, "pong.pong"),
            ("add", "app.Add", Some("app.Sum"), "pong.add"),
        ],
        &[("Ping", "app.Ping", None)],
    )
    .await;

    let mut pings = ports::pong::input::ping(&pong).unwrap();
    let pongs = ports::pong::output::pong(&pong).unwrap();
    let mut adds = ports::pong::output::add(&pong).unwrap();
    let mut answers = ports::ping::input::pong(&ping).unwrap();
    let out = ports::ping::output::ping(&ping).unwrap();
    let add = ports::ping::input::add(&ping).unwrap();

    out.send(Ping { n: 4 }).await.unwrap();
    let n = pings.recv().await.unwrap().n;
    pongs.send(Pong { n: n + 1 }).await.unwrap();
    let answer = answers.recv().await.unwrap().n;
    let serving = tokio::spawn(async move {
        let request = adds.recv().await.unwrap();
        let total = request.value.a * 2;
        request.reply(Sum { total }).await.unwrap();
    });
    let total = add.call(Add { a: answer }).await.unwrap().total;
    serving.await.unwrap();
    println!("{answer} {total} {}", ports::relay::REVISION);
}
"#;

const PONG_BIN: &str = r"
use generated::ports::pong::input;

#[allow(dead_code)]
fn open(context: &reiny::ModuleContext) {
    let _ = input::ping(context);
}

fn main() {}
";

#[test]
fn leaf_ports_of_a_package_with_two_bins_exchange_messages() {
    let project = leaf_project("leaves", "app.Sum");
    project.succeed("build");
    let output = Command::new(env!("CARGO"))
        .args(["run", "--quiet", "--offline", "--bin", "ping"])
        .current_dir(&project.root)
        .env(
            "CARGO_TARGET_DIR",
            Path::new(env!("CARGO_TARGET_TMPDIR")).join("codegen-target"),
        )
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    // The SDK logs to stdout too; the program's own line is the last one.
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(stdout.trim().lines().last(), Some("5 10 3"), "{stdout}");
}

#[test]
fn a_leaf_response_that_is_not_the_service_response_does_not_compile() {
    let project = leaf_project("response", "app.Pong");
    let output = project.cargo("build");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("leaf_response_matches_service") && stderr.contains("E0271"),
        "{stderr}"
    );
}

/// A consumer compiles no proto, so its typed ports name the types of the schema crates.
#[test]
fn leaf_ports_in_a_schema_consumer_use_the_shared_types() {
    let project = Project::new("consumer");
    project.file(
        "Cargo.toml",
        "[workspace]\nmembers = [\"msg\", \"app\"]\nresolver = \"3\"\n",
    );
    project.package("msg", "consumer-msg", "links = \"consumer-msg\"\n", "");
    project.package(
        "app",
        "consumer-app",
        "",
        "consumer-msg = { path = '../msg' }\n",
    );
    project.file("msg/src/lib.rs", "reiny::schema!();\n");
    project.file(
        "schema.yaml",
        "version: 3\nschema:\n  shared_types:\n\
         \x20   Command: {proto: proto/command.proto, message: robot.Command}\n\
         \x20 schema_crates:\n    msg: {crate: consumer-msg, protos: [proto/command.proto]}\n\
         \x20 projects:\n    consumer-app: {types: [Command]}\n",
    );
    project.file(
        "proto/command.proto",
        &format!("{PROTO}package robot;\nmessage Command {{}}\n"),
    );
    project.file(
        "app/main.yaml",
        "version: 5\nimpl: {bin: consumer-app}\nin: {command: robot.Command}\n",
    );
    project.file(
        "app/src/main.rs",
        "reiny::schema!();\n\
         #[allow(dead_code)]\n\
         fn open(context: &reiny::ModuleContext) -> reiny::Result<reiny::Subscriber<shared_types::Command>> {\n\
         \x20   ports::consumer_app::input::command(context)\n}\n\
         fn main() {}\n",
    );
    project.succeed("build");
}
