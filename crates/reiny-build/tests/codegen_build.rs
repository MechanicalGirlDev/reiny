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
