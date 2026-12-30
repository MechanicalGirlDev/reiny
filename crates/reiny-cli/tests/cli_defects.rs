//! CLI defects: arguments, names and bundles that were accepted and then did not work.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::Path;
use std::process::{Command, Output};

const REINY: &str = env!("CARGO_BIN_EXE_reiny");

const ROOT: &str =
    "version: 5\ndeployment: robot\nengine: zenoh\nproviders:\n  process: {bin_dir: bin}\n";

fn scratch() -> tempfile::TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap()
}

fn write(root: &Path, relative: &str, text: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn output_text(output: &Output) -> String {
    format!(
        "status={:?}\nstdout={}\nstderr={}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn run(program: impl AsRef<std::ffi::OsStr>, cwd: &Path, args: &[&str]) -> Output {
    Command::new(program)
        .current_dir(cwd)
        .args(args)
        .output()
        .unwrap()
}

fn succeed(program: impl AsRef<std::ffi::OsStr>, cwd: &Path, args: &[&str]) {
    let output = run(program, cwd, args);
    assert!(
        output.status.success(),
        "{args:?}: {}",
        output_text(&output)
    );
}

/// A prebuilt one-module deployment; `/bin/true` stands in for the executable.
fn prebuilt(app: &Path, call: &str) {
    write(
        app,
        "main.yaml",
        &format!("{ROOT}modules:\n  node: {{source: node{call}}}\n"),
    );
    write(app, "node/main.yaml", "version: 5\nimpl: {bin: node}\n");
    std::fs::create_dir_all(app.join("bin")).unwrap();
    // A subprocess copy keeps this process from holding a write descriptor (ETXTBSY).
    succeed("cp", app, &["/bin/true", "bin/node"]);
}

#[test]
fn bundle_leaves_out_only_cargo_output() {
    let dir = scratch();
    let app = dir.path().join("app");
    prebuilt(
        &app,
        ", config: node/config.yaml, config_assets: [assets/target/pose.yaml]",
    );
    write(&app, "node/config.yaml", "x: 1\n");
    write(&app, "node/assets/target/pose.yaml", "x: 1\n");
    // Below the module's directory, which alone of the deployment's files goes into a bundle.
    write(
        &app,
        "node/tagged/CACHEDIR.TAG",
        "Signature: 8a477f597d28d172789f06886806bc55\n# This file is a cache directory tag created by cargo.\n",
    );
    write(&app, "node/tagged/debug/big", "");
    // A target directory that existed before Cargo used it has no tag.
    write(&app, "node/target/.rustc_info.json", "{}");
    write(&app, "node/target/debug/big", "");
    // With CARGO_TARGET_DIR=out, reiny builds in out/cargo/<digest> and only that
    // directory gets Cargo's tag.
    let cache = "node/out/cargo/0123456789abcdef0123456789abcdef";
    write(&app, &format!("{cache}/.rustc_info.json"), "{}");
    write(&app, &format!("{cache}.lock"), "");
    write(&app, "node/cargo/manifest.yaml", "x: 1\n");
    succeed(REINY, &app, &["bundle", ".", "--out", "../dist"]);
    let dist = dir.path().join("dist");
    let configs: Vec<_> = std::fs::read_dir(dist.join("configs"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(configs.len(), 1, "{configs:?}");
    assert!(configs[0].join("assets/target/pose.yaml").is_file());
    assert!(!dist.join("modules/node/tagged").exists());
    assert!(!dist.join("modules/node/target").exists());
    assert!(!dist.join("modules/node/out/cargo").exists());
    assert!(dist.join("modules/node/cargo/manifest.yaml").is_file());
}

/// Resources are of version 3 alone, and so is this test.
#[test]
fn a_resource_inside_cargo_output_is_still_refused() {
    let dir = scratch();
    let app = dir.path().join("app");
    write(
        &app,
        "main.yaml",
        "version: 3\ndeployment: robot\nproviders:\n  process: {type: process, bin_dir: bin}\n  files: {type: artifact}\nmodules:\n  node: {source: node}\n",
    );
    write(
        &app,
        "node/main.yaml",
        "version: 3\nrun: {provider: process, bin: node}\nresources:\n  goal: {type: artifact.file, provider: files, source: target/pose.yaml}\n",
    );
    std::fs::create_dir_all(app.join("bin")).unwrap();
    succeed("cp", &app, &["/bin/true", "bin/node"]);
    write(&app, "node/target/pose.yaml", "x: 1\n");
    write(&app, "node/target/.rustc_info.json", "{}");
    let output = run(REINY, &app, &["bundle", ".", "--out", "../dist"]);
    assert!(!output.status.success(), "{}", output_text(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("excluded build/cache directory"),
        "{}",
        output_text(&output)
    );
}

#[test]
fn a_positional_launch_rejects_further_arguments() {
    let dir = scratch();
    write(
        dir.path(),
        "app/main.yaml",
        &format!("{ROOT}modules:\n  absent: {{source: absent}}\n"),
    );
    for args in [
        &["app", "--detach"][..],
        &["app", "other"],
        &["--config", "app", "--release"],
    ] {
        let output = run(REINY, dir.path(), args);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && stderr.contains("unexpected argument"),
            "{args:?} was ignored: {}",
            output_text(&output)
        );
    }
}

#[test]
fn new_refuses_a_name_that_cannot_be_loaded_before_writing() {
    let dir = scratch();
    for name in ["arm.v2", "1arm", "-arm", "in", "build", "deps", "my arm"] {
        for args in [vec!["new", "--", name], vec!["new", "fine", "--name", name]] {
            // `--name -arm` would be read as a flag.
            if args[1] == "fine" && name.starts_with('-') {
                continue;
            }
            let output = run(REINY, dir.path(), &args);
            assert!(!output.status.success(), "{args:?}");
            assert_eq!(
                std::fs::read_dir(dir.path()).unwrap().count(),
                0,
                "{args:?} wrote files"
            );
        }
    }
}

#[test]
fn init_refuses_a_directory_name_before_writing() {
    let dir = scratch();
    let app = dir.path().join("arm.v2");
    std::fs::create_dir(&app).unwrap();
    let output = run(REINY, &app, &["init"]);
    assert!(!output.status.success(), "{}", output_text(&output));
    assert_eq!(std::fs::read_dir(&app).unwrap().count(), 0);
    // An explicit name makes the same directory fine.
    succeed(REINY, &app, &["init", "--name", "arm"]);
}

#[test]
fn new_refuses_a_type_name_that_is_not_a_proto_identifier() {
    let dir = scratch();
    for ty in [
        "My-Type", "1Type", "a.B", "", "type", "self", "Self", "union", "_T",
    ] {
        let output = run(REINY, dir.path(), &["new", "app", "--publish", ty]);
        assert!(!output.status.success(), "{ty:?}");
        assert!(!dir.path().join("app").exists(), "{ty:?} wrote files");
    }
}

#[test]
fn an_added_hyphenated_dependency_passes_check() {
    let dir = scratch();
    for name in ["motor-driver", "planner"] {
        succeed(REINY, dir.path(), &["new", name]);
    }
    let planner = dir.path().join("planner");
    succeed(REINY, &planner, &["add", "../motor-driver"]);
    succeed(REINY, &planner, &["check", "schema.yaml"]);
    succeed(REINY, &planner, &["add", "../motor-driver"]);
    let schema = std::fs::read_to_string(planner.join("schema.yaml")).unwrap();
    assert!(schema.contains("motor_driver:"), "{schema}");
    assert_eq!(schema.matches("../motor-driver").count(), 1, "{schema}");
}

#[test]
fn add_refuses_a_dependency_it_cannot_name() {
    let dir = scratch();
    succeed(REINY, dir.path(), &["new", "planner"]);
    let planner = dir.path().join("planner");
    let before = std::fs::read(planner.join("schema.yaml")).unwrap();
    write(
        dir.path(),
        "dep/schema.yaml",
        "version: 3\nschema:\n  project: {name: type}\n",
    );
    let output = run(REINY, &planner, &["add", "../dep"]);
    assert!(!output.status.success(), "{}", output_text(&output));
    assert_eq!(std::fs::read(planner.join("schema.yaml")).unwrap(), before);
}

#[test]
fn add_refuses_a_second_project_with_the_same_key() {
    let dir = scratch();
    succeed(REINY, dir.path(), &["new", "motor-driver"]);
    succeed(REINY, dir.path(), &["new", "planner"]);
    write(
        dir.path(),
        "other/schema.yaml",
        "version: 3\nschema:\n  project: {name: motor_driver}\n",
    );
    let planner = dir.path().join("planner");
    succeed(REINY, &planner, &["add", "../motor-driver"]);
    // Another spelling of the same directory is not a second project.
    succeed(REINY, &planner, &["add", "../motor-driver/"]);
    let before = std::fs::read(planner.join("schema.yaml")).unwrap();
    let output = run(REINY, &planner, &["add", "../other"]);
    assert!(!output.status.success(), "{}", output_text(&output));
    assert_eq!(std::fs::read(planner.join("schema.yaml")).unwrap(), before);
}

/// Initialising an existing package adds dependencies, so its lockfile must be updated.
#[test]
fn init_of_a_locked_package_stays_buildable() {
    let scratch = scratch();
    // The temporary directory's own name starts with a dot, which cannot name a module.
    let dir = scratch.path().join("existing");
    write(
        &dir,
        "Cargo.toml",
        "[package]\nname = \"existing\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n",
    );
    write(&dir, "src/main.rs", "fn main() {}\n");
    succeed(env!("CARGO"), &dir, &["generate-lockfile", "--offline"]);
    succeed(REINY, &dir, &["init"]);
    // What a version 5 `cargo` provider asks of the lock file.
    succeed(
        env!("CARGO"),
        &dir,
        &["metadata", "--locked", "--offline", "--format-version", "1"],
    );
}

#[test]
fn a_bundled_launcher_runs_through_symlinks() {
    let dir = scratch();
    let app = dir.path().join("my app");
    prebuilt(&app, "");
    succeed(REINY, &app, &["bundle", ".", "--out", "../dist one"]);
    std::os::unix::fs::symlink(dir.path().join("dist one/reiny"), dir.path().join("first"))
        .unwrap();
    std::fs::create_dir(dir.path().join("links")).unwrap();
    // A relative link to a link, resolved from its own directory.
    let second = dir.path().join("links/robot");
    std::os::unix::fs::symlink("../first", &second).unwrap();
    succeed(&second, dir.path(), &["--version"]);
}

#[test]
fn a_bundle_can_be_bundled_again() {
    let dir = scratch();
    let app = dir.path().join("app");
    prebuilt(&app, "");
    succeed(REINY, &app, &["bundle", ".", "--out", "../one"]);
    succeed(REINY, dir.path(), &["bundle", "one", "--out", "two"]);
    // With the launcher that came in the bundle, as on the machine it was copied to.
    succeed(
        dir.path().join("two/reiny"),
        dir.path(),
        &["bundle", "two", "--out", "three"],
    );
    std::fs::rename(&app, dir.path().join("gone")).unwrap();
    std::fs::remove_dir_all(dir.path().join("one")).unwrap();
    std::fs::remove_dir_all(dir.path().join("two")).unwrap();
    succeed(REINY, dir.path(), &["plan", "three"]);
    succeed(dir.path().join("three/bin/node/node"), dir.path(), &[]);
}

/// Where the user's Cargo puts its output, seen from the deployment `app`.
enum TargetDir {
    Default,
    /// `CARGO_TARGET_DIR`.
    Env(&'static str),
    /// `build.target-dir` in `.cargo/config.toml`.
    Config(&'static str),
}

fn files(root: &Path, directory: &Path, found: &mut std::collections::BTreeSet<String>) {
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.ends_with(".reiny") {
            continue;
        }
        if path.is_dir() {
            files(root, &path, found);
        } else {
            found.insert(path.strip_prefix(root).unwrap().display().to_string());
        }
    }
}

/// Bundle a deployment that Cargo really builds: the bundle holds every source and
/// runtime file and nothing that Cargo or reiny wrote while building.
fn bundle_holds_exactly_the_sources(target: &TargetDir, cargo_build_first: bool) {
    let dir = scratch();
    let app = dir.path().join("app");
    write(
        &app,
        "main.yaml",
        &format!(
            "{}modules:\n  node: {{source: node}}\n",
            ROOT.replace("{bin_dir: bin}", "{cargo: {}}")
        ),
    );
    write(&app, "node/main.yaml", "version: 5\nimpl: {bin: node}\n");
    write(
        &app,
        "node/Cargo.toml",
        "[package]\nname = \"node\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n",
    );
    write(&app, "node/src/main.rs", "fn main() {}\n");
    write(&app, "node/assets/target/pose.yaml", "x: 1\n");
    write(&app, "node/cargo/notes.txt", "not a cache\n");
    succeed(
        env!("CARGO"),
        &app.join("node"),
        &["generate-lockfile", "--offline"],
    );
    if let TargetDir::Config(path) = target {
        write(
            &app,
            "node/.cargo/config.toml",
            &format!("[build]\ntarget-dir = \"{path}\"\n"),
        );
    }
    let mut expected = std::collections::BTreeSet::new();
    let node = app.join("node");
    files(&node, &node, &mut expected);
    let environment = |command: &mut Command| {
        command
            .env_remove("CARGO_TARGET_DIR")
            .env_remove("CARGO_BUILD_TARGET_DIR");
        if let TargetDir::Env(path) = target {
            command.env("CARGO_TARGET_DIR", path);
        }
    };
    if cargo_build_first {
        let mut command = Command::new(env!("CARGO"));
        command
            .args(["build", "--offline"])
            .current_dir(app.join("node"));
        environment(&mut command);
        let output = command.output().unwrap();
        assert!(output.status.success(), "{}", output_text(&output));
    }
    let mut command = Command::new(REINY);
    command
        .args(["bundle", ".", "--out", "../dist"])
        .current_dir(&app);
    environment(&mut command);
    let output = command.output().unwrap();
    assert!(output.status.success(), "{}", output_text(&output));

    let sources = dir.path().join("dist/modules/node");
    let mut bundled = std::collections::BTreeSet::new();
    files(&sources, &sources, &mut bundled);
    assert_eq!(bundled, expected);
}

#[test]
fn bundle_with_the_default_target_directory() {
    bundle_holds_exactly_the_sources(&TargetDir::Default, true);
}

#[test]
fn bundle_with_a_target_directory_variable_inside_the_deployment() {
    bundle_holds_exactly_the_sources(&TargetDir::Env("node/out"), true);
}

#[test]
fn bundle_with_only_reinys_own_cache_inside_the_deployment() {
    // Relative to reiny's working directory, the deployment.
    bundle_holds_exactly_the_sources(&TargetDir::Env("node/out"), false);
}

#[test]
fn bundle_with_a_target_directory_variable_outside_the_deployment() {
    bundle_holds_exactly_the_sources(&TargetDir::Env("../../out"), true);
}

#[test]
fn bundle_with_a_configured_target_directory_inside_the_deployment() {
    bundle_holds_exactly_the_sources(&TargetDir::Config("out"), true);
}

#[test]
fn bundle_with_a_configured_target_directory_outside_the_deployment() {
    bundle_holds_exactly_the_sources(&TargetDir::Config("../../out"), true);
}

/// A project name that `check` would refuse as a dependency key is refused by `add`.
#[test]
fn add_refuses_a_name_that_is_not_a_rust_identifier_for_reiny_build() {
    for name in ["union", "motör"] {
        let dir = scratch();
        for project in ["dep", "planner"] {
            succeed(REINY, dir.path(), &["new", project]);
        }
        let catalog = dir.path().join("dep/schema.yaml");
        let text = std::fs::read_to_string(&catalog).unwrap();
        assert!(text.contains("name: dep"), "{text}");
        std::fs::write(
            &catalog,
            text.replace("name: dep", &format!("name: {name}")),
        )
        .unwrap();
        let planner = dir.path().join("planner");
        let before = std::fs::read_to_string(planner.join("schema.yaml")).unwrap();
        let output = run(REINY, &planner, &["add", "../dep"]);
        assert!(!output.status.success(), "{name}: {}", output_text(&output));
        assert_eq!(
            std::fs::read_to_string(planner.join("schema.yaml")).unwrap(),
            before,
            "{name}"
        );
    }
}

/// `target` is left out whatever it links to; it used to be skipped by name alone.
#[test]
fn a_target_symlink_does_not_stop_a_bundle() {
    for linked in ["nowhere", "../../elsewhere"] {
        let dir = scratch();
        let app = dir.path().join("app");
        prebuilt(&app, "");
        write(dir.path(), "elsewhere/debug/big", "");
        std::os::unix::fs::symlink(linked, app.join("node/target")).unwrap();
        let output = run(REINY, &app, &["bundle", ".", "--out", "../dist"]);
        assert!(
            output.status.success(),
            "{linked}: {}",
            output_text(&output)
        );
        assert!(
            dir.path()
                .join("dist/modules/node/target")
                .symlink_metadata()
                .is_err()
        );
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("node/target"),
            "{}",
            output_text(&output)
        );
    }
}

#[test]
fn bundle_names_the_directories_it_leaves_out() {
    let dir = scratch();
    let app = dir.path().join("app");
    prebuilt(&app, "");
    write(&app, "node/assets/.rustc_info.json", "{}");
    write(&app, "node/assets/pose.yaml", "x: 1\n");
    let cache = "node/out/cargo/0123456789abcdef0123456789abcdef";
    write(&app, &format!("{cache}/.rustc_info.json"), "{}");
    let output = run(REINY, &app, &["bundle", ".", "--out", "../dist"]);
    assert!(output.status.success(), "{}", output_text(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    for left_out in ["app/node/assets", "app/node/out/cargo"] {
        let lines = stderr
            .lines()
            .filter(|line| line.ends_with(left_out))
            .count();
        assert_eq!(lines, 1, "{left_out}: {}", output_text(&output));
    }
}

#[test]
fn include_system_applies_to_a_bundle_of_a_bundle() {
    let dir = scratch();
    let app = dir.path().join("app");
    prebuilt(&app, "");
    succeed(REINY, &app, &["bundle", ".", "--out", "../one"]);
    assert!(!dir.path().join("one/bin/node/libc.so.6").exists());
    succeed(
        REINY,
        dir.path(),
        &["bundle", "one", "--out", "two", "--include-system"],
    );
    assert!(dir.path().join("two/bin/node/libc.so.6").is_file());
    succeed(dir.path().join("two/bin/node/node"), dir.path(), &[]);
}

/// The libraries of a bundle are beside its executable, not where they were built.
#[test]
fn include_system_finds_the_libraries_a_bundle_carries() {
    let dir = scratch();
    let app = dir.path().join("app");
    prebuilt(&app, "");
    let lib = dir.path().join("lib");
    write(&lib, "greet.c", "int greet(void) { return 0; }\n");
    write(
        &lib,
        "main.c",
        "int greet(void);\nint main(void) { return greet(); }\n",
    );
    succeed(
        "cc",
        &lib,
        &["-shared", "-fPIC", "-o", "libgreet.so", "greet.c"],
    );
    std::fs::remove_file(app.join("bin/node")).unwrap();
    let rpath = format!("-Wl,-rpath,{}", lib.display());
    let node = app.join("bin/node");
    succeed(
        "cc",
        &lib,
        &[
            "-o",
            node.to_str().unwrap(),
            "main.c",
            "-L.",
            "-lgreet",
            &rpath,
        ],
    );
    succeed(REINY, &app, &["bundle", ".", "--out", "../one"]);
    assert!(dir.path().join("one/bin/node/libgreet.so").is_file());
    std::fs::remove_dir_all(&lib).unwrap();
    succeed(
        REINY,
        dir.path(),
        &["bundle", "one", "--out", "two", "--include-system"],
    );
    succeed(dir.path().join("two/bin/node/node"), dir.path(), &[]);
}
