use super::Sandbox;

const ROOT: &str = "version: 5\ndeployment: demo\nengine: zenoh\n";

/// `check` of `path` fails, and says `why`.
fn check_refuses(sandbox: &Sandbox, path: &str, why: &str) {
    let output = sandbox.run(&["check", path]);
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{path}");
    assert!(said.contains(why), "{path}: {why}: {said}");
}

fn files(sandbox: &Sandbox, files: &[(&str, &str)]) {
    for (file, text) in files {
        let file = sandbox.0.join(file);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, text).unwrap();
    }
}

#[test]
fn runtime_check_does_not_build_when_root_declares_missing_cargo_manifest() {
    // Given a provider that builds, and no package to build.
    let sandbox = Sandbox::new();
    let root =
        format!("{ROOT}providers: {{p: {{cargo: {{}}}}}}\nmodules: {{demo: {{source: demo}}}}\n");
    files(
        &sandbox,
        &[
            ("main.yaml", &root),
            ("demo/main.yaml", "version: 5\nimpl: {bin: demo}\n"),
        ],
    );
    // When
    sandbox.success(&["check", "."]);
    // Then
    assert!(!sandbox.0.join(".reiny/build").exists());
}

#[test]
fn runtime_check_rejects_legacy_reusable_definition() {
    let sandbox = Sandbox::new();
    files(
        &sandbox,
        &[(
            "main.yaml",
            "version: 1\nrun: {provider: process, bin: absent}\n",
        )],
    );

    check_refuses(&sandbox, "main.yaml", "write `version: 5`");
}

#[test]
fn runtime_check_rejects_definition_without_run_or_modules() {
    let sandbox = Sandbox::new();
    files(&sandbox, &[("main.yaml", "version: 5\n")]);

    check_refuses(&sandbox, "main.yaml", "missing field `impl`");
}

#[test]
fn runtime_check_accepts_reusable_leaf_without_provider_or_executable() {
    let sandbox = Sandbox::new();
    files(
        &sandbox,
        &[(
            "main.yaml",
            "version: 5\nimpl: {bin: absent}\nin: {request: test.Request}\n\
             out: {response: test.Response}\n",
        )],
    );

    sandbox.success(&["check", "main.yaml"]);
    assert!(!sandbox.0.join("absent").exists());
    assert!(!sandbox.0.join(".reiny").exists());
}

#[test]
fn explicit_runtime_check_is_independent_of_invalid_catalog() {
    let sandbox = Sandbox::new();
    let root =
        format!("{ROOT}providers: {{p: {{bin_dir: bin}}}}\nmodules: {{demo: {{source: demo}}}}\n");
    files(
        &sandbox,
        &[
            ("main.yaml", &root),
            ("demo/main.yaml", "version: 5\nimpl: {bin: absent}\n"),
            (
                "schema.yaml",
                "version: 1\nschema: {project: {name: demo}}\n",
            ),
        ],
    );

    sandbox.success(&["check", "main.yaml"]);
    check_refuses(&sandbox, "schema.yaml", "version");
    check_refuses(&sandbox, ".", "version");
}

#[test]
fn explicit_catalog_check_is_independent_of_invalid_runtime() {
    let sandbox = Sandbox::new();
    files(
        &sandbox,
        &[
            ("main.yaml", "version: 1\n"),
            (
                "schema.yaml",
                "version: 3\nschema: {project: {name: demo}, exported_types: {}}\n",
            ),
        ],
    );

    sandbox.success(&["check", "schema.yaml"]);
    check_refuses(&sandbox, "main.yaml", "write `version: 5`");
}

#[test]
fn runtime_check_rejects_root_with_unresolved_input_wiring() {
    let sandbox = Sandbox::new();
    let root = format!(
        "{ROOT}providers: {{p: {{bin_dir: bin}}}}\n\
         modules: {{consumer: {{source: consumer, in: {{state: missing.state}}}}}}\n"
    );
    files(
        &sandbox,
        &[
            ("main.yaml", &root),
            (
                "consumer/main.yaml",
                "version: 5\nimpl: {bin: absent}\nin: {state: test.State}\n",
            ),
        ],
    );

    check_refuses(&sandbox, "main.yaml", "missing");
    assert!(!sandbox.0.join(".reiny/build").exists());
    assert!(!sandbox.0.join(".reiny/state.json").exists());
}

#[test]
fn schema_check_discovers_catalog_when_nearest_module_is_runtime_only() {
    // Given
    let sandbox = Sandbox::new();
    std::fs::create_dir_all(sandbox.0.join("leaf/src")).unwrap();
    files(
        &sandbox,
        &[
            (
                "schema.yaml",
                "version: 3\nschema: {project: {name: demo}, exported_types: {}}\n",
            ),
            ("leaf/main.yaml", "version: 5\nimpl: {bin: demo}\n"),
        ],
    );
    // When
    sandbox.success(&["check", "leaf/src"]);
    // Then
    assert!(!sandbox.0.join(".reiny/build").exists());
}

/// The files of a version 5 project: a root, a composite and a leaf.
fn five(sandbox: &Sandbox, engine: &str) {
    for directory in ["pair", "one"] {
        std::fs::create_dir(sandbox.0.join(directory)).unwrap();
    }
    for (file, text) in [
        (
            "deployment.yaml",
            format!(
                "version: 5\ndeployment: demo\nengine: {engine}\n\
                 providers: {{p: {{cargo: {{}}}}}}\nmodules: {{pair: {{source: pair}}}}\n"
            ),
        ),
        (
            "pair/main.yaml",
            "version: 5\nmodules: {a: {source: ../one}}\n".into(),
        ),
        (
            "one/main.yaml",
            "version: 5\nimpl: {bin: absent}\nout: {state: test.State}\n".into(),
        ),
    ] {
        std::fs::write(sandbox.0.join(file), text).unwrap();
    }
}

#[test]
fn check_reads_version_5_roots_composites_and_leaves() {
    let sandbox = Sandbox::new();
    five(&sandbox, "zenoh");

    for path in [".", "deployment.yaml", "pair/main.yaml", "one/main.yaml"] {
        sandbox.success(&["check", path]);
    }
    let output = sandbox.run(&["check"]);
    let said = String::from_utf8_lossy(&output.stdout);
    assert!(
        said.contains("deployment: demo (1 executable modules"),
        "{said}"
    );
    assert!(!sandbox.0.join(".reiny/build").exists());
}

#[test]
fn check_refuses_what_the_other_commands_refuse() {
    let sandbox = Sandbox::new();
    five(&sandbox, "link");
    let said = |path: &str| {
        let output = sandbox.run(&["check", path]);
        assert!(!output.status.success(), "{path}");
        String::from_utf8_lossy(&output.stderr).into_owned()
    };
    assert!(said(".").contains("only watch `zenoh`"));

    // Two roots in one directory.
    std::fs::write(
        sandbox.0.join("main.yaml"),
        "version: 5\ndeployment: demo\n",
    )
    .unwrap();
    assert!(said(".").contains("main.yaml"));

    let leaf = sandbox.0.join("one/main.yaml");
    for (text, named) in [
        ("version: 5\nimpl: {bin: a}\nrestart: always\n", "restart"),
        (
            "version: 5\nimpl: {bin: a}\nout: {'a b': test.State}\n",
            "a b",
        ),
    ] {
        std::fs::write(&leaf, text).unwrap();
        let message = said("one/main.yaml");
        assert!(message.contains(named), "{named}: {message}");
    }
}
