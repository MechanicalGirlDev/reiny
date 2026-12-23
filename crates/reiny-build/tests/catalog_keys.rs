//! A catalog key written twice must be an error, not a silent choice of one of them.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::Path;

fn write(root: &Path, relative: &str, text: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn rejects(schema: &str, dependency: Option<&str>, file: &str, key: &str) {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("catalog-{key}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    write(&dir, "proto/types.proto", "");
    write(&dir, "schema.yaml", schema);
    if let Some(dependency) = dependency {
        write(&dir, "dep/proto/types.proto", "");
        write(&dir, "dep/schema.yaml", dependency);
    }
    let error = reiny_build::describe(&dir)
        .map(|resolution| format!("accepted: {:?}", resolution.types()))
        .expect_err(schema);
    let error = format!("{error:#}");
    assert!(
        error.contains(file) && error.contains(&format!("duplicate entry with key \"{key}\"")),
        "{error}"
    );
}

const HEADER: &str = "version: 3\nschema:\n  project: {name: app}\n";

#[test]
fn a_catalog_alias() {
    rejects(
        &format!(
            "{HEADER}  exported_types:\n    Command: {{proto: proto/types.proto, message: app.Stop}}\n    Command: {{proto: proto/types.proto, message: app.Go}}\n"
        ),
        None,
        "schema.yaml",
        "Command",
    );
}

#[test]
fn a_dependency_catalog_alias() {
    rejects(
        &format!("{HEADER}  dependencies:\n    dep: {{path: dep}}\n"),
        Some(&format!(
            "{HEADER}  exported_types:\n    State: {{proto: proto/types.proto, message: dep.A}}\n    State: {{proto: proto/types.proto, message: dep.B}}\n"
        )),
        "dep/schema.yaml",
        "State",
    );
}
