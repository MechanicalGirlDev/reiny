//! `init` writes version 5: over a `main.yaml` of an earlier version it writes nothing.

#![allow(clippy::unwrap_used)] // tests may fail by panicking

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const MIGRATION: &str = "Moving from versions 3 and 4 to version 5";

fn init(directory: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reiny"))
        .args(["init", "--name", "arm"])
        .current_dir(directory)
        // No dependency is fetched: what is written is the question here.
        .env("CARGO", "true")
        .output()
        .unwrap()
}

/// Every file and directory below `directory`, with the bytes of each file.
fn contents(directory: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.insert(path.clone(), None);
            found.extend(contents(&path));
        } else {
            found.insert(path.clone(), Some(std::fs::read(&path).unwrap()));
        }
    }
    found
}

fn package(main: &str) -> tempfile::TempDir {
    let directory = tempfile::tempdir().unwrap();
    let files = [
        (
            "Cargo.toml",
            "[package]\nname = \"arm\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n",
        ),
        ("main.yaml", main),
    ];
    for (name, text) in files {
        std::fs::write(directory.path().join(name), text).unwrap();
    }
    directory
}

#[test]
fn a_manifest_of_version_3_or_4_is_left_alone() {
    for (version, main) in [
        (3, "version: 3\nrun: {provider: process, bin: arm}\n"),
        (
            3,
            "version: 3\ndeployment: arm\nproviders:\n  process: {type: process, bin_dir: bin}\nmodules:\n  arm: {source: arm}\n",
        ),
        (
            4,
            "version: 4\ncomponent: {factory: arm, factory_revision: \"1\"}\n",
        ),
    ] {
        let directory = package(main);
        let before = contents(directory.path());
        let output = init(directory.path());
        let said = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{said}");
        assert!(
            said.contains(&format!("main.yaml is a version {version} manifest"))
                && said.contains(MIGRATION)
                && said.contains("nothing was written"),
            "{said}"
        );
        assert_eq!(contents(directory.path()), before, "{main}");
    }
}

#[test]
fn a_leaf_of_version_5_is_completed_as_before() {
    let main = "version: 5\nimpl: {bin: arm}\n";
    let directory = package(main);
    let output = init(directory.path());
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let read = |name: &str| std::fs::read_to_string(directory.path().join(name)).unwrap();
    assert_eq!(read("main.yaml"), main);
    assert!(read("deployment.yaml").starts_with("version: 5\n"));
}
