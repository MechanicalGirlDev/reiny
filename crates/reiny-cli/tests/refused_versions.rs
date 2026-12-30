//! Every command that reads the files of version 3 or 4 refuses them with one text, and
//! leaves the directory as it was.

#![allow(clippy::unwrap_used)] // tests may fail by panicking

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

const MIGRATION: &str = "see \"Moving from versions 3 and 4 to version 5\" in \
                         https://github.com/MechanicalGirlDev/reiny/blob/main/CHANGELOG.md";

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

#[test]
fn a_root_of_version_3_or_4_is_refused_by_every_command_that_reads_it() {
    let commands: [&[&str]; 7] = [
        &["check", "."],
        &["plan", "."],
        &["prepare", ".", "--out", "prepared.json"],
        &["apply", "."],
        &["run", "."],
        &["build"],
        &["bundle", ".", "--out", "dist"],
    ];
    for (version, main) in [
        (3, "version: 3\nrun: {provider: process, bin: arm}\n"),
        (
            3,
            "version: 3\ndeployment: arm\nproviders: {process: {type: process, bin_dir: bin}}\n\
             run: {provider: process, bin: arm}\n",
        ),
        (
            4,
            "version: 4\ndeployment: arm\nproviders: {process: {type: process, bin_dir: bin}}\n\
             component_hosts: {host: {provider: process, bin: host}}\n",
        ),
    ] {
        for arguments in commands {
            let directory = tempfile::tempdir().unwrap();
            std::fs::write(directory.path().join("main.yaml"), main).unwrap();
            std::fs::create_dir(directory.path().join("bin")).unwrap();
            std::fs::write(directory.path().join("bin/arm"), "not run").unwrap();
            let before = contents(directory.path());

            let output = Command::new(env!("CARGO_BIN_EXE_reiny"))
                .args(arguments)
                .current_dir(directory.path())
                .env_remove("CARGO_TARGET_DIR")
                .output()
                .unwrap();

            let said = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(1), "{arguments:?}: {said}");
            assert!(
                said.contains(&format!(
                    "main.yaml: this file is version {version}, and this release reads version 5"
                )) && said.contains(MIGRATION),
                "{arguments:?}: {said}"
            );
            let mut after = contents(directory.path());
            // `apply` and `run` make the owner's directory before they read: it stays empty.
            let owner = directory.path().join(".reiny");
            if !after.keys().any(|path| path.parent() == Some(&owner)) {
                after.remove(&owner);
            }
            assert_eq!(after, before, "{arguments:?}: {main}");
        }
    }
}
