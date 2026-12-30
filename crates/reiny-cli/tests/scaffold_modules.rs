//! Drive scaffold and dependency operations through the CLI with isolated module directories.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_yaml::Value;

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct Sandbox(PathBuf);

impl Sandbox {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "reiny-scaffold-{}-{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir(&dir).unwrap();
        // `init` and `new` look for the SDK above the module and above the binary, and
        // write a registry version without it, which cannot be had offline: put it above.
        #[cfg(unix)]
        for name in ["crates", "Cargo.toml"] {
            let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
            std::os::unix::fs::symlink(workspace.join(name), dir.join(name)).unwrap();
        }
        let sandbox = dir.join("sandbox");
        std::fs::create_dir(&sandbox).unwrap();
        Self(sandbox)
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    /// `reiny` here, with a Cargo that resolves from what the test run already has: a `fetch`
    /// is given the workspace's lock file, and leaves out the crates of other platforms, which
    /// a build of the workspace does not download.
    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_reiny"));
        command
            .current_dir(&self.0)
            .args(args)
            .env("CARGO_NET_OFFLINE", "true");
        #[cfg(unix)]
        command.env("CARGO", seeded_cargo());
        command
    }

    fn success(&self, args: &[&str]) {
        let output = self.run(args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr),
        );
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        // The links are removed, not what they point to.
        let above = self.0.parent().unwrap_or(&self.0);
        if let Err(error) = std::fs::remove_dir_all(above) {
            eprintln!("removing {}: {error}", above.display());
        }
    }
}

#[cfg(unix)]
fn seeded_cargo() -> &'static Path {
    static SHIM: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    SHIM.get_or_init(|| {
        let path = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("seeded-cargo-{}", std::process::id()));
        let lock = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock");
        let script = format!(
            "#!/bin/sh\nif [ \"$1\" = fetch ]; then\n  cp '{lock}' Cargo.lock\n  \
             set -- \"$@\" --target \"$('{cargo}' -vV | sed -n 's/^host: //p')\"\nfi\n\
             exec '{cargo}' \"$@\"\n",
            lock = lock.display(),
            cargo = env!("CARGO")
        );
        // Written by another process, so that no test forks while it is open here.
        let status = Command::new("sh")
            .args([
                "-c",
                "printf %s \"$0\" > \"$1\" && chmod +x \"$1\"",
                &script,
            ])
            .arg(&path)
            .status()
            .unwrap();
        assert!(status.success());
        path
    })
}

fn yaml(path: &Path) -> Value {
    serde_yaml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[path = "scaffold_modules/checks.rs"]
mod checks;
#[cfg(unix)]
#[path = "scaffold_modules/lifecycle.rs"]
mod lifecycle;
#[path = "scaffold_modules/plan_status.rs"]
mod plan_status;
#[path = "scaffold_modules/scaffolding.rs"]
mod scaffolding;
