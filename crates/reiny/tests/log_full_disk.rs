//! A module whose log cannot be written goes on. `/dev/full` answers every write as a full disk
//! does. A test with a `main` of its own: the harness writes to the same standard output.

fn main() {
    #[cfg(target_os = "linux")]
    linux::main();
}

#[cfg(target_os = "linux")]
mod linux {
    #![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

    use std::collections::BTreeMap;
    use std::process::{Command, Stdio};
    use std::sync::Arc;

    use reiny::bindings::{MODULE_BINDINGS_VERSION, ModuleBindings};
    use reiny::engine::Local;
    use reiny::{RuntimeOptions, run_with};

    const CHILD: &str = "LOG_FULL_DISK_CHILD";

    /// A module with reiny's own log, which logs and returns.
    fn module() {
        let options = RuntimeOptions::new("full", Arc::new(Local::new()))
            .with_domain("log".into())
            .with_bindings(ModuleBindings {
                version: MODULE_BINDINGS_VERSION,
                namespace: "full".into(),
                endpoint_namespace: "full".into(),
                inputs: BTreeMap::new(),
                outputs: BTreeMap::new(),
                children: BTreeMap::new(),
                executables: Vec::new(),
            })
            .without_module_report();
        run_with(options, |_ctx| async {
            tracing::warn!("cleaning up");
            Ok(())
        })
        .expect("module");
    }

    pub(crate) fn main() {
        if std::env::var_os(CHILD).is_some() {
            module();
            return;
        }
        let full = || {
            let file = std::fs::OpenOptions::new().write(true).open("/dev/full");
            Stdio::from(file.expect("/dev/full"))
        };
        let status = Command::new(std::env::current_exe().expect("own path"))
            .env(CHILD, "1")
            .stdout(full())
            .stderr(full())
            .status()
            .expect("child");
        assert!(status.success(), "the module failed on its log: {status:?}");
        println!("a module whose log cannot be written goes on: ok");
    }
}
