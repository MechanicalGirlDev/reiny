//! A real owner and a real SDK module: the module outlives a stopped owner and ends
//! cooperatively when the owner is killed.
//!
//! The module is this test binary, started through a shell script; so it needs its own `main`.

#[cfg(not(unix))]
fn main() {}

#[cfg(unix)]
fn main() -> anyhow::Result<()> {
    if std::env::args().any(|argument| argument == "--module-bindings") {
        return unix::module();
    }
    unix::the_module_ends_with_its_owner_and_not_before()?;
    println!("the module ends with its owner and not before: passed");
    Ok(())
}

#[cfg(unix)]
mod unix {
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use anyhow::{Context, Result, ensure};
    use reiny::{RuntimeOptions, run_with};
    use reiny_engine_zenoh::ZenohOptions;

    const REINY: &str = env!("CARGO_BIN_EXE_reiny");
    const PATIENCE: Duration = Duration::from_secs(20);

    pub(super) fn module() -> Result<()> {
        let options = RuntimeOptions::from_args("module", ZenohOptions::default());
        run_with(options, |cloudy| async move {
            cloudy.ready()?;
            // By rename: the test reads it as soon as it is there.
            std::fs::write("module.pid.new", std::process::id().to_string())?;
            std::fs::rename("module.pid.new", "module.pid")?;
            cloudy.shutdown().await;
            std::fs::write("stopped", "")?;
            Ok(())
        })
    }

    /// Signal 0 only asks whether the process still exists.
    fn signal(name: &str, pid: u32) -> bool {
        Command::new("kill")
            .args([name, &pid.to_string()])
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }

    fn eventually(mut done: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + PATIENCE;
        while !done() {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        true
    }

    /// Should the test fail: kills what it recorded, then asks for whatever else there is.
    struct Recorded<'a>(&'a Path, Vec<u32>);

    impl Drop for Recorded<'_> {
        fn drop(&mut self) {
            for pid in &self.1 {
                if signal("-0", *pid) {
                    signal("-KILL", *pid);
                }
            }
            // An owner that the test did not get as far as recording; after the test
            // passed there is none, and this only says so.
            drop(reiny(self.0, &["stop", "."]));
        }
    }

    fn reiny(root: &Path, arguments: &[&str]) -> Result<Vec<u8>> {
        let log = std::fs::File::create(root.join("cli.log"))?;
        let output = Command::new(REINY)
            .args(arguments)
            .current_dir(root)
            .stdin(Stdio::null())
            .stderr(log)
            .output()?;
        ensure!(
            output.status.success(),
            "reiny {arguments:?}: {}",
            std::fs::read_to_string(root.join("cli.log"))?
        );
        Ok(output.stdout)
    }

    /// A deployment of one module on a loopback port of its own.
    fn deployment(root: &Path) -> Result<Option<tokio::net::TcpSocket>> {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let name = format!("owner-lease-{}-{nanos}", std::process::id());
        std::fs::write(
            root.join("deployment.yaml"),
            format!(
                "version: 5\ndeployment: {name}\ndomain: {name}\nengine: zenoh\nengine_config: zenoh.json5\n\
                 providers:\n  process: {{bin_dir: bin}}\nmodules:\n  module: {{source: .}}\n"
            ),
        )?;
        std::fs::write(root.join("main.yaml"), "version: 5\nimpl: {bin: module}\n")?;
        let (reserved, port) = reserve()?;
        let endpoint =
            format!("{{ exit_on_failure: false, endpoints: [\"tcp/127.0.0.1:{port}\"] }}");
        std::fs::write(
            root.join("zenoh.json5"),
            format!(
                "{{ mode: \"router\", scouting: {{ multicast: {{ enabled: false }}, gossip: {{ enabled: false }} }}, listen: {endpoint}, connect: {endpoint} }}\n"
            ),
        )?;
        std::fs::create_dir(root.join("bin"))?;
        let script = root.join("module.sh");
        let binary = std::env::current_exe()?;
        std::fs::write(
            &script,
            format!("#!/bin/sh\nexec '{}' \"$@\"\n", binary.display()),
        )?;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))?;
        // A subprocess copy keeps this process from holding a write descriptor at exec.
        ensure!(
            Command::new("cp")
                .arg("-p")
                .arg(&script)
                .arg(root.join("bin/module"))
                .status()?
                .success()
        );
        Ok(reserved)
    }

    /// A loopback port held by a socket that is bound and does not listen: the router, which
    /// sets `SO_REUSEADDR`, can still listen there, and nobody else is given it. Elsewhere
    /// than on Linux the socket is released at once.
    fn reserve() -> Result<(Option<tokio::net::TcpSocket>, u16)> {
        let socket = tokio::net::TcpSocket::new_v4()?;
        socket.set_reuseaddr(true)?;
        socket.bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))?;
        let port = socket.local_addr()?.port();
        Ok((cfg!(target_os = "linux").then_some(socket), port))
    }

    pub(super) fn the_module_ends_with_its_owner_and_not_before() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let root = directory.path();
        let _reserved = deployment(root)?;
        let mut recorded = Recorded(root, Vec::new());
        reiny(root, &["apply", ".", "--detach", "--ready-timeout", "60"])?;
        let status: serde_json::Value =
            serde_json::from_slice(&reiny(root, &["status", ".", "--json"])?)?;
        let owner = u32::try_from(status["owner_pid"].as_u64().context("no owner")?)?;
        recorded.1.push(owner);
        let module: u32 = std::fs::read_to_string(root.join("module.pid"))?.parse()?;
        recorded.1.push(module);
        let stopped = root.join("stopped");

        // A stopped owner, for longer than the grace a module gets once the owner is gone.
        ensure!(signal("-STOP", owner));
        std::thread::sleep(Duration::from_secs(3));
        ensure!(
            signal("-0", module) && !stopped.exists(),
            "stopped with its owner"
        );
        ensure!(signal("-CONT", owner));

        // A repeated apply keeps the owner and the module.
        reiny(root, &["apply", ".", "--detach", "--ready-timeout", "60"])?;
        ensure!(
            signal("-0", module) && !stopped.exists(),
            "ended by an apply"
        );

        ensure!(signal("-KILL", owner));
        ensure!(
            eventually(|| !signal("-0", module)),
            "the module outlived its owner"
        );
        ensure!(
            stopped.exists(),
            "the module did not shut down cooperatively"
        );
        Ok(())
    }
}
