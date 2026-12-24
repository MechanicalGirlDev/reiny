//! A real owner, killed, and what the next `apply` and `stop` do with the processes it leaves:
//! those that the owner's pipe cannot reach.
//!
//! The modules are this test binary behind wrappers, so it needs its own `main`. Every run has
//! a lock directory of its own (`TMPDIR`), and signals go only to processes it started.

#[cfg(not(target_os = "linux"))]
fn main() {}

#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    let arguments: Vec<_> = std::env::args().collect();
    if arguments.iter().any(|argument| argument == "--sdk-daemon") {
        return linux::daemon();
    }
    if arguments
        .iter()
        .any(|argument| argument == "--module-bindings")
    {
        return linux::module();
    }
    linux::what_a_killed_owner_leaves()?;
    println!("what a killed owner leaves is stopped or named: passed");
    Ok(())
}

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::BTreeMap;
    use std::fmt::Write as _;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Output, Stdio};
    use std::sync::Arc;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use anyhow::{Context, Result, ensure};
    use reiny::bindings::{MODULE_BINDINGS_VERSION, ModuleBindings};
    use reiny::engine::Local;
    use reiny::{RuntimeOptions, run_with};
    use reiny_engine_zenoh::ZenohOptions;

    const REINY: &str = env!("CARGO_BIN_EXE_reiny");
    const PATIENCE: Duration = Duration::from_secs(30);

    /// A module of the deployment: says who it is and runs until it is told to stop.
    pub(super) fn module() -> Result<()> {
        let options = RuntimeOptions::from_args("module", ZenohOptions::default());
        let name = std::env::args()
            .skip_while(|argument| argument != "--name")
            .nth(1)
            .context("no --name")?
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_owned();
        run_with(options, |cloudy| async move {
            cloudy.ready()?;
            std::fs::write(format!("../pids/{name}"), std::process::id().to_string())?;
            cloudy.shutdown().await;
            std::fs::write(format!("../stopped/{name}"), "")?;
            Ok(())
        })
    }

    /// A program of the SDK that a module detaches on purpose.
    pub(super) fn daemon() -> Result<()> {
        let options = RuntimeOptions::new("daemon", Arc::new(Local::new()))
            .with_domain("daemon".into())
            .with_bindings(ModuleBindings {
                version: MODULE_BINDINGS_VERSION,
                namespace: "daemon".into(),
                endpoint_namespace: "daemon".into(),
                inputs: BTreeMap::new(),
                outputs: BTreeMap::new(),
                children: BTreeMap::new(),
                executables: Vec::new(),
            })
            .without_tracing()
            .without_module_report();
        run_with(options, |cloudy| async move {
            std::fs::write("../pids/sdk-daemon", std::process::id().to_string())?;
            cloudy.shutdown().await;
            std::fs::write("../stopped/sdk-daemon", "")?;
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

    fn running(pid: u32) -> bool {
        std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
            stat.rsplit_once(')')
                .is_some_and(|(_, rest)| !rest.trim_start().starts_with('Z'))
        })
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

    /// The processes of one deployment; kills those left should the test fail.
    struct Deployment {
        directory: tempfile::TempDir,
        root: PathBuf,
        modules: Vec<&'static str>,
        seen: Vec<u32>,
    }

    impl Drop for Deployment {
        fn drop(&mut self) {
            for pid in &self.seen {
                if running(*pid) {
                    signal("-KILL", *pid);
                }
            }
        }
    }

    impl Deployment {
        fn command(&self, arguments: &[&str]) -> Result<Output> {
            Ok(Command::new(REINY)
                .args(arguments)
                .current_dir(&self.root)
                // The lock and record directory of this run alone.
                .env("TMPDIR", self.directory.path())
                .stdin(Stdio::null())
                .output()?)
        }

        fn apply(&self) -> Result<Output> {
            self.command(&["apply", ".", "--detach", "--ready-timeout", "90"])
        }

        fn succeed(&self, output: Output) -> Result<Vec<u8>> {
            ensure!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stderr),
                std::fs::read_to_string(self.root.join(".reiny/owner.log")).unwrap_or_default()
            );
            Ok(output.stdout)
        }

        fn pid(&mut self, name: &str) -> Result<u32> {
            let path = self.root.join("pids").join(name);
            ensure!(
                eventually(|| std::fs::read_to_string(&path).is_ok_and(|text| !text.is_empty())),
                "no {name}"
            );
            let pid = std::fs::read_to_string(path)?.trim().parse()?;
            self.seen.push(pid);
            Ok(pid)
        }

        /// Start the deployment and return every process of it that is to be stopped.
        fn up(&mut self) -> Result<(u32, BTreeMap<String, u32>)> {
            for name in &self.modules {
                let path = self.root.join("pids").join(name);
                if path.exists() {
                    std::fs::remove_file(path)?;
                }
            }
            let output = self.apply()?;
            self.succeed(output)?;
            let status: serde_json::Value = serde_json::from_slice(&{
                let output = self.command(&["status", ".", "--json"])?;
                self.succeed(output)?
            })?;
            let owner = u32::try_from(status["owner_pid"].as_u64().context("no owner")?)?;
            self.seen.push(owner);
            let mut processes = BTreeMap::new();
            for (namespace, module) in status["modules"].as_object().context("no modules")? {
                let pid = u32::try_from(module["pid"].as_u64().context("no pid")?)?;
                self.seen.push(pid);
                let name = namespace.rsplit('/').next().unwrap_or_default();
                processes.insert(format!("{name}, started by the owner"), pid);
            }
            for name in self.modules.clone() {
                processes.insert(name.to_owned(), self.pid(name)?);
            }
            processes.insert("sdk-daemon".into(), self.pid("sdk-daemon")?);
            Ok((owner, processes))
        }

        fn records(&self) -> usize {
            fn count(path: &Path) -> usize {
                let Ok(entries) = std::fs::read_dir(path) else {
                    return 0;
                };
                entries
                    .filter_map(std::result::Result::ok)
                    .map(|entry| {
                        let path = entry.path();
                        if path.is_dir() {
                            count(&path)
                        } else {
                            usize::from(path.extension().is_some_and(|end| end == "json"))
                        }
                    })
                    .sum()
            }
            count(&self.root.join(".reiny/records"))
        }

        /// Kill the owner and wait until it is gone. Whatever the pipe reaches goes with it.
        fn kill_owner(owner: u32) -> Result<()> {
            ensure!(signal("-KILL", owner));
            ensure!(eventually(|| !running(owner)), "the owner is still there");
            Ok(())
        }
    }

    /// The wrappers, and what each of them does with the module it starts.
    fn wrappers(binary: &str, node: bool) -> Vec<(&'static str, &'static str, String)> {
        let run = format!("import subprocess, sys\nsubprocess.run([{binary:?}] + sys.argv[1:])\n");
        let spawned = format!(
            "#!/usr/bin/env python3\n\
             import multiprocessing, os, sys\n\
             def module(arguments):\n\
             \x20   os.execv({binary:?}, [{binary:?}] + arguments)\n\
             if __name__ == '__main__':\n\
             \x20   child = multiprocessing.get_context('spawn').Process(target=module, args=(sys.argv[1:],))\n\
             \x20   child.start()\n\
             \x20   child.join()\n"
        );
        // A module of reiny 0.11.0 knows neither the pipe nor the records: hide both from a
        // module of today, which then stops on SIGTERM as that one does.
        let old = format!(
            "#!/bin/sh\nunset REINY_OWNER_LEASE REINY_OWNER_RECORDS\nexec {binary:?} \"$@\"\n"
        );
        // Detaches, once each: a program of the SDK and one that is not.
        let keeper = format!(
            "#!/bin/sh\n\
             if [ ! -e ../pids/sdk-daemon ]; then\n\
             \x20 env -u REINY_OWNER_LEASE setsid {binary:?} --sdk-daemon </dev/null >/dev/null 2>&1 &\n\
             fi\n\
             if [ -e ../pids/want-daemon ] && [ ! -e ../pids/daemon ]; then\n\
             \x20 setsid sleep 300 </dev/null >/dev/null 2>&1 &\n\
             \x20 echo $! >../pids/daemon\n\
             fi\n\
             exec {binary:?} \"$@\"\n"
        );
        let mut all = vec![
            (
                "python",
                "python subprocess",
                format!("#!/usr/bin/env python3\n{run}"),
            ),
            ("spawned", "multiprocessing spawn", spawned),
            ("old", "0.11.0", old),
            ("keeper", "daemons", keeper),
        ];
        if node {
            // Node marks the owner's pipe close-on-exec only if no free descriptor number
            // above 15 lies below it. Close it, so that the module never gets it.
            let script = format!(
                "#!/usr/bin/env node\n\
                 require('fs').closeSync(Number(process.env.REINY_OWNER_LEASE.split(':')[0]));\n\
                 require('child_process').spawn({binary:?}, process.argv.slice(2), {{ stdio: 'inherit' }});\n"
            );
            all.push(("node", "node child_process", script));
        }
        all
    }

    fn deployment() -> Result<Deployment> {
        let directory = tempfile::tempdir()?;
        let root = directory.path().join("project");
        for part in ["bin", "pids", "stopped"] {
            std::fs::create_dir_all(root.join(part))?;
        }
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let name = format!("owner-leftovers-{}-{nanos}", std::process::id());
        let node = Command::new("node")
            .arg("--version")
            .stdout(Stdio::null())
            .status()
            .is_ok();
        if !node {
            println!("node is not installed: its wrapper is not covered");
        }
        let binary = std::env::current_exe()?;
        let binary = binary.to_str().context("test binary path")?;
        let mut modules = String::new();
        let mut names = Vec::new();
        for (module, _, script) in wrappers(binary, node) {
            let path = root.join(module);
            std::fs::create_dir(&path)?;
            std::fs::write(
                path.join("main.yaml"),
                format!("version: 3\nrun: {{provider: process, bin: {module}}}\n"),
            )?;
            writeln!(modules, "  {module}: {{source: {module}}}")?;
            let source = root.join(format!("{module}.source"));
            std::fs::write(&source, script)?;
            std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o755))?;
            // A subprocess copy keeps this process from holding a write descriptor at exec.
            ensure!(
                Command::new("cp")
                    .arg("-p")
                    .arg(&source)
                    .arg(root.join("bin").join(module))
                    .status()?
                    .success()
            );
            names.push(module);
        }
        std::fs::write(
            root.join("main.yaml"),
            format!(
                "version: 3\ndeployment: {name}\ndomain: {name}\nproviders:\n  process: {{type: process, bin_dir: bin, zenoh_config: zenoh.json5}}\nmodules:\n{modules}"
            ),
        )?;
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
        let endpoint =
            format!("{{ exit_on_failure: false, endpoints: [\"tcp/127.0.0.1:{port}\"] }}");
        std::fs::write(
            root.join("zenoh.json5"),
            format!(
                "{{ mode: \"router\", scouting: {{ multicast: {{ enabled: false }}, gossip: {{ enabled: false }} }}, listen: {endpoint}, connect: {endpoint} }}\n"
            ),
        )?;
        Ok(Deployment {
            directory,
            root,
            modules: names,
            seen: Vec::new(),
        })
    }

    pub(super) fn what_a_killed_owner_leaves() -> Result<()> {
        let mut deployment = deployment()?;

        // A live owner: `stop` also ends the program that left its module's process group.
        let (_, processes) = deployment.up()?;

        // The owner forgets a process it has reaped, which could not do so itself.
        let recorded = deployment.records();
        ensure!(signal("-KILL", processes["old"]));
        ensure!(
            eventually(|| deployment.records() < recorded),
            "the record of a reaped module stays"
        );
        let output = deployment.command(&["stop", "."])?;
        deployment.succeed(output)?;
        for (name, pid) in &processes {
            ensure!(!running(*pid), "{name} survived `stop`");
        }
        ensure!(
            deployment.root.join("stopped/sdk-daemon").exists(),
            "the detached SDK program was not asked to stop"
        );
        ensure!(deployment.records() == 0, "records stay after a clean stop");

        // A killed owner: the next `apply` stops what is left, then starts.
        std::fs::remove_file(deployment.root.join("pids/sdk-daemon"))?;
        let (owner, before) = deployment.up()?;
        std::fs::remove_dir_all(deployment.root.join("stopped"))?;
        std::fs::create_dir(deployment.root.join("stopped"))?;
        Deployment::kill_owner(owner)?;
        std::thread::sleep(Duration::from_secs(3));
        // What the pipe cannot reach is still running.
        for name in &deployment.modules {
            if *name != "keeper" {
                ensure!(running(before[*name]), "{name} ended with the owner");
            }
        }
        ensure!(running(before["sdk-daemon"]));
        std::fs::remove_file(deployment.root.join("pids/sdk-daemon"))?;
        let (owner, after) = deployment.up()?;
        for (name, pid) in &before {
            ensure!(!running(*pid), "{name} runs twice");
        }
        for name in deployment.modules.iter().filter(|name| **name != "keeper") {
            ensure!(
                deployment.root.join("stopped").join(name).exists(),
                "{name} did not shut down cooperatively"
            );
        }

        // `stop` without an owner does the same.
        Deployment::kill_owner(owner)?;
        let output = deployment.command(&["stop", "."])?;
        let said = String::from_utf8_lossy(&output.stderr).into_owned();
        deployment.succeed(output)?;
        ensure!(said.contains("recorded, token matches"), "{said}");
        for (name, pid) in &after {
            ensure!(!running(*pid), "{name} survived `stop` without an owner");
        }
        ensure!(deployment.records() == 0, "records stay after the sweep");

        refuses_what_it_cannot_decide(&mut deployment)
    }

    /// A detached program that is not of the SDK has no record.
    fn refuses_what_it_cannot_decide(deployment: &mut Deployment) -> Result<()> {
        std::fs::remove_file(deployment.root.join("pids/sdk-daemon"))?;
        std::fs::write(deployment.root.join("pids/want-daemon"), "")?;
        let (owner, processes) = deployment.up()?;
        let daemon = deployment.pid("daemon")?;
        Deployment::kill_owner(owner)?;

        let output = deployment.apply()?;
        let said = String::from_utf8_lossy(&output.stderr).into_owned();
        ensure!(!output.status.success(), "apply started beside a stranger");
        for part in ["nothing was started", &format!("`kill {daemon}`")] {
            ensure!(said.contains(part), "no {part:?} in {said}");
        }
        ensure!(running(daemon), "a process without a record was signalled");
        for (name, pid) in &processes {
            ensure!(!running(*pid), "{name} was not stopped before the refusal");
        }

        let output = deployment.command(&["stop", "."])?;
        let said = String::from_utf8_lossy(&output.stderr).into_owned();
        ensure!(!output.status.success(), "stop claims to be done: {said}");
        ensure!(said.contains(&format!("`kill {daemon}`")), "{said}");

        // What the message says to do.
        ensure!(signal("-TERM", daemon));
        ensure!(eventually(|| !running(daemon)));
        std::fs::remove_file(deployment.root.join("pids/sdk-daemon"))?;
        deployment.up()?;
        let output = deployment.command(&["stop", "."])?;
        deployment.succeed(output)?;
        Ok(())
    }
}
