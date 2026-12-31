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
    unix::the_module_ends_with_its_owner_and_not_before(false)?;
    println!("the module ends with its owner and not before: passed");
    #[cfg(target_os = "linux")]
    {
        unix::the_module_ends_with_its_owner_and_not_before(true)?;
        println!("so does one that is handed numbers above its limit: passed");
    }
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
        #[cfg(target_os = "linux")]
        if Path::new("crowded").exists() {
            uncrowd()?;
        }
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

    /// Descriptors that the owner inherits, so that what it makes for a module has a number
    /// above 1024, the soft limit the module is started with here.
    #[cfg(target_os = "linux")]
    const CROWD: i32 = 1100;

    /// `reiny apply` with every number below `CROWD` taken.
    #[cfg(target_os = "linux")]
    fn crowded_apply(root: &Path) -> Result<()> {
        use std::os::fd::AsRawFd as _;
        use std::os::unix::process::CommandExt as _;

        let null = std::fs::File::open("/dev/null")?;
        let null = null.as_raw_fd();
        let log = std::fs::File::create(root.join("cli.log"))?;
        let mut command = Command::new(REINY);
        command
            .args(["apply", ".", "--detach", "--ready-timeout", "60"])
            .current_dir(root)
            .stdin(Stdio::null())
            .stderr(log);
        // SAFETY: `setrlimit`, `fcntl` and `dup2` are system calls, and nothing is allocated.
        unsafe {
            command.pre_exec(move || {
                let mut limit = libc::rlimit {
                    rlim_cur: 0,
                    rlim_max: 0,
                };
                if libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                limit.rlim_cur = 4096.min(limit.rlim_max);
                if libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                for number in 3..CROWD {
                    // What the spawn itself has open is left as it is.
                    if libc::fcntl(number, libc::F_GETFD) == -1 && libc::dup2(null, number) == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
        let output = command.output()?;
        ensure!(
            output.status.success(),
            "crowded apply: {}",
            std::fs::read_to_string(root.join("cli.log"))?
        );
        Ok(())
    }

    /// The numbers of the owner's pipe and of the start mark in the module `pid`.
    #[cfg(target_os = "linux")]
    fn handed_over(pid: u32) -> Result<(u32, u32)> {
        let environment = std::fs::read(format!("/proc/{pid}/environ"))?;
        let lease = String::from_utf8_lossy(&environment)
            .split('\0')
            .find_map(|variable| variable.strip_prefix("REINY_OWNER_LEASE="))
            .and_then(|value| value.split(':').next())
            .and_then(|number| number.parse().ok())
            .context("no lease")?;
        let mut mark = None;
        for open in std::fs::read_dir(format!("/proc/{pid}/fd"))? {
            let open = open?;
            if std::fs::read_link(open.path())
                .is_ok_and(|to| to.extension().is_some_and(|end| end == "lock"))
            {
                mark = open.file_name().to_string_lossy().parse().ok();
            }
        }
        Ok((lease, mark.context("no start mark")?))
    }

    /// A module of a crowded owner drops what it has only from the test, and runs with the
    /// usual limit, below the numbers of what it was handed.
    #[cfg(target_os = "linux")]
    fn uncrowd() -> Result<()> {
        for number in 3..CROWD {
            // SAFETY: nothing of this process has opened a file yet.
            unsafe { libc::close(number) };
        }
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: the kernel writes and reads one `rlimit` where it is told to.
        let lowered = unsafe {
            libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) == 0 && {
                limit.rlim_cur = 1024;
                libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit) == 0
            }
        };
        ensure!(lowered, std::io::Error::last_os_error());
        Ok(())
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

    pub(super) fn the_module_ends_with_its_owner_and_not_before(crowded: bool) -> Result<()> {
        let directory = tempfile::tempdir()?;
        let root = directory.path();
        let _reserved = deployment(root)?;
        let mut recorded = Recorded(root, Vec::new());
        if crowded {
            #[cfg(target_os = "linux")]
            {
                std::fs::write(root.join("crowded"), "")?;
                crowded_apply(root)?;
            }
        } else {
            reiny(root, &["apply", ".", "--detach", "--ready-timeout", "60"])?;
        }
        let status: serde_json::Value =
            serde_json::from_slice(&reiny(root, &["status", ".", "--json"])?)?;
        let owner = u32::try_from(status["owner_pid"].as_u64().context("no owner")?)?;
        recorded.1.push(owner);
        let module: u32 = std::fs::read_to_string(root.join("module.pid"))?.parse()?;
        recorded.1.push(module);
        let stopped = root.join("stopped");
        #[cfg(target_os = "linux")]
        if crowded {
            let (lease, mark) = handed_over(module)?;
            ensure!(
                lease > 1024 && mark > 1024,
                "the pipe has number {lease} and the mark {mark}"
            );
        }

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
