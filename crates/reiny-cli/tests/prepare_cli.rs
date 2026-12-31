//! Real CLI processes: protocol framing, cancellation, frozen apply and leases.

#[path = "../../reiny/src/test_accepting.rs"]
mod accepting;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use reiny_engine_zenoh::zenoh::{self, Wait};
use reiny_launch::{ApplyEvent, PrepareEvent, PreparedDeployment};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

const BIN: &str = env!("CARGO_BIN_EXE_reiny");
const DEADLINE: Duration = Duration::from_secs(45);

fn reiny() -> Command {
    let mut command = Command::new(BIN);
    command.env_remove("CARGO_TARGET_DIR");
    command
}

/// `Cargo.lock` of the package in `directory`, which a `cargo` provider builds as it is.
fn lock(directory: &std::path::Path) -> Result<()> {
    let output = Command::new(env!("CARGO"))
        .args(["generate-lockfile", "--offline"])
        .current_dir(directory)
        .output()?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}
const FIXTURE: &str = r#"
use std::{env,fs,io::{Read,Write},net::TcpStream,process::Command};
fn main() {
    let args: Vec<_> = env::args().collect();
    let value = |name: &str| args.windows(2).find(|p| p[0] == name).map(|p| p[1].clone());
    if let Some(address) = value("--child") {
        let mut socket = TcpStream::connect(address).unwrap();
        writeln!(socket, "child {}", std::process::id()).unwrap();
        let mut byte = [0]; let _ = socket.read(&mut byte); return;
    }
    if let Some(output) = value("--build") {
        println!("builder stdout is not protocol");
        eprintln!("builder stderr");
        let mut marker = fs::OpenOptions::new().create(true).append(true).open(format!("{}/invocations", value("--in").unwrap())).unwrap();
        writeln!(marker, "build").unwrap();
        if let Some(address) = value("--gate") {
            Command::new(env::current_exe().unwrap()).args(["--child", &address]).spawn().unwrap();
            let mut socket = TcpStream::connect(address).unwrap();
            writeln!(socket, "builder {}", std::process::id()).unwrap();
            let mut byte = [0]; socket.read_exact(&mut byte).unwrap();
        }
        if value("--fail").is_some() { std::process::exit(23); }
        fs::copy(env::current_exe().unwrap(), output).unwrap(); return;
    }
    if let Some(report) = value("--report") {
        let path = env::var("REINY_MODULE_REPORT").unwrap();
        fs::write(format!("{path}.tmp"), report).unwrap();
        fs::rename(format!("{path}.tmp"), path).unwrap();
    }
    let mut socket = TcpStream::connect(value("--address").unwrap()).unwrap();
    writeln!(socket, "app {}", std::process::id()).unwrap();
    let mut byte = [0]; let _ = socket.read(&mut byte);
}
"#;

struct Fixture {
    root: tempfile::TempDir,
    builder: PathBuf,
    domain: String,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        match reiny_launch::DeploymentClient::find(self.root.path()) {
            Ok(Some(client)) => {
                if let Err(error) = client.stop() {
                    eprintln!("fixture owner cleanup: {error:#}");
                }
            }
            Ok(None) => {}
            Err(error) => eprintln!("fixture endpoint cleanup: {error:#}"),
        }
    }
}

impl Fixture {
    fn new() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let source = root.path().join("fixture.rs");
        let builder = root
            .path()
            .join(format!("builder{}", std::env::consts::EXE_SUFFIX));
        std::fs::write(&source, FIXTURE)?;
        let output = Command::new("rustc")
            .arg("--edition=2024")
            .arg(source)
            .arg("-o")
            .arg(&builder)
            .output()?;
        ensure!(
            output.status.success(),
            "fixture compilation: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let domain = format!(
            "test-{}",
            root.path()
                .file_name()
                .context("fixture directory")?
                .to_string_lossy()
                .trim_start_matches('.')
        );
        Ok(Self {
            root,
            builder,
            domain,
        })
    }

    /// The program is the fixture itself. Its build script runs the builder every time, with
    /// `flags` beyond the gate.
    fn manifest(&self, gate: Option<String>, runtime: Option<(&str, &str)>) -> Result<()> {
        self.builds(gate, &[])?;
        let report = json!({"version":4,"engine":"zenoh","fingerprint_version":2,"namespace":"cli/app","endpoint_namespace":"cli/app","inputs":{},"outputs":{}}).to_string();
        let mut call = json!({"source":"."});
        let mut root = json!({
            "version":5, "deployment":"cli", "domain":self.domain, "engine":"zenoh",
            "providers":{"process":{"cargo":{"profile":"dev"}}},
        });
        if let Some((address, endpoint)) = runtime {
            call["args"] = json!(["--address", address, "--report", report]);
            root["engine_config"] = "zenoh.json".into();
            std::fs::write(
                self.root.path().join("zenoh.json"),
                json!({"connect":{"endpoints":[endpoint]},"listen":{"endpoints":[]},"scouting":{"multicast":{"enabled":false}}}).to_string(),
            )?;
        }
        root["modules"] = json!({ "app": call });
        std::fs::write(
            self.root.path().join("deployment.yaml"),
            serde_yaml::to_string(&root)?,
        )?;
        Ok(())
    }

    fn builds(&self, gate: Option<String>, flags: &[&str]) -> Result<()> {
        let package = self.root.path();
        std::fs::create_dir_all(package.join("src"))?;
        std::fs::write(package.join("main.yaml"), "version: 5\nimpl: {bin: app}\n")?;
        std::fs::write(
            package.join("Cargo.toml"),
            "[workspace]\n[package]\nname = \"app\"\nversion = \"0.0.0\"\nedition = \"2024\"\n",
        )?;
        std::fs::write(package.join("src/main.rs"), FIXTURE)?;
        let mut arguments = vec!["--build".to_owned(), "built".to_owned()];
        if let Some(gate) = gate {
            arguments.extend(["--gate".to_owned(), gate]);
        }
        arguments.extend(flags.iter().map(|&flag| flag.to_owned()));
        // A file that is never there makes Cargo run the script again every time.
        std::fs::write(
            package.join("build.rs"),
            format!(
                "fn main() {{\n    println!(\"cargo:rerun-if-changed=never\");\n    \
                 let out = std::env::var(\"OUT_DIR\").unwrap();\n    \
                 let status = std::process::Command::new({builder:?}).args({arguments:?})\n        \
                 .arg(\"--in\").arg({package:?}).current_dir(out).status().unwrap();\n    \
                 std::process::exit(status.code().unwrap_or(1));\n}}\n",
                builder = self.builder.display().to_string(),
                package = package.display().to_string(),
            ),
        )?;
        lock(package)
    }

    fn prepared(&self) -> PathBuf {
        self.root.path().join("prepared.json")
    }

    fn ready_key(&self) -> String {
        format!("reiny/v3/{}/cli/app/@ready", self.domain)
    }

    fn prepare(&self) -> Result<Vec<Value>> {
        let output = reiny()
            .arg("prepare")
            .arg(self.root.path())
            .arg("--out")
            .arg(self.prepared())
            .args(["--events", "jsonl"])
            .stdin(Stdio::null())
            .output()?;
        ensure!(
            output.status.success(),
            "prepare: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        protocol(&output.stdout, "success")
    }
}

fn protocol(stdout: &[u8], status: &str) -> Result<Vec<Value>> {
    ensure!(stdout.last() == Some(&b'\n'), "missing final newline");
    let events: Vec<Value> = std::str::from_utf8(stdout)?
        .lines()
        .map(serde_json::from_str)
        .collect::<std::result::Result<_, _>>()?;
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event["v"], 1);
        assert_eq!(event["seq"], u64::try_from(index)? + 1);
        if events
            .first()
            .is_some_and(|first| first["event"] == "apply_started")
        {
            let mut payload = event.clone();
            let fields = payload.as_object_mut().context("apply event object")?;
            let _version = fields.remove("v");
            let _sequence = fields.remove("seq");
            let _event: ApplyEvent = serde_json::from_value(payload)?;
        }
    }
    assert_eq!(
        events
            .iter()
            .filter(|event| event["event"] == "finished")
            .count(),
        1
    );
    assert_eq!(events.last().context("terminal")?["status"], status);
    Ok(events)
}

struct Cli {
    child: tokio::process::Child,
    lines: BufReader<tokio::process::ChildStdout>,
    stdout: Vec<u8>,
    stderr: tempfile::NamedTempFile,
    owner_log: PathBuf,
}

impl Cli {
    fn spawn(command: &str, fixture: &Fixture) -> Result<Self> {
        Self::spawn_with(command, fixture, |_| {})
    }

    fn spawn_with(
        command: &str,
        fixture: &Fixture,
        configure: impl FnOnce(&mut tokio::process::Command),
    ) -> Result<Self> {
        let stderr = tempfile::NamedTempFile::new()?;
        let mut process = tokio::process::Command::from(reiny());
        configure(&mut process);
        process.arg(if command.starts_with("apply-") {
            "apply"
        } else {
            command
        });
        if command == "apply-source" || command == "apply-follow-source" {
            // Builds from the manifest, as an operator's repeated apply does.
            process
                .arg(fixture.root.path())
                .args(["--ready-timeout", "20"]);
            if command == "apply-source" {
                process.arg("--detach");
            }
        } else if command == "prepare" {
            process
                .arg(fixture.root.path())
                .arg("--out")
                .arg(fixture.prepared());
        } else {
            process
                .arg("--prepared")
                .arg(fixture.prepared())
                .args(["--ready-timeout", "20"]);
            // A prepared apply cannot use any compiler or the original builder.
            process.env("CARGO", fixture.root.path().join("compiler-does-not-exist"));
        }
        process.args(["--events", "jsonl"]);
        if command == "apply-detached" {
            process.arg("--detach");
        } else if !command.ends_with("-source") {
            process.arg("--control-stdin");
        }
        let mut child = process
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(stderr.reopen()?)
            .kill_on_drop(true)
            .spawn()?;
        let lines = BufReader::new(child.stdout.take().context("stdout")?);
        Ok(Self {
            child,
            lines,
            stdout: Vec::new(),
            stderr,
            owner_log: fixture.root.path().join(".reiny/owner.log"),
        })
    }

    fn diagnostic(&self) -> String {
        format!(
            "events: {}; stderr: {}; owner: {}",
            String::from_utf8_lossy(&self.stdout),
            std::fs::read_to_string(self.stderr.path()).unwrap_or_default(),
            std::fs::read_to_string(&self.owner_log).unwrap_or_default()
        )
    }

    async fn event(&mut self, name: &str) -> Result<Value> {
        loop {
            let line =
                tokio::time::timeout(DEADLINE, next_line("the CLI's stdout", &mut self.lines))
                    .await
                    .with_context(|| format!("waiting for {name}; {}", self.diagnostic()))??
                    .with_context(|| {
                        format!(
                            "CLI ended: {}",
                            std::fs::read_to_string(self.stderr.path()).unwrap_or_default()
                        )
                    })?;
            self.stdout.extend_from_slice(line.as_bytes());
            self.stdout.push(b'\n');
            let event: Value = serde_json::from_str(&line)?;
            if event["event"] == name {
                return Ok(event);
            }
        }
    }

    async fn cancel(&mut self, input: &[u8]) -> Result<()> {
        self.child
            .stdin
            .as_mut()
            .context("stdin")?
            .write_all(input)
            .await?;
        Ok(())
    }

    async fn finish(mut self, status: &str, code: i32) -> Result<Vec<Value>> {
        while let Some(line) =
            tokio::time::timeout(DEADLINE, next_line("the CLI's stdout", &mut self.lines))
                .await
                .with_context(|| format!("waiting for CLI stdout EOF; {}", self.diagnostic()))??
        {
            self.stdout.extend_from_slice(line.as_bytes());
            self.stdout.push(b'\n');
            if serde_json::from_str::<Value>(&line)?["event"] == "finished" {
                break;
            }
        }
        let exit = tokio::time::timeout(DEADLINE, self.child.wait())
            .await
            .with_context(|| format!("waiting for CLI process exit; {}", self.diagnostic()))??;
        while let Some(line) =
            tokio::time::timeout(DEADLINE, next_line("the CLI's stdout", &mut self.lines))
                .await
                .context("waiting for stdout EOF after CLI process exit")??
        {
            self.stdout.extend_from_slice(line.as_bytes());
            self.stdout.push(b'\n');
        }
        assert_eq!(
            exit.code(),
            Some(code),
            "{}",
            String::from_utf8_lossy(&std::fs::read(self.stderr.path())?)
        );
        protocol(&self.stdout, status)
    }
}

#[cfg(windows)]
#[tokio::test]
async fn console_interrupt_cancels_and_reaps_the_running_builder_tree() -> Result<()> {
    // Given a CLI in its own console, so the signal cannot reach the test runner.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    fixture.manifest(Some(listener.local_addr()?.to_string()), None)?;
    let cli = Cli::spawn_with("prepare", &fixture, |command| {
        command.creation_flags(0x0000_0010); // CREATE_NEW_CONSOLE
    })?;
    let first = connection(&listener)
        .await
        .context("console fixture first process")?;
    let second = connection(&listener)
        .await
        .context("console fixture second process")?;
    // When an attached helper sends a console interrupt to the registered handler.
    let script = format!(
        r#"
Add-Type -TypeDefinition 'using System; using System.Runtime.InteropServices; public static class Signal {{ public delegate bool Handler(uint kind); public static Handler Ignore = (kind) => true; [DllImport("kernel32.dll",SetLastError=true)] public static extern bool FreeConsole(); [DllImport("kernel32.dll",SetLastError=true)] public static extern bool AttachConsole(uint pid); [DllImport("kernel32.dll",SetLastError=true)] public static extern bool SetConsoleCtrlHandler(Handler handler, bool add); [DllImport("kernel32.dll",SetLastError=true)] public static extern bool GenerateConsoleCtrlEvent(uint kind, uint group); }}'
[Signal]::FreeConsole() | Out-Null
if (-not [Signal]::AttachConsole({pid})) {{ exit 2 }}
if (-not [Signal]::SetConsoleCtrlHandler([Signal]::Ignore, $true)) {{ exit 3 }}
if (-not [Signal]::GenerateConsoleCtrlEvent(1, 0)) {{ exit 4 }}
exit 0
"#,
        pid = cli.child.id().context("CLI PID")?
    );
    let signal = Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command", &script])
        .output()?;
    ensure!(
        signal.status.success(),
        "console signal helper {}: {}",
        signal.status,
        String::from_utf8_lossy(&signal.stderr)
    );
    cli.finish("cancelled", 130)
        .await
        .context("console interrupt terminal")?;
    // Then the signal handler finishes only after both owned processes are gone.
    closed(first).await?;
    closed(second).await?;
    assert!(!fixture.prepared().exists());
    Ok(())
}

async fn connection(
    listener: &tokio::net::TcpListener,
) -> Result<BufReader<tokio::net::TcpStream>> {
    let (socket, _) =
        tokio::time::timeout(DEADLINE, accepting::accept_tokio(listener, accepting::text))
            .await
            .context("waiting for fixture connection")??;
    let mut socket = BufReader::new(socket);
    let line = tokio::time::timeout(DEADLINE, next_line("the fixture's socket", &mut socket))
        .await
        .context("waiting for fixture identity")??;
    ensure!(line.is_some(), "fixture did not identify itself");
    Ok(socket)
}

/// The next line of `source`. One that is not UTF-8 fails naming the source, with its bytes.
async fn next_line(
    source: &str,
    reader: &mut (impl tokio::io::AsyncBufRead + Unpin),
) -> Result<Option<String>> {
    let mut bytes = Vec::new();
    if reader.read_until(b'\n', &mut bytes).await? == 0 {
        return Ok(None);
    }
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
    }
    match String::from_utf8(bytes) {
        Ok(line) => Ok(Some(line)),
        Err(error) => anyhow::bail!("{source} is not UTF-8: {:?}", error.as_bytes()),
    }
}

async fn closed(mut socket: BufReader<tokio::net::TcpStream>) -> Result<()> {
    let mut byte = [0u8; 1];
    let result = tokio::time::timeout(DEADLINE, socket.read(&mut byte))
        .await
        .context("waiting for fixture process socket closure")?;
    assert!(
        matches!(result, Ok(0)) || result.is_err(),
        "fixture process still owns its socket"
    );
    Ok(())
}

#[test]
fn command_prepare_publishes_verified_output_and_only_json_events() -> Result<()> {
    // Given a command builder that writes non-JSON on both output streams.
    let fixture = Fixture::new()?;
    fixture.manifest(None, None)?;
    // When preparing through the executable with closed, uncontrolled stdin.
    let events = fixture.prepare()?;
    // Then stdout is exclusively the shared event protocol and output verifies.
    assert_eq!(events[0]["event"], "started");
    for mut event in events {
        let object = event.as_object_mut().context("event object")?;
        object.remove("v");
        object.remove("seq");
        serde_json::from_value::<PrepareEvent>(event)?;
    }
    PreparedDeployment::load_file(&fixture.prepared())?;
    assert_eq!(
        std::fs::read_to_string(fixture.root.path().join("invocations"))?,
        "build\n"
    );
    Ok(())
}

#[tokio::test]
async fn cancellation_reaps_command_and_descendant_before_terminal() -> Result<()> {
    // Given a builder and descendant blocked on externally owned sockets.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    fixture.manifest(Some(listener.local_addr()?.to_string()), None)?;
    let mut cli = Cli::spawn("prepare", &fixture)?;
    let first = connection(&listener).await?;
    let second = connection(&listener).await?;
    // When the parent sends the exact cancellation frame.
    cli.cancel(b"{\"v\":1,\"cmd\":\"cancel\"}\n").await?;
    cli.finish("cancelled", 130).await?;
    // Then both process sockets are closed and no output was published.
    closed(first).await?;
    closed(second).await?;
    assert!(!fixture.prepared().exists());
    Ok(())
}

#[tokio::test]
async fn controlled_eof_cancels_a_running_builder() -> Result<()> {
    // Given a running controlled preparation.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    fixture.manifest(Some(listener.local_addr()?.to_string()), None)?;
    let mut cli = Cli::spawn("prepare", &fixture)?;
    let first = connection(&listener).await?;
    let second = connection(&listener).await?;
    // When the controlling pipe closes without a cancel frame.
    drop(cli.child.stdin.take());
    cli.finish("cancelled", 130).await?;
    // Then EOF has the same cleanup and publication semantics.
    closed(first).await?;
    closed(second).await?;
    assert!(!fixture.prepared().exists());
    Ok(())
}

#[tokio::test]
async fn malformed_control_is_failure_and_reaps_the_builder_tree() -> Result<()> {
    // Given a running builder with a live descendant.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    fixture.manifest(Some(listener.local_addr()?.to_string()), None)?;
    let mut cli = Cli::spawn("prepare", &fixture)?;
    let first = connection(&listener).await?;
    let second = connection(&listener).await?;
    // When the protocol version is unsupported.
    cli.cancel(b"{\"v\":2,\"cmd\":\"cancel\"}\n").await?;
    cli.finish("failed", 1).await?;
    // Then failure does not leave a running builder or stale prepared file.
    closed(first).await?;
    closed(second).await?;
    assert!(!fixture.prepared().exists());
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn sigint_cancels_and_reaps_the_running_builder_tree() -> Result<()> {
    // Given a running builder and descendant with observable lifetimes.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    fixture.manifest(Some(listener.local_addr()?.to_string()), None)?;
    let cli = Cli::spawn("prepare", &fixture)?;
    let first = connection(&listener).await?;
    let second = connection(&listener).await?;
    // When the actual OS interrupt signal reaches the CLI.
    let signal = Command::new("kill")
        .args(["-INT", &cli.child.id().context("CLI PID")?.to_string()])
        .status()?;
    ensure!(signal.success(), "sending SIGINT");
    cli.finish("cancelled", 130).await?;
    // Then signal cancellation has the same tree cleanup guarantee.
    closed(first).await?;
    closed(second).await?;
    assert!(!fixture.prepared().exists());
    Ok(())
}

#[test]
fn failed_command_cannot_publish_a_previous_output() -> Result<()> {
    // Given a previous build and a builder that now fails after starting.
    let fixture = Fixture::new()?;
    fixture.manifest(None, None)?;
    fixture.prepare()?;
    std::fs::remove_file(fixture.prepared())?;
    fixture.builds(None, &["--fail", "23"])?;
    // When the command exits nonzero.
    let output = reiny()
        .arg("prepare")
        .arg(fixture.root.path())
        .arg("--out")
        .arg(fixture.prepared())
        .args(["--events", "jsonl"])
        .output()?;
    // Then preparation fails instead of freezing the stale target.
    assert_eq!(output.status.code(), Some(1));
    protocol(&output.stdout, "failed")?;
    assert!(!fixture.prepared().exists());
    Ok(())
}

#[test]
fn tampered_prepared_apply_fails_without_repair_or_owner_start() -> Result<()> {
    // Given a valid prepared envelope whose immutable executable is then altered.
    let fixture = Fixture::new()?;
    fixture.manifest(None, None)?;
    fixture.prepare()?;
    let prepared = PreparedDeployment::load_file(&fixture.prepared())?;
    std::fs::write(&prepared.nodes[0].executable, b"tampered")?;
    // When apply consumes the public file.
    let output = reiny()
        .args(["apply", "--prepared"])
        .arg(fixture.prepared())
        .args(["--events", "jsonl", "--detach"])
        .output()?;
    // Then integrity failure is terminal and neither compilation nor owner startup occurs.
    assert_eq!(output.status.code(), Some(1));
    protocol(&output.stdout, "failed")?;
    assert_eq!(
        std::fs::read_to_string(fixture.root.path().join("invocations"))?,
        "build\n"
    );
    assert!(!fixture.root.path().join(".reiny/control.json").exists());
    Ok(())
}

#[test]
fn resolution_failure_and_existing_output_have_one_terminal() -> Result<()> {
    // Given an invalid deployment and an unrelated existing output.
    let root = tempfile::tempdir()?;
    let out = root.path().join("prepared.json");
    std::fs::write(&out, "preserve")?;
    // When either resolution or output validation fails.
    for output in [&out, &root.path().join("new.json")] {
        let result = reiny()
            .arg("prepare")
            .arg(root.path())
            .arg("--out")
            .arg(output)
            .args(["--events", "jsonl"])
            .output()?;
        // Then framing remains complete and the preexisting output is untouched.
        assert_eq!(result.status.code(), Some(1));
        let events = protocol(&result.stdout, "failed")?;
        assert_eq!(events[0]["event"], "started");
    }
    assert_eq!(std::fs::read_to_string(out)?, "preserve");
    Ok(())
}

fn fabric() -> Result<zenoh::Session> {
    let mut config = zenoh::Config::default();
    config
        .insert_json5("listen/endpoints", r#"["tcp/127.0.0.1:0"]"#)
        .map_err(anyhow::Error::msg)?;
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .map_err(anyhow::Error::msg)?;
    zenoh::open(config).wait().map_err(anyhow::Error::msg)
}

fn endpoint(session: &zenoh::Session) -> Result<String> {
    session
        .info()
        .locators()
        .wait()
        .first()
        .map(ToString::to_string)
        .context("Zenoh listener")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn prepared_apply_reaches_ready_without_builders_and_eof_reaps_owner() -> Result<()> {
    // Given immutable bytes and a separately controlled readiness declaration.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    fixture.manifest(
        None,
        Some((&listener.local_addr()?.to_string(), &endpoint(&session)?)),
    )?;
    fixture.prepare()?;
    std::fs::remove_file(&fixture.builder)?;
    for source in ["src/main.rs", "build.rs"] {
        std::fs::remove_file(fixture.root.path().join(source))?;
    }
    let mut cli = Cli::spawn("apply", &fixture)?;
    let app = connection(&listener).await?;
    let ready = session
        .liveliness()
        .declare_token(fixture.ready_key())
        .wait()
        .map_err(anyhow::Error::msg)?;
    cli.event("ready").await?;
    // When the controlling parent closes stdin after readiness.
    drop(cli.child.stdin.take());
    cli.finish("cancelled", 130).await?;
    // Then no rebuild occurred and both app and owner are gone.
    closed(app).await?;
    drop(ready);
    assert!(!fixture.root.path().join(".reiny/control.json").exists());
    assert_eq!(
        std::fs::read_to_string(fixture.root.path().join("invocations"))?,
        "build\n"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn external_stop_completes_foreground_apply_without_owner_disappearance_failure() -> Result<()>
{
    // Given a ready foreground deployment and a separate authenticated client.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    fixture.manifest(
        None,
        Some((&listener.local_addr()?.to_string(), &endpoint(&session)?)),
    )?;
    fixture.prepare()?;
    let ready = session
        .liveliness()
        .declare_token(fixture.ready_key())
        .wait()
        .map_err(anyhow::Error::msg)?;
    let mut cli = Cli::spawn("apply", &fixture)?;
    let app = connection(&listener).await?;
    cli.event("ready").await?;
    let client = reiny_launch::DeploymentClient::find(fixture.root.path())?.context("owner")?;

    // When another client stops and reaps the deployment.
    client.stop()?;

    // Then the attached CLI observes a clean terminal, not a failed reconnection.
    cli.finish("stopped", 0).await?;
    closed(app).await?;
    drop(ready);
    assert!(!fixture.root.path().join(".reiny/control.json").exists());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn cancellation_during_readiness_stops_the_published_owner() -> Result<()> {
    // Given a published owner whose app has not declared readiness.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    fixture.manifest(
        None,
        Some((&listener.local_addr()?.to_string(), &endpoint(&session)?)),
    )?;
    fixture.prepare()?;
    let mut cli = Cli::spawn("apply", &fixture)?;
    let app = connection(&listener).await?;
    cli.event("owner_listening").await?;
    // When cancellation arrives while wait_ready is blocked.
    cli.cancel(b"{\"v\":1,\"cmd\":\"cancel\"}\n").await?;
    let events = cli.finish("cancelled", 130).await?;
    // Then no late Ready appears and cleanup precedes the terminal event.
    assert!(!events.iter().any(|event| event["event"] == "ready"));
    closed(app).await?;
    assert!(!fixture.root.path().join(".reiny/control.json").exists());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn cancellation_at_apply_start_cannot_leave_a_detached_owner() -> Result<()> {
    // Given a frozen deployment before bootstrap has been accepted.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    fixture.manifest(
        None,
        Some((&listener.local_addr()?.to_string(), &endpoint(&session)?)),
    )?;
    fixture.prepare()?;
    let mut cli = Cli::spawn("apply", &fixture)?;
    cli.event("apply_started").await?;
    // When cancellation races with owner creation and rendezvous.
    cli.cancel(b"{\"v\":1,\"cmd\":\"cancel\"}\n").await?;
    let events = cli.finish("cancelled", 130).await?;
    // Then no ready event or authenticated live owner survives the terminal.
    assert!(!events.iter().any(|event| event["event"] == "ready"));
    assert!(reiny_launch::DeploymentClient::find(fixture.root.path())?.is_none());
    let prepared_dir = fixture.root.path().join(".reiny/prepared");
    assert!(!prepared_dir.exists() || std::fs::read_dir(prepared_dir)?.next().is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn malformed_apply_control_stops_a_ready_deployment() -> Result<()> {
    // Given a ready deployment owned by the foreground CLI.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    fixture.manifest(
        None,
        Some((&listener.local_addr()?.to_string(), &endpoint(&session)?)),
    )?;
    fixture.prepare()?;
    let mut cli = Cli::spawn("apply", &fixture)?;
    let app = connection(&listener).await?;
    let ready = session
        .liveliness()
        .declare_token(fixture.ready_key())
        .wait()
        .map_err(anyhow::Error::msg)?;
    cli.event("ready").await?;
    // When a control message contains an unknown field.
    cli.cancel(b"{\"v\":1,\"cmd\":\"cancel\",\"extra\":true}\n")
        .await?;
    cli.finish("failed", 1).await?;
    // Then the protocol failure still performs complete owned cleanup.
    closed(app).await?;
    drop(ready);
    assert!(!fixture.root.path().join(".reiny/control.json").exists());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn detached_prepared_apply_survives_rejected_controlled_adoption() -> Result<()> {
    // Given a prepared deployment whose owner is explicitly detached.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    fixture.manifest(
        None,
        Some((&listener.local_addr()?.to_string(), &endpoint(&session)?)),
    )?;
    fixture.prepare()?;
    let ready = session
        .liveliness()
        .declare_token(fixture.ready_key())
        .wait()
        .map_err(anyhow::Error::msg)?;
    let detached = Cli::spawn("apply-detached", &fixture)?;
    let app = connection(&listener).await?;
    detached.finish("stopped", 0).await?;
    let client =
        reiny_launch::DeploymentClient::find(fixture.root.path())?.context("detached owner")?;
    // When another controlled request tries to adopt that independently owned deployment.
    let rejected = Cli::spawn("apply", &fixture)?.finish("failed", 1).await;
    let still_alive = client.status();
    let stopped = client.stop();
    // Then rejection leaves the owner untouched; only its authenticated stop ends it.
    rejected?;
    assert!(still_alive?.owner_alive);
    stopped?;
    closed(app).await?;
    drop(ready);
    assert_eq!(
        std::fs::read_to_string(fixture.root.path().join("invocations"))?,
        "build\n"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn forced_apply_death_revokes_the_authenticated_parent_lease() -> Result<()> {
    // Given a foreground owner and a registered stop subscription.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    fixture.manifest(
        None,
        Some((&listener.local_addr()?.to_string(), &endpoint(&session)?)),
    )?;
    fixture.prepare()?;
    let mut cli = Cli::spawn("apply", &fixture)?;
    let app = connection(&listener).await?;
    let ready = session
        .liveliness()
        .declare_token(fixture.ready_key())
        .wait()
        .map_err(anyhow::Error::msg)?;
    cli.event("ready").await?;
    let client = reiny_launch::DeploymentClient::find(fixture.root.path())?.context("owner")?;
    let stopped = client.watch_stopped()?;
    // When the foreground CLI is forcibly terminated, without a control frame.
    cli.child.kill().await?;
    // Then Unix lease EOF or the Windows owning job cleans the app.
    closed(app).await?;
    let waiting = tokio::task::spawn_blocking(move || stopped.wait());
    let status = tokio::time::timeout(DEADLINE, waiting).await??;
    #[cfg(unix)]
    assert_eq!(status?.phase, reiny_launch::DeploymentPhase::Stopped);
    #[cfg(windows)]
    if let Ok(status) = status {
        assert_eq!(status.phase, reiny_launch::DeploymentPhase::Stopped);
    }
    drop(ready);
    Ok(())
}

#[test]
fn cargo_prepare_reports_real_artifacts_and_reuses_its_cache() -> Result<()> {
    // Given a tiny Cargo package and an explicit persistent cache.
    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join("src"))?;
    std::fs::write(
        root.path().join("Cargo.toml"),
        "[workspace]\n[package]\nname='cli-cargo'\nversion='0.0.0'\nedition='2024'\n",
    )?;
    std::fs::write(
        root.path().join("src/main.rs"),
        "fn main() { println!(\"compiled\"); }\n",
    )?;
    std::fs::write(
        root.path().join("main.yaml"),
        "version: 5\nimpl: {bin: cli-cargo}\n",
    )?;
    std::fs::write(
        root.path().join("deployment.yaml"),
        "version: 5\ndeployment: cli\nengine: zenoh\nproviders: {process: {cargo: {profile: dev}}}\n\
         modules: {app: {source: .}}\n",
    )?;
    lock(root.path())?;
    let cache = root.path().join("cache");
    // When the same declaration is prepared twice into distinct public files.
    let mut compiled = BTreeMap::new();
    for index in 0..2 {
        let out = root.path().join(format!("prepared-{index}.json"));
        let result = reiny()
            .arg("prepare")
            .arg(root.path())
            .arg("--out")
            .arg(&out)
            .arg("--build-cache")
            .arg(&cache)
            .args(["--events", "jsonl", "--jobs", "2"])
            .output()?;
        ensure!(
            result.status.success(),
            "Cargo prepare: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        compiled.insert(index, protocol(&result.stdout, "success")?);
        PreparedDeployment::load_file(&out)?;
    }
    // Then Cargo's actual artifact freshness changes, not an invented cache hit.
    assert!(
        compiled[&0]
            .iter()
            .any(|event| event["event"] == "compiled" && event["fresh"] == false)
    );
    assert!(
        compiled[&1]
            .iter()
            .any(|event| event["event"] == "compiled" && event["fresh"] == true)
    );
    Ok(())
}

#[test]
fn prepared_apply_rejects_build_flags_and_invalid_control_modes() -> Result<()> {
    // Given the mutually exclusive prepared/source and detached/controlled modes.
    // When callers combine incompatible flags.
    for args in [
        vec!["apply", "--prepared", "p.json", "source"],
        vec!["apply", "--prepared", "p.json", "--release"],
        vec!["apply", "--prepared", "p.json", "--jobs", "2"],
        vec!["apply", "--prepared", "p.json", "--bin-dir", "bin"],
        vec![
            "apply",
            "--prepared",
            "p.json",
            "--detach",
            "--control-stdin",
        ],
        vec!["prepare", ".", "--out", "p.json", "--jobs", "0"],
    ] {
        let output = reiny().args(args).output()?;
        // Then clap rejects usage before any build or owner startup.
        assert_eq!(output.status.code(), Some(2));
        assert_eq!(output.stdout, Vec::<u8>::new());
    }
    Ok(())
}

async fn stop(fixture: &Fixture) -> Result<std::process::Output> {
    Ok(tokio::process::Command::from(reiny())
        .arg("stop")
        .arg(fixture.root.path())
        .output()
        .await?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_stop_while_an_apply_builds_keeps_the_deployment_stopped() -> Result<()> {
    // Given a running deployment and a repeated apply that is still building.
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let gate = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    let runtime = (listener.local_addr()?.to_string(), endpoint(&session)?);
    let runtime = Some((runtime.0.as_str(), runtime.1.as_str()));
    let ready = session
        .liveliness()
        .declare_token(fixture.ready_key())
        .wait()
        .map_err(anyhow::Error::msg)?;
    fixture.manifest(None, runtime)?;
    let first = Cli::spawn("apply-source", &fixture)?;
    let app = connection(&listener).await?;
    first.finish("stopped", 0).await?;
    fixture.manifest(Some(gate.local_addr()?.to_string()), runtime)?;
    let second = Cli::spawn("apply-source", &fixture)?;
    let builder = connection(&gate).await?;
    let descendant = connection(&gate).await?;

    // When the deployment is stopped.
    let output = stop(&fixture).await?;
    ensure!(output.status.success(), "stop: {output:?}");

    // Then the apply is cancelled with its builder, and starts nothing.
    let events = second.finish("cancelled", 130).await?;
    let error = events.last().context("terminal")?["error"].to_string();
    ensure!(error.contains("was stopped"), "{error}");
    closed(builder).await?;
    closed(descendant).await?;
    closed(app).await?;
    drop(ready);
    assert!(reiny_launch::DeploymentClient::find(fixture.root.path())?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_stop_while_a_first_apply_builds_starts_nothing() -> Result<()> {
    let fixture = Fixture::new()?;
    let gate = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    fixture.manifest(Some(gate.local_addr()?.to_string()), None)?;
    let apply = Cli::spawn("apply-source", &fixture)?;
    let builder = connection(&gate).await?;
    let descendant = connection(&gate).await?;

    // There is no owner to stop yet, which `stop` still reports.
    let output = stop(&fixture).await?;
    ensure!(!output.status.success(), "stop: {output:?}");

    let events = apply.finish("cancelled", 130).await?;
    let error = events.last().context("terminal")?["error"].to_string();
    ensure!(error.contains("was stopped"), "{error}");
    closed(builder).await?;
    closed(descendant).await?;
    assert!(!fixture.root.path().join(".reiny/control.json").exists());
    Ok(())
}

/// How a running deployment ends while a repeated apply is being built.
#[cfg(unix)]
#[derive(Clone, Copy)]
enum Ends {
    OwnerTerminated,
    OwnerKilled,
    Suspended,
    TaskCompleted,
}

/// Set one `run` field of the manifest that `Fixture::manifest` wrote.
#[cfg(unix)]
fn set_run(fixture: &Fixture, field: &str, value: &str) -> Result<()> {
    let path = fixture.root.path().join("deployment.yaml");
    let mut root: Value = serde_yaml::from_str(&std::fs::read_to_string(&path)?)?;
    root["modules"]["app"][field] = value.into();
    std::fs::write(path, serde_yaml::to_string(&root)?)?;
    Ok(())
}

#[cfg(unix)]
fn kill(signal: &str, pid: u32) -> Result<()> {
    ensure!(
        Command::new("kill")
            .args([signal, &pid.to_string()])
            .status()?
            .success()
    );
    Ok(())
}

#[cfg(unix)]
async fn wait_for(what: &str, mut done: impl FnMut() -> Result<bool>) -> Result<()> {
    let deadline = std::time::Instant::now() + DEADLINE;
    while !done()? {
        ensure!(std::time::Instant::now() < deadline, "waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

/// Let a gated builder and its child go on.
#[cfg(unix)]
async fn release(sockets: &mut [BufReader<tokio::net::TcpStream>]) -> Result<()> {
    for socket in sockets {
        socket.get_mut().write_all(b"g").await?;
    }
    Ok(())
}

#[cfg(unix)]
async fn apply_overtaken_by(ends: Ends) -> Result<()> {
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let gate = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    let runtime = (listener.local_addr()?.to_string(), endpoint(&session)?);
    let runtime = Some((runtime.0.as_str(), runtime.1.as_str()));
    let _ready = session
        .liveliness()
        .declare_token(fixture.ready_key())
        .wait()
        .map_err(anyhow::Error::msg)?;
    let describe = |gate: Option<String>| -> Result<()> {
        fixture.manifest(gate, runtime)?;
        match ends {
            Ends::OwnerTerminated | Ends::OwnerKilled => Ok(()),
            Ends::Suspended => set_run(&fixture, "on_failure", "suspend_deployment"),
            Ends::TaskCompleted => set_run(&fixture, "kind", "task"),
        }
    };
    describe(None)?;
    let first = Cli::spawn("apply-source", &fixture)?;
    let app = connection(&listener).await?;
    first.finish("stopped", 0).await?;
    describe(Some(gate.local_addr()?.to_string()))?;
    let second = Cli::spawn("apply-source", &fixture)?;
    let mut building = [connection(&gate).await?, connection(&gate).await?];
    let client = reiny_launch::DeploymentClient::find(fixture.root.path())?.context("owner")?;
    let status = client.status()?;
    let finished = || -> Result<Option<reiny_launch::DeploymentPhase>> {
        Ok(reiny_launch::last_status(fixture.root.path())?.map(|status| status.phase))
    };
    match ends {
        Ends::OwnerTerminated => {
            kill("-TERM", status.owner_pid)?;
            closed(app).await?;
            let endpoint = fixture.root.path().join(".reiny/control.json");
            wait_for("the owner to exit", || Ok(!endpoint.exists())).await?;
        }
        Ends::OwnerKilled => {
            kill("-KILL", status.owner_pid)?;
            // The fixture's module has no SDK to notice it, and ends with its socket.
            drop(app);
            wait_for("the owner to be gone", || {
                Ok(reiny_launch::DeploymentClient::find(fixture.root.path())?.is_none())
            })
            .await?;
        }
        Ends::Suspended => {
            let module = status.modules.values().next().context("module")?;
            kill("-KILL", module.pid.context("module PID")?)?;
            wait_for("the suspension", || {
                Ok(finished()? == Some(reiny_launch::DeploymentPhase::Suspended))
            })
            .await?;
        }
        Ends::TaskCompleted => {
            drop(app);
            wait_for("the task to finish", || {
                Ok(finished()? == Some(reiny_launch::DeploymentPhase::Completed))
            })
            .await?;
        }
    }

    release(&mut building).await?;

    if matches!(ends, Ends::TaskCompleted) {
        // A completed task is not run again for an unchanged plan.
        second.finish("stopped", 0).await?;
        client.stop()?;
        return Ok(());
    }
    let events = second.finish("failed", 1).await?;
    let error = events.last().context("terminal")?["error"].to_string();
    ensure!(error.contains("while this apply was preparing"), "{error}");
    ensure!(error.contains("nothing was started"), "{error}");
    if matches!(ends, Ends::Suspended) {
        ensure!(error.contains("suspended"), "{error}");
        ensure!(error.contains("module cli/app:"), "{error}");
        ensure!(
            client.status()?.phase == reiny_launch::DeploymentPhase::Suspended,
            "the refused apply changed the deployment"
        );
    } else {
        assert!(reiny_launch::DeploymentClient::find(fixture.root.path())?.is_none());
    }
    // The next apply works.
    describe(None)?;
    let third = Cli::spawn("apply-source", &fixture)?;
    let app = connection(&listener).await?;
    third.finish("stopped", 0).await?;
    reiny_launch::DeploymentClient::find(fixture.root.path())?
        .context("owner")?
        .stop()?;
    closed(app).await
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn an_apply_starts_nothing_once_the_owner_was_terminated() -> Result<()> {
    apply_overtaken_by(Ends::OwnerTerminated).await
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn an_apply_starts_nothing_once_the_owner_has_crashed() -> Result<()> {
    apply_overtaken_by(Ends::OwnerKilled).await
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn an_apply_starts_nothing_once_the_deployment_was_suspended() -> Result<()> {
    apply_overtaken_by(Ends::Suspended).await
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn an_apply_goes_on_when_the_tasks_ended_normally_meanwhile() -> Result<()> {
    apply_overtaken_by(Ends::TaskCompleted).await
}

/// A pipe is read once: the apply is watched for a stop like any other.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_stop_cancels_an_apply_of_a_prepared_plan_read_from_a_pipe() -> Result<()> {
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    let runtime = (listener.local_addr()?.to_string(), endpoint(&session)?);
    let runtime = Some((runtime.0.as_str(), runtime.1.as_str()));
    let ready = session
        .liveliness()
        .declare_token(fixture.ready_key())
        .wait()
        .map_err(anyhow::Error::msg)?;
    fixture.manifest(None, runtime)?;
    let first = Cli::spawn("apply-source", &fixture)?;
    let app = connection(&listener).await?;
    first.finish("stopped", 0).await?;
    // A changed plan that never becomes ready, so that the apply waits.
    set_run(&fixture, "kind", "task")?;
    ready.undeclare().wait().map_err(anyhow::Error::msg)?;
    fixture.prepare()?;
    let plan = std::fs::read(fixture.prepared())?;
    std::fs::remove_file(fixture.prepared())?;
    ensure!(
        Command::new("mkfifo")
            .arg(fixture.prepared())
            .status()?
            .success()
    );
    let second = Cli::spawn("apply-detached", &fixture)?;
    let pipe = fixture.prepared();
    std::thread::spawn(move || std::fs::write(pipe, plan))
        .join()
        .map_err(|_| anyhow::anyhow!("writing the plan panicked"))??;
    closed(app).await?;
    let replaced = connection(&listener).await?;

    let output = stop(&fixture).await?;

    ensure!(output.status.success(), "stop: {output:?}");
    let events = second.finish("cancelled", 130).await?;
    let error = events.last().context("terminal")?["error"].to_string();
    ensure!(error.contains("was stopped"), "{error}");
    closed(replaced).await
}

/// A foreground apply ends its owner once its tasks are done. That is not a stop, so
/// another apply that is being prepared goes on. `owner` says whether the foreground
/// apply is the one that started the deployment.
#[cfg(unix)]
async fn completed_tasks_cancel_nothing(owner: bool) -> Result<()> {
    let fixture = Fixture::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let gate = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = fabric()?;
    let runtime = (listener.local_addr()?.to_string(), endpoint(&session)?);
    let runtime = Some((runtime.0.as_str(), runtime.1.as_str()));
    let _ready = session
        .liveliness()
        .declare_token(fixture.ready_key())
        .wait()
        .map_err(anyhow::Error::msg)?;
    let describe = |gate: Option<String>| -> Result<()> {
        fixture.manifest(gate, runtime)?;
        set_run(&fixture, "kind", "task")
    };
    describe(None)?;
    let started = Cli::spawn(
        if owner {
            "apply-follow-source"
        } else {
            "apply-source"
        },
        &fixture,
    )?;
    let app = connection(&listener).await?;
    let mut following = if owner {
        started
    } else {
        started.finish("stopped", 0).await?;
        Cli::spawn("apply-follow-source", &fixture)?
    };
    following.event("ready").await?;
    describe(Some(gate.local_addr()?.to_string()))?;
    let preparing = Cli::spawn("apply-source", &fixture)?;
    let mut building = [connection(&gate).await?, connection(&gate).await?];

    drop(app);
    following.finish("stopped", 0).await?;
    release(&mut building).await?;

    preparing.finish("stopped", 0).await?;
    let app = connection(&listener).await?;
    reiny_launch::DeploymentClient::find(fixture.root.path())?
        .context("owner")?
        .stop()?;
    closed(app).await
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn tasks_that_end_a_foreground_apply_cancel_no_other_apply() -> Result<()> {
    completed_tasks_cancel_nothing(true).await
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn tasks_that_end_a_repeated_foreground_apply_cancel_no_other_apply() -> Result<()> {
    completed_tasks_cancel_nothing(false).await
}

/// A port used before can still be dialled by whoever had it.
#[tokio::test]
async fn a_fixture_takes_its_peer_after_a_stranger() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let mut stranger = tokio::net::TcpStream::connect(address).await?;
    stranger
        .write_all(&[0x80, 0x00, 0xff, 0xfe, 0x01, b'\n'])
        .await?;
    let mut peer = tokio::net::TcpStream::connect(address).await?;
    peer.write_all(b"app 1\nagain\n").await?;
    let mut socket = connection(&listener).await?;
    let next = next_line("the peer", &mut socket).await?;
    assert_eq!(next.as_deref(), Some("again"));
    Ok(())
}

#[test]
fn capabilities_name_the_builds_that_exist() -> anyhow::Result<()> {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_reiny"))
        .args(["capabilities", "--json"])
        .output()?;
    anyhow::ensure!(output.status.success(), "{output:?}");
    let capabilities: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(capabilities["build_kinds"], serde_json::json!(["cargo"]));
    Ok(())
}

#[test]
fn capabilities_name_the_version_of_the_file_that_prepare_writes() -> Result<()> {
    let fixture = Fixture::new()?;
    fixture.manifest(None, None)?;
    fixture.prepare()?;
    let file: Value = serde_json::from_slice(&std::fs::read(fixture.prepared())?)?;
    let output = reiny().args(["capabilities", "--json"]).output()?;
    ensure!(output.status.success(), "{output:?}");
    let capabilities: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(capabilities["prepared_file"], file["version"]);
    Ok(())
}

#[test]
fn a_refused_prepared_file_is_named() -> Result<()> {
    let fixture = Fixture::new()?;
    fixture.manifest(None, None)?;
    fixture.prepare()?;
    let prepared = fixture.prepared();
    let mut old: Value = serde_json::from_slice(&std::fs::read(&prepared)?)?;
    old["version"] = 1.into();
    std::fs::write(&prepared, serde_json::to_vec(&old)?)?;

    let output = reiny()
        .args(["apply", "--detach", "--prepared"])
        .arg(&prepared)
        .output()?;

    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let expected = format!(
        "loading the prepared file {}: prepared file is version 1, prepared from a version 3 or \
         4 deployment, which this release does not read; see {}",
        prepared.display(),
        reiny_launch::MIGRATION
    );
    let stderr = String::from_utf8(output.stderr)?;
    assert!(stderr.lines().any(|line| line == expected), "{stderr}");
    Ok(())
}

#[test]
fn a_prepared_file_that_cannot_be_read_is_named_once() -> Result<()> {
    let fixture = Fixture::new()?;
    let missing = fixture.prepared().with_file_name("missing.json");

    let output = reiny()
        .args(["apply", "--detach", "--prepared"])
        .arg(&missing)
        .output()?;

    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let Err(cause) = std::fs::read(&missing) else {
        anyhow::bail!("{} is there", missing.display());
    };
    let expected = format!("reading prepared file {}: {cause}", missing.display());
    let stderr = String::from_utf8(output.stderr)?;
    assert!(stderr.lines().any(|line| line == expected), "{stderr}");
    Ok(())
}
