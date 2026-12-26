//! An output that is there and takes nothing: a full pipe that nobody reads. It must not keep a
//! signal from working, nor a command that only reports from ending.

use std::io::PipeReader;
use std::os::unix::process::ExitStatusExt as _;
use std::process::{Command, ExitStatus, Stdio};

use super::closed_output::Sink;
use super::full_pipe::full_pipe;
use super::*;

/// How long a command has to end in.
const SOON: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Stuck {
    Out,
    Err,
    Both,
}

/// `command` with the outputs that `stuck` names going nowhere, and the readers to hold.
fn stick(mut command: Command, stuck: Stuck) -> Result<(Running, Vec<PipeReader>)> {
    command.stdout(Stdio::null()).stderr(Stdio::null());
    let mut readers = Vec::new();
    if stuck != Stuck::Err {
        let (reader, writer) = full_pipe()?;
        command.stdout(writer);
        readers.push(reader);
    }
    if stuck != Stuck::Out {
        let (reader, writer) = full_pipe()?;
        command.stderr(writer);
        readers.push(reader);
    }
    Ok((Running(command.spawn()?), readers))
}

fn ended(child: &mut Running, what: &str) -> Result<ExitStatus> {
    let began = Instant::now();
    loop {
        if let Some(status) = child.0.try_wait()? {
            return Ok(status);
        }
        ensure!(began.elapsed() < SOON, "{what} has not ended");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn signal(child: &Running, name: &str) -> Result<()> {
    let sent = Command::new("kill")
        .args([name, &child.0.id().to_string()])
        .status()?;
    ensure!(sent.success(), "kill {name}");
    Ok(())
}

/// A foreground `run` becomes ready although nobody reads it, and a signal ends it.
fn a_run_answers_a_signal(joined: bool, stuck: Stuck, events: bool, name: &str) -> Result<()> {
    let case = format!("run joined={joined} {stuck:?} events={events} {name}");
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    if joined {
        let apply = deployment.command(&["apply", "--detach", "--ready-timeout", READY]);
        let applied = Sink::Gone.code(apply)?;
        ensure!(applied == Some(0), "{case}: apply {applied:?}");
    }
    let mut arguments = vec!["run", "--ready-timeout", READY];
    if events {
        arguments.extend(["--events", "jsonl"]);
    }
    let (mut run, _readers) = stick(deployment.command(&arguments), stuck)?;
    // An event stream is waited for, so the deployment goes only as far as its first events.
    if events {
        std::thread::sleep(Duration::from_secs(3));
    } else {
        wait_until(&format!("{case}: the deployment"), || {
            Ok(deployment
                .status()
                .is_ok_and(|status| status.phase == DeploymentPhase::Ready))
        })?;
        std::thread::sleep(Duration::from_secs(1));
    }
    ensure!(run.0.try_wait()?.is_none(), "{case}: ended by itself");
    signal(&run, name)?;
    ended(&mut run, &case)?;
    // A first run takes its deployment with it; a joined one leaves it.
    wait_until(&format!("{case}: the end"), || {
        let ready = deployment
            .status()
            .is_ok_and(|status| status.phase == DeploymentPhase::Ready);
        Ok(ready == joined)
    })
}

#[test]
fn a_first_run_that_is_not_read_answers_ctrl_c_and_a_termination() -> Result<()> {
    for stuck in [Stuck::Out, Stuck::Err, Stuck::Both] {
        a_run_answers_a_signal(false, stuck, false, "-INT")?;
    }
    a_run_answers_a_signal(false, Stuck::Both, false, "-TERM")
}

#[test]
fn a_joined_run_that_is_not_read_answers_ctrl_c_and_a_termination() -> Result<()> {
    for name in ["-INT", "-TERM"] {
        a_run_answers_a_signal(true, Stuck::Both, false, name)?;
    }
    Ok(())
}

#[test]
fn an_event_stream_that_is_not_read_answers_ctrl_c_and_a_termination() -> Result<()> {
    for name in ["-INT", "-TERM"] {
        a_run_answers_a_signal(false, Stuck::Out, true, name)?;
    }
    Ok(())
}

#[test]
fn apply_and_stop_end_although_nobody_reads_them() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let apply = deployment.command(&["apply", "--detach", "--ready-timeout", READY]);
    let (mut apply, _readers) = stick(apply, Stuck::Both)?;
    assert_eq!(ended(&mut apply, "apply --detach")?.code(), Some(0));
    let pid = deployment.pid(&deployment.status()?, "healthy")?;
    let (mut stop, _readers) = stick(deployment.command(&["stop"]), Stuck::Both)?;
    assert_eq!(ended(&mut stop, "stop")?.code(), Some(0));
    wait_gone(pid)
}

/// A result waits for its reader, as long as no signal comes.
#[test]
fn a_status_that_is_not_read_waits_and_a_signal_ends_it() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let apply = deployment.command(&["apply", "--detach", "--ready-timeout", READY]);
    ensure!(Sink::Gone.code(apply)? == Some(0), "apply");
    for name in ["-INT", "-TERM"] {
        let (mut status, _readers) = stick(deployment.command(&["status"]), Stuck::Out)?;
        std::thread::sleep(Duration::from_secs(1));
        assert!(status.0.try_wait()?.is_none(), "status did not wait");
        signal(&status, name)?;
        ended(&mut status, name)?;
    }
    Ok(())
}

/// Both streams into one pipe that is read: nothing is lost and the order stays.
#[test]
fn what_is_read_comes_whole_and_in_order() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let (mut reader, writer) = std::io::pipe()?;
    let mut apply = deployment.command(&["apply", "--detach", "--ready-timeout", READY]);
    apply.stdout(writer.try_clone()?).stderr(writer);
    let mut child = Running(apply.spawn()?);
    drop(apply);
    let mut said = String::new();
    std::io::Read::read_to_string(&mut reader, &mut said)?;
    assert_eq!(ended(&mut child, "apply")?.code(), Some(0), "{said}");
    let log = said.find("preparation log:").context("no log line")?;
    let record = said.find("\n{\n").context("no record")?;
    assert!(log < record, "{said}");
    assert!(said.ends_with("}\n"), "cut: {said}");
    Ok(())
}

/// With `--json` the record is the result of `stop`: it waits for its reader, comes whole, and
/// one that cannot be written is a failure, after the deployment has stopped all the same.
#[test]
fn the_record_of_stop_json_is_a_result() -> Result<()> {
    use std::io::Read as _;

    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let apply = ["apply", "--detach", "--ready-timeout", READY];
    ensure!(
        Sink::Gone.code(deployment.command(&apply))? == Some(0),
        "apply"
    );

    let (mut reader, writer) = full_pipe()?;
    let mut stop = deployment.command(&["stop", "--json"]);
    stop.stdout(writer).stderr(Stdio::null());
    let mut child = Running(stop.spawn()?);
    drop(stop);
    // Longer than the stop itself takes and than lines are waited for as a command ends.
    std::thread::sleep(Duration::from_secs(8));
    ensure!(child.0.try_wait()?.is_none(), "ended without its reader");
    let mut said = String::new();
    reader.read_to_string(&mut said)?;
    assert_eq!(ended(&mut child, "stop --json")?.code(), Some(0));
    let record: serde_json::Value = serde_json::from_str(said.trim_start_matches('x'))?;
    assert_eq!(record["phase"], "stopped", "{record}");

    ensure!(
        Sink::Gone.code(deployment.command(&apply))? == Some(0),
        "apply again"
    );
    let pid = deployment.pid(&deployment.status()?, "healthy")?;
    let mut stop = deployment.command(&["stop", "--json"]);
    stop.stdout(std::fs::File::options().write(true).open("/dev/full")?);
    assert_eq!(stop.stderr(Stdio::null()).status()?.code(), Some(1));
    wait_gone(pid)
}

const TERMINATIONS: [(&str, i32); 2] = [("-TERM", 15), ("-HUP", 1)];

/// The command ends by the signal it got, which only tells something together with its cleanup.
fn ends_by(child: &mut Running, number: i32, what: &str) -> Result<()> {
    let status = ended(child, what)?;
    ensure!(status.signal() == Some(number), "{what}: {status}");
    Ok(())
}

#[test]
fn a_termination_during_a_start_that_is_not_read_stops_what_it_started() -> Result<()> {
    for command in [&["apply", "--detach"][..], &["run"]] {
        for stuck in [Stuck::Out, Stuck::Err, Stuck::Both] {
            for (name, number) in TERMINATIONS {
                let case = format!("{command:?} {stuck:?} {name}");
                let mut deployment = Deployment::new()?;
                deployment.describe(&[("silent", Behaviour::Silent)])?;
                let mut arguments = command.to_vec();
                arguments.extend(["--ready-timeout", READY]);
                let (mut start, _readers) = stick(deployment.command(&arguments), stuck)?;
                wait_until(&case, || Ok(deployment.written_pid("silent").is_ok()))?;
                let silent = deployment.written_pid("silent")?;
                signal(&start, name)?;
                ends_by(&mut start, number, &case)?;
                ensure!(deployment.client()?.is_none(), "{case}: the owner stays");
                wait_gone(silent).context(case)?;
            }
        }
    }
    Ok(())
}

/// The event stream is waited for, so a start that nobody reads stands before its first module.
#[test]
fn a_termination_ends_a_start_whose_events_are_not_read() -> Result<()> {
    for (name, number) in TERMINATIONS {
        let mut deployment = Deployment::new()?;
        deployment.describe(&[("silent", Behaviour::Silent)])?;
        let arguments = [
            "apply",
            "--detach",
            "--events",
            "jsonl",
            "--ready-timeout",
            READY,
        ];
        let (mut apply, _readers) = stick(deployment.command(&arguments), Stuck::Out)?;
        std::thread::sleep(Duration::from_secs(3));
        ensure!(apply.0.try_wait()?.is_none(), "{name}: ended by itself");
        signal(&apply, name)?;
        ends_by(&mut apply, number, name)?;
        ensure!(deployment.client()?.is_none(), "{name}: the owner stays");
    }
    Ok(())
}

/// As with Ctrl+C, what a replacing `apply` has handed over goes on without it.
#[test]
fn a_termination_of_a_replacing_apply_that_is_not_read_leaves_the_deployment() -> Result<()> {
    for command in [&["apply", "--detach"][..], &["apply"]] {
        for (name, number) in TERMINATIONS {
            let case = format!("{command:?} {name}");
            let mut deployment = Deployment::new()?;
            let healthy = deployment.start_healthy()?;
            deployment.describe(&[
                ("healthy", Behaviour::Healthy),
                ("silent", Behaviour::Silent),
            ])?;
            let mut arguments = command.to_vec();
            arguments.extend(["--ready-timeout", READY]);
            let (mut apply, _readers) = stick(deployment.command(&arguments), Stuck::Both)?;
            let silent = wait_started(&deployment, "silent")?;
            signal(&apply, name)?;
            ends_by(&mut apply, number, &case)?;
            ensure!(
                alive(healthy)? && alive(silent)?,
                "{case}: a module is gone"
            );
            deployment.stop_leaves_nothing(healthy)?;
        }
    }
    Ok(())
}

/// The first signal decides, whether the second comes while its wait for the output is still
/// running or during the cleanup after it.
#[test]
fn a_second_signal_to_a_start_that_is_not_read_changes_nothing() -> Result<()> {
    for (first, number, second) in [
        ("-TERM", 15, "-INT"),
        ("-HUP", 1, "-TERM"),
        ("-TERM", 15, "-TERM"),
    ] {
        for after in [100, 900] {
            let case = format!("{first}, {second} after {after} ms");
            let mut deployment = Deployment::new()?;
            deployment.describe(&[("silent", Behaviour::Silent)])?;
            let run = deployment.command(&["run", "--ready-timeout", READY]);
            let (mut run, _readers) = stick(run, Stuck::Both)?;
            wait_until(&case, || Ok(deployment.written_pid("silent").is_ok()))?;
            let silent = deployment.written_pid("silent")?;
            signal(&run, first)?;
            std::thread::sleep(Duration::from_millis(after));
            ensure!(
                run.0.try_wait()?.is_none(),
                "{case}: ended before the second"
            );
            signal(&run, second)?;
            ends_by(&mut run, number, &case)?;
            ensure!(deployment.client()?.is_none(), "{case}: the owner stays");
            wait_gone(silent).context(case)?;
        }
    }
    Ok(())
}

/// A prepared file may be a pipe whose writer has nothing to give yet.
#[test]
fn a_signal_ends_an_apply_that_waits_for_its_prepared_file() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let fifo = directory.path().join("prepared.json");
    ensure!(
        Command::new("mkfifo").arg(&fifo).status()?.success(),
        "mkfifo"
    );
    for (name, number) in TERMINATIONS {
        let mut apply = Command::new(BIN);
        apply.args(["apply", "--prepared"]).arg(&fifo);
        apply.stdout(Stdio::null()).stderr(Stdio::null());
        let mut apply = Running(apply.spawn()?);
        // Opens once `apply` reads the plan, and gives it nothing.
        let _plan = std::fs::OpenOptions::new().write(true).open(&fifo)?;
        signal(&apply, name)?;
        ends_by(&mut apply, number, name)?;
    }
    let mut apply = Command::new(BIN);
    apply.args(["apply", "--prepared"]).arg(&fifo);
    apply.stdout(Stdio::null()).stderr(Stdio::null());
    let mut apply = Running(apply.spawn()?);
    std::thread::sleep(Duration::from_secs(1));
    signal(&apply, "-INT")?;
    let status = ended(&mut apply, "-INT")?;
    ensure!(status.code() == Some(130), "-INT: {status}");
    Ok(())
}

/// Where the two outputs are two places, the one that nobody reads does not hold the other.
#[test]
fn a_standard_output_that_is_not_read_leaves_standard_error() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let apply = deployment.command(&["apply", "--detach", "--ready-timeout", READY]);
    ensure!(Sink::Gone.code(apply)? == Some(0), "apply");
    let (_reader, writer) = full_pipe()?;
    let mut run = deployment.command(&["run", "--ready-timeout", READY]);
    run.stdout(writer).stderr(Stdio::piped());
    let mut run = Running(run.spawn()?);
    // Nothing tells that it follows: its record is what is not read.
    std::thread::sleep(Duration::from_secs(3));
    signal(&run, "-INT")?;
    ended(&mut run, "run")?;
    let mut said = String::new();
    let mut errors = run.0.stderr.take().context("stderr")?;
    std::io::Read::read_to_string(&mut errors, &mut said)?;
    assert!(said.contains("did not stop the deployment"), "{said}");
    Ok(())
}

/// `prepare` and a controlled `apply` are cancelled as `apply` is: their wait for the reader
/// of their events ends too.
#[test]
fn a_cancel_ends_prepare_and_a_controlled_apply_whose_events_are_not_read() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("silent", Behaviour::Silent)])?;
    let out = deployment.root.path().join("prepared.json");
    let mut prepare = Command::new(BIN);
    prepare
        .arg("prepare")
        .arg(deployment.root.path())
        .arg("--out")
        .arg(&out);
    prepare.args(["--events", "jsonl"]);
    let (mut prepare, _readers) = stick(prepare, Stuck::Out)?;
    // Nothing tells how far it is: its first event is what is not read.
    std::thread::sleep(Duration::from_secs(3));
    ensure!(prepare.0.try_wait()?.is_none(), "prepare ended by itself");
    signal(&prepare, "-INT")?;
    ended(&mut prepare, "prepare")?;

    let (_reader, writer) = full_pipe()?;
    let mut apply = deployment.command(&["apply", "--control-stdin", "--events", "jsonl"]);
    apply
        .stdin(Stdio::piped())
        .stdout(writer)
        .stderr(Stdio::null());
    let mut apply = Running(apply.spawn()?);
    std::thread::sleep(Duration::from_secs(3));
    ensure!(apply.0.try_wait()?.is_none(), "apply ended by itself");
    let mut controls = apply.0.stdin.take().context("stdin")?;
    std::io::Write::write_all(&mut controls, b"{\"v\":1,\"cmd\":\"cancel\"}\n")?;
    ended(&mut apply, "apply --control-stdin")?;
    Ok(())
}
