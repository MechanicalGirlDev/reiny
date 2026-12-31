//! Owner-boundary fault peers. Real SDK traffic lives in the CLI placement test.

#[path = "../../reiny/src/test_accepting.rs"]
mod accepting;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

#[path = "hosted_owner/peer.rs"]
mod peer;
#[path = "hosted_owner/support.rs"]
mod support;
#[path = "hosted_owner/verification.rs"]
mod verification;

#[derive(Clone, Copy, Deserialize, Serialize, Debug)]
#[serde(rename_all = "snake_case")]
enum Fault {
    /// A connection that sends something else reaches the owner before the host does.
    BinaryStranger,
    /// One that says nothing.
    SilentStranger,
    /// Five: binary, silent, and one that authenticates without knowing the nonce.
    Strangers,
    Nonce,
    Digest,
    Generation,
    Sequence,
    Compatibility,
    DuplicateJson,
    NestedDuplicateJson,
    Oversize,
    UnknownField,
    FirstStatus,
    ReportIdentity,
    GraphSchema,
    DuplicateReport,
    PrepareEof,
    Commit,
    UnrequestedCancel,
    BlockPrepare,
    Healthy,
    /// A version 5 host that reports another engine than the deployment configures.
    OtherEngine,
    /// A version 5 host that runs only if it is given `--engine` and its `engine_config`.
    FiveHealthy,
    /// A version 5 host that ends before it connects, and says why.
    Refuses,
}

impl Fault {}

#[derive(Deserialize, Serialize)]
struct Fixture {
    address: std::net::SocketAddr,
    fault: Fault,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum EventKind {
    Connected,
    Prepared,
    Run,
}

#[derive(Deserialize, Serialize)]
struct Event {
    host: String,
    kind: EventKind,
}

/// What the soft limit of open files is lowered to before the first owner, for the test of
/// what a host is started with: low enough to be raised, and enough for these tests.
#[cfg(unix)]
const HOST_FILE_LIMIT: libc::rlim_t = 512;

#[cfg(unix)]
fn file_limit() -> Result<libc::rlimit> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the kernel writes one `rlimit` where it is told to.
    let found = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) };
    anyhow::ensure!(found == 0, std::io::Error::last_os_error());
    Ok(limit)
}

#[cfg(unix)]
fn soft_file_limit() -> Result<libc::rlim_t> {
    Ok(file_limit()?.rlim_cur)
}

#[cfg(unix)]
fn lower_file_limit() -> Result<()> {
    let limit = libc::rlimit {
        rlim_cur: HOST_FILE_LIMIT,
        ..file_limit()?
    };
    // SAFETY: the kernel reads one `rlimit` from where it is told to.
    let lowered = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit) };
    anyhow::ensure!(lowered == 0, std::io::Error::last_os_error());
    Ok(())
}

fn main() -> Result<()> {
    if std::env::current_exe()?
        .file_stem()
        .is_some_and(|name| name == "peer")
    {
        return peer::run();
    }
    #[cfg(unix)]
    lower_file_limit()?;
    rejected_before_run()?;
    // `serve`, which ran in this process, leaves the limit of its caller alone.
    #[cfg(unix)]
    assert_eq!(soft_file_limit()?, HOST_FILE_LIMIT);
    reiny_launch::raise_file_limit();
    {
        let mut harness = support::Harness::start(Fault::BlockPrepare, false)?;
        harness.event("failing", EventKind::Prepared)?;
        assert_eq!(
            harness.client.status()?.phase,
            reiny_launch::DeploymentPhase::Starting
        );
        let stopped = harness.stop()?;
        assert!(
            stopped
                .component_hosts
                .values()
                .all(|host| host.pid.is_none())
        );
        assert!(harness.events().all(|event| event.kind != EventKind::Run));
        println!("owner stop remains responsive during preparation: passed");
    }
    {
        let mut harness = support::Harness::start(Fault::Healthy, true)?;
        harness.client.wait_ready(support::DEADLINE)?;
        harness.event("failing", EventKind::Run)?;
        harness.send("failing", "exit\n")?;
        let suspended = harness.phase(reiny_launch::DeploymentPhase::Suspended)?;
        assert!(
            suspended
                .component_hosts
                .values()
                .all(|host| host.pid.is_none())
        );
        assert!(suspended.components["wire/left"].error.is_some());
        harness.stop()?;
        println!("post-activation suspend policy stops the whole owned graph: passed");
    }
    {
        let mut harness = support::Harness::start(Fault::Healthy, false)?;
        harness.client.wait_ready(support::DEADLINE)?;
        // As a foreground `run` waits for the end of its deployment.
        let waiting = harness.client.watch_terminal()?;
        harness.state_cannot_be_written()?;
        let error = harness
            .stop()
            .err()
            .context("the owner saved its state after all")?;
        // A write that fails while the hosts end does not cut the stop short.
        assert!(
            format!("{error:#}").starts_with("stopped, but the state could not be saved"),
            "{error:#}"
        );
        let told = waiting.wait();
        anyhow::ensure!(
            told.is_err(),
            "a waiter was told that it stopped, without a record: {told:?}"
        );
        println!("a stop that cannot be recorded ends every host: passed");
    }
    version_5_hosts()?;
    verification::a_failure_is_handled_meanwhile()?;
    verification::a_stop_cancels_it()?;
    strangers().and_then(|()| graph_schema_abort())
}

fn rejected_before_run() -> Result<()> {
    for (fault, reason) in [
        (Fault::Nonce, "authentication"),
        (Fault::Digest, "identity"),
        (Fault::Generation, "identity"),
        (Fault::Sequence, "sequence"),
        (
            Fault::Compatibility,
            "rebuild it with this release of reiny",
        ),
        (Fault::DuplicateJson, "duplicate"),
        (Fault::NestedDuplicateJson, "duplicate"),
        (Fault::Oversize, "frame"),
        (Fault::UnknownField, "schema"),
        (Fault::FirstStatus, "authenticate"),
        (Fault::ReportIdentity, "report"),
        (Fault::DuplicateReport, "report"),
        (Fault::PrepareEof, "disconnected"),
        (Fault::Commit, "Commit"),
        (Fault::UnrequestedCancel, "Cancelled"),
        (Fault::OtherEngine, "module reported `link`"),
        (Fault::Refuses, "the fixture refuses to start"),
    ] {
        let mut harness = support::Harness::start(fault, false)?;
        let failed = harness.phase(reiny_launch::DeploymentPhase::Failed)?;
        assert!(
            failed
                .error
                .as_deref()
                .context("missing admission failure")?
                .contains(reason),
            "wrong rejection: {:?}",
            failed.error
        );
        assert!(
            failed
                .component_hosts
                .values()
                .all(|host| host.pid.is_none())
        );
        harness.stop()?;
        assert!(harness.events().all(|event| event.kind != EventKind::Run));
        println!("owner rejects {reason} before Run: passed");
    }
    Ok(())
}

fn version_5_hosts() -> Result<()> {
    let mut harness = support::Harness::start(Fault::FiveHealthy, false)?;
    harness.client.wait_ready(support::DEADLINE)?;
    // Hosts that take the place of others are prepared by another path, and each peer
    // checks what it was given.
    harness.apply_other_engine_config()?;
    harness.client.wait_ready(support::DEADLINE)?;
    // This process, in which the owner runs, has raised its limit; its hosts have the one
    // of before, those that took the place of others too.
    #[cfg(unix)]
    {
        assert!(soft_file_limit()? > HOST_FILE_LIMIT);
        let directories = harness.host_directories();
        assert_ne!(directories, [] as [std::path::PathBuf; 0]);
        for directory in directories {
            let seen = std::fs::read_to_string(directory.join("open-files"))?;
            assert_eq!(seen, HOST_FILE_LIMIT.to_string(), "{}", directory.display());
        }
    }
    harness.stop()?;
    println!("version 5 hosts get the engine and their engine_config: passed");
    Ok(())
}

fn graph_schema_abort() -> Result<()> {
    let mut harness = support::Harness::start(Fault::GraphSchema, false)?;
    harness.event("failing", EventKind::Prepared)?;
    let deadline = std::time::Instant::now() + support::DEADLINE;
    let mut status = harness.client.status()?;
    while status.component_hosts["healthy"].phase != reiny_core::host_protocol::HostPhase::Prepared
    {
        status = harness.client.wait_for_revision(
            status.revision,
            deadline
                .checked_duration_since(std::time::Instant::now())
                .context("healthy preparation deadline")?,
        )?;
    }
    harness.send("failing", "report\n")?;
    let failed = harness.phase(reiny_launch::DeploymentPhase::Failed)?;
    assert!(
        failed
            .error
            .as_deref()
            .context("missing schema failure")?
            .contains("fingerprint")
    );
    assert!(
        failed
            .component_hosts
            .values()
            .all(|host| host.pid.is_none())
    );
    let cancelled = &failed.component_hosts["failing"];
    assert!(
        cancelled.cleanup_errors.is_empty(),
        "owner-requested admission cancellation is not cleanup failure: {:?}",
        cancelled.cleanup_errors
    );
    assert!(matches!(
        cancelled.outcome,
        Some(reiny_core::host_protocol::HostOutcome::Failed {
            ref primary,
            ref cleanup,
        }) if primary.code == reiny_core::host_protocol::FailureCode::Cancelled
            && cleanup.is_empty()
    ));
    assert!(cancelled.exit.is_some());
    harness.stop()?;
    assert!(harness.events().all(|event| event.kind != EventKind::Run));
    println!("owner retains admission cancellation without false cleanup failure: passed");
    Ok(())
}

/// A port used before can still be dialled by whoever had it: the host is admitted all the same.
fn strangers() -> Result<()> {
    for fault in [
        Fault::BinaryStranger,
        Fault::SilentStranger,
        Fault::Strangers,
    ] {
        let mut harness = support::Harness::start(fault, false)?;
        harness.client.wait_ready(support::DEADLINE)?;
        harness.event("failing", EventKind::Run)?;
        harness.stop()?;
        println!("a host is admitted after {fault:?}: passed");
    }
    Ok(())
}
