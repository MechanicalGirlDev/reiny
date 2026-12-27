//! What the owner does with its processes when it rejects an apply.

use super::failed_starts::{Deployment, EXIT_WHEN_TOLD, STAY_UP, assert_delay};
use std::io::Read;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use super::*;
use crate::deployment::IO_TIMEOUT;

struct RejectsConfiguration;

impl ModuleObserver for RejectsConfiguration {
    fn configure(&self, _prepared: &PreparedDeployment) -> Result<()> {
        anyhow::bail!("unreachable provider")
    }

    fn ready(&self, _namespace: &str) -> Result<bool> {
        Ok(false)
    }

    fn request_stop(&self, _namespace: &str) -> Result<()> {
        Ok(())
    }
}

#[test]
fn a_rejected_apply_keeps_watching_the_modules_it_did_not_stop() -> Result<()> {
    let mut deployment = Deployment::start_beside(EXIT_WHEN_TOLD, &[("removed", STAY_UP)])?;
    deployment.owner.observer = &RejectsConfiguration;
    let mut plan = deployment.owner.desired.clone();
    plan.nodes.truncate(1);
    let rejected = deployment.owner.apply(plan);
    assert!(
        rejected.is_err_and(|error| error.to_string() == "unreachable provider"),
        "the observer's rejection"
    );
    deployment.accept_report()?;
    assert_delay(deployment.exit_with(3)?, Duration::from_millis(200));
    deployment.owner.stop_all()
}

/// Take `plan` through what the owner does with a client's request, and give the answer.
fn requested(owner: &mut Owner<'_>, plan: PreparedDeployment) -> Result<String> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let mut client = TcpStream::connect(listener.local_addr()?)?;
    client.set_read_timeout(Some(IO_TIMEOUT))?;
    owner.queue_apply(listener.accept()?.0, Box::new(plan), None);
    let stop = AtomicBool::new(false);
    let deadline = Instant::now() + IO_TIMEOUT;
    while !owner.applies.is_empty() {
        ensure!(Instant::now() < deadline, "the apply is never answered");
        owner.advance_apply(&stop);
        std::thread::sleep(Duration::from_millis(1));
    }
    let mut answer = Vec::new();
    client.read_to_end(&mut answer)?;
    Ok(String::from_utf8_lossy(&answer).into_owned())
}

#[test]
fn the_record_after_a_rejected_apply_is_the_running_plan() -> Result<()> {
    let mut deployment = Deployment::start_beside(STAY_UP, &[("removed", STAY_UP)])?;
    deployment.owner.observer = &RejectsConfiguration;
    let saved = deployment.owner.cache.join("prepared.json");
    let before = std::fs::read(&saved)?;
    let mut plan = deployment.owner.desired.clone();
    plan.nodes.truncate(1);

    let answer = requested(&mut deployment.owner, plan)?;

    assert!(answer.contains("unreachable provider"), "{answer}");
    ensure!(deployment.owner.writer.wait(IO_TIMEOUT), "not written");
    assert_eq!(std::fs::read(&saved)?, before);
    deployment.owner.stop_all()
}
