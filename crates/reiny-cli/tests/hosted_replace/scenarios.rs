//! What each kind of change does to the processes of a running component deployment.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};

use super::fixture::{
    CONSUMER, Deployment, HOSTS, Layout, Net, PRODUCER, Part, STEADY, ports, signal, wait,
};

/// The flows between and inside the two hosts that a change of `source` does not reach.
const KEPT: [(&str, &str); 4] = [
    ("receiver", "call:far"),
    ("worker", "recv:beat"),
    ("worker", "recv:ack"),
    ("beat", "recv:work"),
];
const ALL: [(&str, &str); 7] = [
    ("receiver", "recv:data"),
    ("receiver", "call:lost"),
    ("source", "recv:ack"),
    ("receiver", "call:far"),
    ("worker", "recv:beat"),
    ("worker", "recv:ack"),
    ("beat", "recv:work"),
];
const SINK: &str = "sink";

/// Which process serves a host: PID, host generation and graph generation of its session.
type Process = (u64, u64, u64);

fn processes(status: &Value) -> Result<BTreeMap<String, Process>> {
    status["component_hosts"]
        .as_object()
        .context("component hosts")?
        .iter()
        .filter(|(_, host)| !host["pid"].is_null())
        .map(|(name, host)| {
            let number = |field: &str| host[field].as_u64().context("host number");
            Ok((
                name.clone(),
                (
                    number("pid")?,
                    number("generation")?,
                    number("graph_generation")?,
                ),
            ))
        })
        .collect()
}

struct Live<'a> {
    net: &'a Net,
    deployment: &'a Deployment,
}

impl Live<'_> {
    fn processes(&self) -> Result<BTreeMap<String, Process>> {
        processes(&self.deployment.status()?)
    }

    /// Whether `host` has a new process. The owner answers nothing while it verifies a
    /// plan, which can outlast the client's patience, so no answer means "not yet".
    fn replacing(&self, host: &str, before: &BTreeMap<String, Process>) -> bool {
        self.processes().is_ok_and(|now| {
            now.get(host)
                .is_some_and(|now| Some(now) != before.get(host))
        })
    }

    fn change(&self, layout: &Layout) -> Result<String> {
        self.deployment.prepare(self.net, layout)?;
        self.deployment.apply()
    }

    /// The hosts in `replaced` run in new processes and every other one in its old one.
    fn replaced(&self, before: &BTreeMap<String, Process>, replaced: &[&str]) -> Result<()> {
        let status = self.deployment.status()?;
        let after = processes(&status)?;
        for (host, process) in before {
            let now = after.get(host);
            if replaced.contains(&host.as_str()) {
                ensure!(
                    now.is_some_and(|now| now.0 != process.0),
                    "{host} was not replaced: {status}"
                );
            } else {
                ensure!(now == Some(process), "{host} was not kept: {status}");
            }
        }
        ensure!(status["phase"] == "ready", "not ready: {status}");
        Ok(())
    }

    /// `source`'s host is gone and the others are the processes they were.
    fn only_producer_lost(&self, before: &BTreeMap<String, Process>) -> Result<()> {
        let status = self.deployment.status()?;
        let after = processes(&status)?;
        ensure!(
            !after.contains_key(PRODUCER)
                && after.get(CONSUMER) == before.get(CONSUMER)
                && after.get(STEADY) == before.get(STEADY),
            "the unaffected hosts did not keep running: {status}"
        );
        ensure!(
            status["phase"] == "degraded"
                && !status["component_hosts"][PRODUCER]["error"].is_null(),
            "the failure is not reported: {status}"
        );
        self.net.events.grows(&KEPT, 3)
    }

    fn all_stopped(&self) -> Result<()> {
        wait("every host to stop", || Ok(self.processes()?.is_empty()))
    }
}

/// `apply` must fail, and say why.
fn refused(apply: Result<String>, reason: &str) -> Result<()> {
    let Err(error) = apply else {
        bail!("apply was accepted, expected: {reason}");
    };
    let error = format!("{error:#}");
    ensure!(error.contains(reason), "expected {reason:?} in: {error}");
    Ok(())
}

/// Only version 4 has resources.
pub(super) fn changed_resources_alone_restart_nothing() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "resources")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    layout.four = true;
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;

    let before = live.processes()?;
    layout.resource = true;
    live.change(&layout)?;
    live.replaced(&before, &[])?;
    let resources = main.status()?["resources"].clone();
    ensure!(
        resources.as_object().is_some_and(|shown| shown.len() == 1),
        "the new resources are not shown: {resources}"
    );
    println!("changed resources alone restart nothing and are adopted: passed");
    Ok(())
}

pub(super) fn only_the_affected_hosts_are_replaced() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;

    let before = live.processes()?;
    layout.part("beat").settings.revision = 1;
    live.change(&layout)?;
    live.replaced(&before, &[STEADY])?;
    net.events.grows(&ALL, 3)?;
    println!("a changed host is replaced alone: passed");

    let before = live.processes()?;
    signal(net.events.pid("source").context("source")?, "-KILL")?;
    wait("the crash to be seen", || {
        Ok(!live.processes()?.contains_key(PRODUCER))
    })?;
    main.apply()?;
    live.replaced(&before, &[PRODUCER])?;
    net.events.grows(&ALL, 3)?;
    println!("the same plan again restarts only the failed host: passed");

    let before = live.processes()?;
    layout.part("source").settings.fail_prepare = true;
    refused(live.change(&layout), "producer")?;
    live.only_producer_lost(&before)?;
    refused(main.apply(), "producer")?;
    live.only_producer_lost(&before)?;
    layout.part("source").settings.fail_prepare = false;
    live.change(&layout)?;
    live.replaced(&before, &[PRODUCER])?;
    net.events.grows(&ALL, 3)?;
    println!("a host that fails to prepare leaves the others running: passed");

    let before = live.processes()?;
    layout.part("source").settings.other = vec!["data".into()];
    refused(live.change(&layout), "fingerprint")?;
    live.only_producer_lost(&before)?;
    layout.part("source").settings.other.clear();
    live.change(&layout)?;
    live.replaced(&before, &[PRODUCER])?;
    println!("a graph that does not match leaves the others running: passed");

    // A kept host fails while another is being replaced: its own policy decides.
    let before = live.processes()?;
    layout.part("source").settings.prepare_millis = 4000;
    main.prepare(&net, &layout)?;
    let applied = std::thread::scope(|scope| {
        let apply = scope.spawn(|| main.apply());
        wait("the replacement to start", || {
            Ok(live.replacing(PRODUCER, &before))
        })?;
        net.events.exit("beat")?;
        apply.join().map_err(|_| anyhow::anyhow!("apply thread"))
    })?;
    refused(applied, "steady")?;
    let after = live.processes()?;
    let status = main.status()?;
    ensure!(
        !after.contains_key(STEADY)
            && after.get(CONSUMER) == before.get(CONSUMER)
            && status["component_hosts"][PRODUCER]["phase"] == "running",
        "losing a kept host disturbed the replacement: {status}"
    );
    let before = after;
    main.apply()?;
    live.replaced(&before, &[])?;
    ensure!(live.processes()?.contains_key(STEADY), "steady is not back");
    println!("a kept host failing during a replacement is restarted by the next apply: passed");

    let stopped = main.stop()?;
    ensure!(
        stopped["phase"] == "stopped" && processes(&stopped)?.is_empty(),
        "stop left hosts: {stopped}"
    );
    Ok(())
}

fn sink() -> Part {
    let mut settings = ports(&[], &["beat"], &[], &[]);
    settings.revision = 0;
    Part {
        name: SINK,
        host: SINK,
        settings,
        inputs: json!({"beat": {"from": "beat.beat"}}),
    }
}

pub(super) fn what_reaches_every_host() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;
    let warning = "restarts every component host";

    let before = live.processes()?;
    layout.parts.push(sink());
    let said = live.change(&layout)?;
    ensure!(said.contains(warning), "nothing announced: {said}");
    live.replaced(&before, &HOSTS)?;
    println!("an added host restarts every host and says so: passed");

    let before = live.processes()?;
    layout.parts.pop();
    let said = live.change(&layout)?;
    ensure!(!said.contains(warning), "announced without cause: {said}");
    ensure!(
        !live.processes()?.contains_key(SINK),
        "the removed host is still there"
    );
    let mut kept = before.clone();
    kept.remove(SINK);
    live.replaced(&kept, &[])?;
    println!("a removed host is stopped and no other: passed");

    let before = live.processes()?;
    layout.part("worker").host = STEADY;
    let said = live.change(&layout)?;
    ensure!(said.contains(warning), "nothing announced: {said}");
    live.replaced(&before, &HOSTS)?;
    println!("a moved component restarts every host and says so: passed");

    // With `suspend_deployment` on the failing host, everything stops.
    layout.suspend = vec![PRODUCER];
    live.change(&layout)?;
    layout.part("source").settings.fail_prepare = true;
    refused(live.change(&layout), "producer")?;
    live.all_stopped()?;
    println!("a failing suspend_deployment host stops everything: passed");

    layout.part("source").settings.fail_prepare = false;
    layout.suspend = vec![STEADY];
    live.change(&layout)?;
    let before = live.processes()?;
    layout.part("source").settings.prepare_millis = 4000;
    main.prepare(&net, &layout)?;
    let applied = std::thread::scope(|scope| {
        let apply = scope.spawn(|| main.apply());
        wait("the replacement to start", || {
            Ok(live.replacing(PRODUCER, &before))
        })?;
        net.events.exit("beat")?;
        apply.join().map_err(|_| anyhow::anyhow!("apply thread"))
    })?;
    refused(applied, "steady")?;
    live.all_stopped()?;
    println!(
        "a kept suspend_deployment host failing during a replacement stops everything: passed"
    );

    layout.part("source").settings.prepare_millis = 0;
    layout.suspend = vec![CONSUMER];
    live.change(&layout)?;
    layout.part("source").settings.other = vec!["data".into()];
    refused(live.change(&layout), "fingerprint")?;
    live.all_stopped()?;
    println!("a mismatch with suspend_deployment anywhere stops everything: passed");
    Ok(())
}

/// One host with `suspend_deployment` is enough: a replacement that fails stops everything,
/// whichever host fails and whatever its own policy says.
pub(super) fn a_failed_replacement_next_to_a_suspending_host_stops_everything() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    // The one with the policy is replaced along with the one that fails, and then kept.
    for (suspending, also_replaced) in [(STEADY, true), (CONSUMER, false)] {
        layout.suspend = vec![suspending];
        layout.part("source").settings.fail_prepare = false;
        live.change(&layout)?;
        net.events.grows(&ALL, 3)?;
        layout.part("source").settings.fail_prepare = true;
        if also_replaced {
            layout.part("beat").settings.revision += 1;
        }
        refused(live.change(&layout), "producer")?;
        live.all_stopped()?;
        let status = main.status()?;
        ensure!(status["phase"] == "suspended", "not suspended: {status}");
    }
    println!("a failed replacement next to a suspend_deployment host stops everything: passed");
    Ok(())
}

/// A `stop` that arrives while the replaced hosts are ending: no new one is started.
pub(super) fn a_stop_while_hosts_are_being_replaced_starts_nothing() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    layout.part("source").settings.stop_millis = 1200;
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    let record = || std::fs::read(main.root().join(".reiny/prepared.json"));
    let running_plan: Value = serde_json::from_slice(&record()?)?;
    layout.part("source").settings.revision += 1;
    main.prepare(&net, &layout)?;

    let (applied, stopped) = std::thread::scope(|scope| {
        let apply = scope.spawn(|| main.apply());
        wait("the old producer to be asked to stop", || {
            Ok(net.events.stopped("source"))
        })?;
        let stopped = main.stop()?;
        let applied = apply.join().map_err(|_| anyhow::anyhow!("apply thread"))?;
        anyhow::Ok((applied, stopped))
    })?;

    let generation = |name: &str| stopped["component_hosts"][name]["generation"].as_u64();
    ensure!(
        generation(PRODUCER) == before.get(PRODUCER).map(|process| process.1),
        "a host was started after the stop: {stopped}"
    );
    ensure!(
        stopped["phase"] == "stopped" && processes(&stopped)?.is_empty(),
        "stop left hosts: {stopped}"
    );
    ensure!(applied.is_err(), "apply was accepted over a stop");
    ensure!(
        serde_json::from_slice::<Value>(&record()?)? == running_plan,
        "the refused plan stayed on record"
    );
    println!("a stop while hosts are being replaced starts nothing: passed");
    Ok(())
}

/// Suspended, or already stopped: `apply` ends an owner that has nothing left running.
fn ended(status: &Value) -> bool {
    matches!(status["phase"].as_str(), Some("suspended" | "stopped"))
}

/// Replace a host that fails to prepare, with a plan that no longer says to suspend.
fn fails_and_suspends(live: &Live, layout: &mut Layout) -> Result<()> {
    layout.suspend.clear();
    layout.part("source").settings.fail_prepare = true;
    refused(live.change(layout), "producer")?;
    live.all_stopped()?;
    let status = live.deployment.status()?;
    ensure!(ended(&status), "not suspended: {status}");
    Ok(())
}

/// The policy of the plan that is replaced counts too: taking it away with the change that
/// fails does not leave the other hosts running.
pub(super) fn a_policy_that_the_failing_plan_takes_away_still_stops_everything() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    layout.suspend = vec![STEADY];
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;
    fails_and_suspends(&live, &mut layout)?;
    println!("a failed replacement still counts the policy that the plan takes away: passed");
    Ok(())
}

/// The host that had the policy is removed by the plan that fails.
pub(super) fn a_removed_suspending_host_still_counts_for_a_failed_replacement() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    layout.parts.push(sink());
    layout.suspend = vec![SINK];
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;
    layout.parts.pop();
    fails_and_suspends(&live, &mut layout)?;
    println!("a failed replacement still counts the policy of a removed host: passed");
    Ok(())
}

/// The policy need not have stood in the running plan.
pub(super) fn a_policy_that_the_failing_plan_adds_stops_everything() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;
    layout.suspend = vec![STEADY];
    layout.part("source").settings.fail_prepare = true;
    refused(live.change(&layout), "producer")?;
    live.all_stopped()?;
    println!("a policy that the failing plan adds stops everything: passed");
    Ok(())
}

/// A kept host that suspends the deployment while the old host is ending: nothing new is
/// started.
pub(super) fn a_suspension_while_the_old_host_ends_starts_nothing() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    layout.suspend = vec![STEADY];
    layout.part("source").settings.stop_millis = 1200;
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    layout.part("source").settings.revision += 1;
    main.prepare(&net, &layout)?;

    let applied = std::thread::scope(|scope| {
        let apply = scope.spawn(|| main.apply());
        wait("the old producer to be asked to stop", || {
            Ok(net.events.stopped("source"))
        })?;
        net.events.exit("beat")?;
        apply.join().map_err(|_| anyhow::anyhow!("apply thread"))
    })?;

    refused(applied, "while its hosts were being replaced")?;
    live.all_stopped()?;
    let status = main.status()?;
    ensure!(
        status["component_hosts"][PRODUCER]["generation"].as_u64()
            == before.get(PRODUCER).map(|process| process.1),
        "a host was started after the suspension: {status}"
    );
    ensure!(ended(&status), "not suspended: {status}");
    ensure!(
        status["error"]
            .as_str()
            .is_some_and(|error| error.starts_with(STEADY)),
        "not suspended by the kept host: {status}"
    );
    println!("a suspension while the old host ends starts nothing: passed");
    Ok(())
}

/// The plan is recorded before any host is stopped: if it cannot be, all of them go on.
pub(super) fn a_plan_that_cannot_be_recorded_stops_no_host() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    std::fs::create_dir(main.root().join(".reiny/prepared.json.next"))?;
    layout.part("source").settings.revision += 1;

    refused(live.change(&layout), "the new plan cannot be recorded")?;

    live.replaced(&before, &[])?;
    net.events.grows(&ALL, 3)?;
    main.stop()?;
    println!("a plan that cannot be recorded stops no host: passed");
    Ok(())
}

/// Hosts that share a `bin_dir` share its bundle: one changed binary changes all of them,
/// and `apply` says so before it stops any.
pub(super) fn a_changed_shared_binary_restarts_every_host_and_says_so() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let layout = Layout::new(&HOSTS, false);
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    net.rebuild()?;

    let said = live.change(&layout)?;

    ensure!(
        said.contains("restarts every component host") && said.contains("`bin_dir`"),
        "nothing announced: {said}"
    );
    live.replaced(&before, &HOSTS)?;
    println!("a changed shared binary restarts every host and says so: passed");
    Ok(())
}

/// Replace the producer while `state.json` cannot be written as its old process ends.
/// `mended` puts the disk right once that process is gone. Gives the processes from before
/// and what `apply` said.
fn replaced_without_a_record(
    live: &Live,
    layout: &mut Layout,
    mended: bool,
) -> Result<(BTreeMap<String, Process>, Result<String>)> {
    layout.suspend = HOSTS.to_vec();
    layout.part("source").settings.stop_millis = 1500;
    live.change(layout)?;
    live.net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    let old = before.get(PRODUCER).context("no producer")?.0;
    layout.part("source").settings.revision += 1;
    live.deployment.prepare(live.net, layout)?;
    let state = live.deployment.root().join(".reiny/state.json");
    let applied = std::thread::scope(|scope| {
        let apply = scope.spawn(|| live.deployment.apply());
        wait("the old producer to be asked to stop", || {
            Ok(live.net.events.stopped("source"))
        })?;
        std::thread::sleep(std::time::Duration::from_millis(300));
        block(&state)?;
        if mended {
            wait("the old producer to end", || Ok(!exists(old)))?;
            std::thread::sleep(std::time::Duration::from_millis(500));
            std::fs::remove_dir(&state)?;
        }
        apply.join().map_err(|_| anyhow::anyhow!("apply thread"))
    })?;
    Ok((before, applied))
}

fn exists(pid: u64) -> bool {
    std::path::Path::new(&format!("/proc/{pid}")).exists()
}

/// The disk stays broken: the deployment ends as a whole, not half replaced.
pub(super) fn a_replacement_on_a_disk_that_stays_broken_stops_everything() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    let (before, applied) = replaced_without_a_record(&live, &mut layout, false)?;
    println!("apply said: {applied:?}");
    wait("the hosts that were kept to stop", || {
        Ok(before.values().all(|process| !exists(process.0)))
    })?;
    println!("a replacement on a disk that stays broken stops everything: passed");
    Ok(())
}

/// A write that fails for a moment does not break the replacement off in the middle: it
/// goes through, or everything stops.
pub(super) fn a_write_that_fails_for_a_moment_leaves_nothing_half_replaced() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    let (before, applied) = replaced_without_a_record(&live, &mut layout, true)?;
    println!("apply said: {applied:?}");
    wait(
        "the replacement to go through, or every host to stop",
        || {
            Ok(live.replaced(&before, &[PRODUCER]).is_ok()
                || before.values().all(|process| !exists(process.0)))
        },
    )?;
    drop(main.stop());
    println!("a write that fails for a moment leaves nothing half replaced: passed");
    Ok(())
}

/// Replace the producer, and `strike` while its old process is ending.
fn replaced_while<T>(
    live: &Live,
    layout: &mut Layout,
    strike: impl FnOnce() -> Result<T>,
) -> Result<Struck> {
    layout.part("source").settings.stop_millis = 1500;
    live.change(layout)?;
    live.net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    let producer = before.get(PRODUCER).context("producer")?.0;
    layout.part("source").settings.revision += 1;
    live.deployment.prepare(live.net, layout)?;
    let (applied, in_time) = std::thread::scope(|scope| {
        let apply = scope.spawn(|| live.deployment.apply());
        wait("the old producer to be asked to stop", || {
            Ok(live.net.events.stopped("source"))
        })?;
        std::thread::sleep(std::time::Duration::from_millis(300));
        strike()?;
        let in_time = exists(producer);
        let applied = apply.join().map_err(|_| anyhow::anyhow!("apply thread"))?;
        anyhow::Ok((applied, in_time))
    })?;
    Ok(Struck {
        before,
        applied,
        in_time,
    })
}

struct Struck {
    before: BTreeMap<String, Process>,
    applied: Result<String>,
    /// The old producer had not ended when the strike was over: the replacement was under way.
    in_time: bool,
}

/// A directory in the place of a file, which can then not be written. The owner may write
/// the file again between the two steps; they are then taken again.
fn block(path: &std::path::Path) -> Result<()> {
    let mut tries = 100;
    loop {
        std::fs::remove_file(path)?;
        match std::fs::create_dir(path) {
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && tries > 1 => {
                tries -= 1;
            }
            made => return Ok(made?),
        }
    }
}

/// Neither a stop nor a suspension is told as the error of the disk that does not take the
/// running plan's record back.
pub(super) fn an_abandoned_replacement_keeps_its_reason_on_a_broken_disk() -> Result<()> {
    for (suspension, reason) in [
        (false, "was stopped during this apply"),
        (true, "while its hosts were being replaced"),
    ] {
        abandoned_in_time(suspension, reason)?;
    }
    println!("an abandoned replacement keeps its reason on a broken disk: passed");
    Ok(())
}

/// A strike that comes after the old producer has gone says nothing about the replacement,
/// which may be over: `apply` then rightly succeeds, and the stop takes effect after it. A
/// disk that stalls while the strike is made does that, so it is made again.
fn abandoned_in_time(suspension: bool, reason: &str) -> Result<()> {
    for _ in 0..3 {
        let net = Net::new()?;
        let main = Deployment::new(&net, "main")?;
        let live = Live {
            net: &net,
            deployment: &main,
        };
        let mut layout = Layout::new(&HOSTS, false);
        if suspension {
            layout.suspend = vec![STEADY];
        }
        let record = main.root().join(".reiny/prepared.json");
        // A signal to the owner, not `reiny stop`, whose note `apply` reads by itself.
        live.change(&layout)?;
        let owner = main.status()?["owner_pid"].as_u64().context("owner")?;
        let state = main.root().join(".reiny/state.json");
        let struck = replaced_while(&live, &mut layout, || {
            block(&record)?;
            if !suspension {
                block(&state)?;
            }
            if suspension {
                net.events.exit("beat")?;
            } else {
                signal(owner, "-TERM")?;
            }
            Ok(())
        })?;
        if !struck.in_time {
            println!("the strike came too late: again");
            continue;
        }
        refused(struck.applied, reason)?;
        let before = struck.before;
        if suspension {
            live.all_stopped()?;
        } else {
            // `status` cannot read the state that could not be saved.
            wait("every host to stop", || {
                Ok(before.values().all(|process| !exists(process.0)))
            })?;
        }
        return Ok(());
    }
    bail!("the strike came after the old producer had gone, three times over")
}

/// The disk takes neither the log of the new host nor the state: everything stops.
pub(super) fn a_new_host_that_the_disk_keeps_from_starting_stops_everything() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    layout.suspend = HOSTS.to_vec();
    let cache = main.root().join(".reiny");
    let Struck {
        before, applied, ..
    } = replaced_while(&live, &mut layout, || {
        block(&cache.join("state.json"))?;
        std::fs::rename(cache.join("generations"), cache.join("generations.aside"))?;
        std::fs::write(cache.join("generations"), "")?;
        Ok(())
    })?;
    // The new hosts' logs are open before anything is stopped, so they do start, and `apply`
    // may be answered before the owner finds that the disk does not take the state.
    // Known from before this: `feat/run-without-record` takes it away after 0.12.1.
    drop(applied);
    let root = main.root().display().to_string();
    wait("every process of the deployment to end", || {
        let found = std::process::Command::new("pgrep")
            .args(["-f", &root])
            .status()?;
        Ok(found.code() == Some(1) && before.values().all(|process| !exists(process.0)))
    })?;
    println!("a new host that the disk keeps from starting stops everything: passed");
    Ok(())
}

/// The log of the new host cannot be opened: a FIFO that nobody reads, as a disk that hangs.
/// Nothing has been stopped yet, so `apply` is refused and every host goes on; a `stop`
/// meanwhile ends them.
pub(super) fn a_disk_that_hangs_on_a_new_host_stops_nothing() -> Result<()> {
    for stopped in [false, true] {
        let net = Net::new()?;
        let main = Deployment::new(&net, "main")?;
        let live = Live {
            net: &net,
            deployment: &main,
        };
        let mut layout = Layout::new(&HOSTS, false);
        layout.suspend = HOSTS.to_vec();
        live.change(&layout)?;
        net.events.grows(&ALL, 3)?;
        let before = live.processes()?;
        layout.part("source").settings.revision += 1;
        main.prepare(&net, &layout)?;
        let generation = before
            .values()
            .map(|process| process.1)
            .max()
            .context("host")?
            + 1;
        let owner = std::fs::read_dir(main.root().join(".reiny/generations"))?
            .next()
            .context("owner")??
            .path();
        std::fs::create_dir_all(owner.join(generation.to_string()))?;
        let log = owner.join(generation.to_string()).join("stdout.log");
        let made = std::process::Command::new("mkfifo").arg(&log).status()?;
        ensure!(made.success(), "mkfifo");

        // A reader lets the writer's thread go on.
        let release = || {
            let log = log.clone();
            std::thread::spawn(move || std::fs::read(&log));
        };
        std::thread::scope(|scope| {
            let apply = scope.spawn(|| main.apply());
            std::thread::sleep(std::time::Duration::from_secs(3));
            let kept = before.values().all(|process| exists(process.0));
            let stop = (kept && stopped).then(|| scope.spawn(|| main.stop()));
            let ended = stop.as_ref().map(|_| {
                wait("every host to stop on a disk that hangs", || {
                    Ok(before.values().all(|process| !exists(process.0)))
                })
            });
            if !kept || ended.as_ref().is_some_and(Result::is_err) {
                release();
            }
            let applied = apply.join().map_err(|_| anyhow::anyhow!("apply thread"))?;
            if let Some(stop) = stop {
                drop(stop.join().map_err(|_| anyhow::anyhow!("stop thread"))?);
            }
            release();
            ensure!(
                kept,
                "a host was stopped before what its successor needs was there"
            );
            ended.transpose()?;
            refused(applied, "")?;
            if !stopped {
                live.replaced(&before, &[])?;
            }
            Ok::<_, anyhow::Error>(())
        })?;
        drop(main.stop());
    }
    println!("a disk that hangs on a new host stops nothing: passed");
    Ok(())
}

/// Holds the owner at a place while the file of that place exists: `$STUCK` for `waitpid`,
/// as the reaping of a process that does not end would; `$STUCK.spawn` for every start of a
/// process but the first, whose PID goes to `$STUCK.first`; `$STUCK.record` for a write of
/// the plan, on whatever thread; `$STUCK.rename` for the rename of the staged plan.
const STUCK: &str = r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <spawn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define REAL(name) static __typeof__(name) *real; if (!real) real = dlsym(RTLD_NEXT, #name)

/* The path of the file of `place`, or NULL outside the owner. */
static const char *file_of(const char *place, char *path, size_t size) {
  char line[4096];
  int fd = open("/proc/self/cmdline", O_RDONLY);
  ssize_t n = fd < 0 ? 0 : read(fd, line, sizeof line);
  if (fd >= 0) close(fd);
  const char *held = getenv("STUCK");
  if (n <= 0 || !held || !memmem(line, n, "__supervise", 11)) return NULL;
  snprintf(path, size, "%s%s", held, place);
  return path;
}

static void hold(const char *place) {
  char path[4096];
  struct timespec pause = {0, 20 * 1000 * 1000};
  while (file_of(place, path, sizeof path) && access(path, F_OK) == 0) nanosleep(&pause, NULL);
}

/* 1 for the start that goes through while starts are held, which its PID is noted for. */
static int first_start(void) {
  char path[4096], first[4096];
  if (!file_of(".spawn", path, sizeof path) || access(path, F_OK) != 0) return 0;
  int fd = open(file_of(".first", first, sizeof first), O_CREAT | O_EXCL | O_WRONLY, 0600);
  if (fd < 0) { hold(".spawn"); return 0; }
  close(fd);
  return 1;
}

static void note(pid_t pid) {
  char path[4096], text[32];
  int fd = open(file_of(".first", path, sizeof path), O_WRONLY | O_TRUNC);
  if (fd < 0) return;
  int n = snprintf(text, sizeof text, "%d\n", (int)pid);
  if (write(fd, text, n) != n) _exit(99);
  close(fd);
}

int execvp(const char *file, char *const argv[]) {
  REAL(execvp);
  if (first_start()) note(getpid());
  return real(file, argv);
}

int posix_spawnp(pid_t *pid, const char *file, const posix_spawn_file_actions_t *actions,
                 const posix_spawnattr_t *attributes, char *const argv[], char *const envp[]) {
  REAL(posix_spawnp);
  int first = first_start();
  int result = real(pid, file, actions, attributes, argv, envp);
  if (first && result == 0) note(*pid);
  return result;
}

int rename(const char *from, const char *to) {
  REAL(rename);
  size_t n = strlen(from);
  if (n > 5 && !strcmp(from + n - 5, ".next")) hold(".rename");
  return real(from, to);
}

pid_t waitpid(pid_t pid, int *status, int options) {
  REAL(waitpid);
  hold("");
  return real(pid, status, options);
}

ssize_t write(int fd, const void *buffer, size_t n) {
  REAL(write);
  if (n >= 10 && memmem(buffer, n, "bundle_dir", 10)) hold(".record");
  return real(fd, buffer, n);
}
"#;

/// [`STUCK`] built beside the deployment, and the path that its files are named after.
fn stuck(deployment: &Deployment) -> Result<(std::path::PathBuf, std::path::PathBuf)> {
    let root = deployment.root();
    let (source, shim) = (root.join("stuck.c"), root.join("stuck.so"));
    std::fs::write(&source, STUCK)?;
    // In the scene's own directory: `ld` also looks for libraries where it is run, which for a
    // test is the source tree, and that may lie on a file system that hangs.
    let mut cc = std::process::Command::new("cc");
    cc.current_dir(root)
        .args(["-shared", "-fPIC", "-o"])
        .args([&shim, &source])
        .arg("-ldl");
    let built = super::fixture::run(&mut cc)?.status;
    ensure!(built.success(), "cc");
    Ok((shim, root.join("stuck")))
}

/// The file of one place of [`STUCK`].
fn place(held: &std::path::Path, name: &str) -> std::path::PathBuf {
    let mut path = held.as_os_str().to_owned();
    path.push(name);
    path.into()
}

/// Whether `pid` runs: a zombie, which the owner that hangs does not reap, does not.
fn running(pid: u64) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        stat.rsplit_once(')')
            .is_some_and(|(_, rest)| !rest.trim_start().starts_with('Z'))
    })
}

/// The owner hangs while it replaces a host: every host ends as if the owner were gone, the
/// ones without `suspend_deployment` too, and nothing new is started.
pub(super) fn a_loop_stuck_in_a_replacement_lets_go_of_every_host() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let (shim, held) = stuck(&main)?;
    let mut layout = Layout::new(&HOSTS, false);
    layout.part("source").settings.stop_millis = 1500;
    main.prepare(&net, &layout)?;
    main.apply_under(&[("LD_PRELOAD", &shim), ("STUCK", &held)])?;
    net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    layout.part("source").settings.revision += 1;
    main.prepare(&net, &layout)?;

    let applied = std::thread::scope(|scope| {
        let apply = scope.spawn(|| main.apply());
        let ended = wait("the old producer to be asked to stop", || {
            Ok(net.events.stopped("source"))
        })
        .and_then(|()| Ok(std::fs::write(&held, "")?))
        .and_then(|()| {
            wait("every host of the stuck owner to end", || {
                Ok(before.values().all(|process| !running(process.0)))
            })
        });
        // The owner goes on, and `apply` returns.
        drop(std::fs::remove_file(&held));
        let applied = apply.join().map_err(|_| anyhow::anyhow!("apply thread"))?;
        ended.map(|()| applied)
    })?;

    refused(applied, "the owner made no progress for 10 s")?;
    live.change(&layout)?;
    drop(main.stop());
    println!("a loop stuck in a replacement lets go of every host: passed");
    Ok(())
}

/// The other way of a replacement, which restarts every host: the owner hangs while it starts
/// the new ones, and the one that has started ends. Once the loop answers again, it is no
/// longer watched.
pub(super) fn a_loop_stuck_while_every_host_restarts_lets_go_of_the_new_ones() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let (shim, held) = stuck(&main)?;
    let mut layout = Layout::new(&HOSTS, false);
    main.prepare(&net, &layout)?;
    main.apply_under(&[("LD_PRELOAD", &shim), ("STUCK", &held)])?;
    net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    layout.parts.push(sink());
    main.prepare(&net, &layout)?;
    let (starts, first) = (place(&held, ".spawn"), place(&held, ".first"));
    std::fs::write(&starts, "")?;

    let applied = std::thread::scope(|scope| {
        let apply = scope.spawn(|| main.apply());
        let mut new = 0;
        let ended = wait("the first new host to start", || {
            new = std::fs::read_to_string(&first)
                .ok()
                .and_then(|pid| pid.trim().parse().ok())
                .unwrap_or(0);
            Ok(new != 0)
        })
        .and_then(|()| {
            let hung = std::time::Instant::now();
            wait("the hosts of the stuck owner to end", || {
                Ok(!running(new) && before.values().all(|process| !running(process.0)))
            })?;
            // 10 s for the watch and 4 s for the hosts, not the patience of a host that waits
            // for an owner which never takes its connection.
            eprintln!("the new host ended after {:?}", hung.elapsed());
            ensure_that(
                hung.elapsed().as_secs() < 17,
                "the new host was not let go of",
            )
        });
        drop(std::fs::remove_file(&starts));
        let applied = apply.join().map_err(|_| anyhow::anyhow!("apply thread"))?;
        ended.map(|()| applied)
    })?;

    refused(applied, "the owner made no progress for 10 s")?;
    live.change(&layout)?;
    drop(main.stop());
    println!("a loop stuck while every host restarts lets go of the new ones: passed");
    Ok(())
}

/// Removing a host writes its plan away from the loop: while the disk hangs there, `apply` is
/// refused with every host running. Before that, a replacement
/// that went through leaves the loop unwatched.
pub(super) fn a_record_that_hangs_on_a_removal_stops_nothing() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let (shim, held) = stuck(&main)?;
    let mut layout = Layout::new(&HOSTS, false);
    layout.parts.push(sink());
    main.prepare(&net, &layout)?;
    main.apply_under(&[("LD_PRELOAD", &shim), ("STUCK", &held)])?;
    net.events.grows(&ALL, 3)?;
    layout.part("source").settings.revision += 1;
    live.change(&layout)?;
    let after = live.processes()?;
    std::fs::write(&held, "")?;
    std::thread::sleep(std::time::Duration::from_secs(13));
    std::fs::remove_file(&held)?;
    live.replaced(&after, &[])?;

    let before = live.processes()?;
    layout.parts.pop();
    main.prepare(&net, &layout)?;
    let record = place(&held, ".record");
    std::fs::write(&record, "")?;
    refused(main.apply(), "the disk does not answer")?;
    ensure_that(
        before.values().all(|process| running(process.0)),
        "a host ended although nothing was to be stopped yet",
    )?;
    std::fs::remove_file(&record)?;
    live.replaced(&before, &[])?;
    drop(main.stop());
    println!("a record that hangs on a removal stops nothing: passed");
    Ok(())
}

/// `reiny stop` is answered and carried out while the write of that plan hangs.
pub(super) fn a_stop_is_answered_while_the_record_of_a_removal_hangs() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let (shim, held) = stuck(&main)?;
    let mut layout = Layout::new(&HOSTS, false);
    layout.parts.push(sink());
    main.prepare(&net, &layout)?;
    main.apply_under(&[("LD_PRELOAD", &shim), ("STUCK", &held)])?;
    net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    layout.parts.pop();
    main.prepare(&net, &layout)?;
    let record = place(&held, ".record");
    std::fs::write(&record, "")?;

    std::thread::scope(|scope| {
        let apply = scope.spawn(|| main.apply());
        std::thread::sleep(std::time::Duration::from_secs(3));
        let asked = std::time::Instant::now();
        let (stopped, hooked) = std::thread::scope(|scope| {
            let stop = scope.spawn(|| main.stop());
            let hooked = wait("every stop hook to begin", || {
                Ok(["source", "receiver", "worker", "beat"]
                    .iter()
                    .all(|component| net.events.stopped(component)))
            })
            .map(|()| asked.elapsed());
            (stop.join(), hooked)
        });
        let stopped = stopped.map_err(|_| anyhow::anyhow!("stop thread"))?;
        let took = asked.elapsed();
        eprintln!(
            "stop hooks had begun after {hooked:?}, `reiny stop` was answered after {took:?}"
        );
        let answered = ensure_that(
            took.as_secs() < 25,
            "the stop was not answered while the disk hung",
        )
        .and_then(|()| match stopped {
            Ok(_) => Ok(()),
            Err(error) if format!("{error:#}").contains("stopped, but") => Ok(()),
            Err(error) => Err(error),
        })
        .and_then(|()| {
            wait("every host to end", || {
                Ok(before.values().all(|process| !running(process.0)))
            })
        });
        drop(std::fs::remove_file(&record));
        let applied = apply.join().map_err(|_| anyhow::anyhow!("apply thread"))?;
        answered?;
        ensure_that(applied.is_err(), "apply was accepted over a stop")
    })?;
    println!("a stop is answered while the record of a removal hangs: passed");
    Ok(())
}

fn ensure_that(holds: bool, otherwise: &str) -> Result<()> {
    ensure!(holds, "{otherwise}");
    Ok(())
}

/// The failure of a host that was asked to stop decides nothing: the replacement goes on,
/// also where every host suspends the deployment.
pub(super) fn an_old_host_that_fails_its_stop_suspends_nothing() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    layout.suspend = HOSTS.to_vec();
    layout.part("source").settings.fail_stop = true;
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    layout.part("source").settings.fail_stop = false;
    layout.part("source").settings.revision += 1;
    live.change(&layout)?;
    live.replaced(&before, &["producer"])?;
    net.events.grows(&ALL, 3)?;
    drop(main.stop());
    println!("an old host that fails its stop suspends nothing: passed");
    Ok(())
}

/// In a replacement of hosts the rename of the record is not waited for: whether it fails or
/// hangs, the hosts that stay run on and the new ones start at once, with and without
/// `suspend_deployment`, also where every host restarts.
pub(super) fn a_record_that_cannot_be_renamed_holds_no_host_back() -> Result<()> {
    // Whether the rename hangs (or fails), whether the hosts suspend, whether all restart.
    for case in [
        (false, false, false),
        (false, true, false),
        (true, false, false),
        (true, true, false),
        (false, false, true),
        (true, false, true),
    ] {
        replace_without_a_record(case)
            .with_context(|| format!("(hangs, suspend, all) {case:?}"))?;
    }
    println!("a record that cannot be renamed holds no host back: passed");
    Ok(())
}

fn replace_without_a_record((hangs, suspend, all): (bool, bool, bool)) -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let (shim, held) = stuck(&main)?;
    let mut layout = Layout::new(&HOSTS, false);
    if suspend {
        layout.suspend = HOSTS.to_vec();
    }
    main.prepare(&net, &layout)?;
    main.apply_under(&[("LD_PRELOAD", &shim), ("STUCK", &held)])?;
    net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    let record = main.root().join(".reiny/prepared.json");
    let old = std::fs::read(&record)?;
    let rename = place(&held, ".rename");
    if hangs {
        std::fs::write(&rename, "")?;
    } else {
        block(&record)?;
    }
    if all {
        layout.parts.push(sink());
    } else {
        layout.part("source").settings.revision += 1;
    }
    main.prepare(&net, &layout)?;

    let asked = std::time::Instant::now();
    let applied = main.apply();
    let took = asked.elapsed();
    let outcome = applied.and_then(|_| {
        ensure!(took.as_secs() < 10, "the new host waited: {took:?}");
        let replaced: &[&str] = if all { &HOSTS } else { &["producer"] };
        live.replaced(&before, replaced)?;
        net.events.grows(&ALL, 3)
    });
    if hangs {
        ensure!(std::fs::read(&record)? == old, "the rename did not hang");
        std::fs::remove_file(&rename)?;
        outcome?;
        wait("the record to be renamed", || {
            Ok(std::fs::read(&record)? != old)
        })?;
    } else {
        outcome?;
    }
    drop(main.stop());
    Ok(())
}

/// A replaced host prepares while the kept ones run and drive: nothing that it sends or
/// calls in `prepare` reaches them.
pub(super) fn a_replacement_sends_nothing_from_prepare() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "main")?;
    let live = Live {
        net: &net,
        deployment: &main,
    };
    let mut layout = Layout::new(&HOSTS, false);
    live.change(&layout)?;
    net.events.grows(&ALL, 3)?;
    let before = live.processes()?;
    let source = &mut layout.part("source").settings;
    source.eager = true;
    let tried: Vec<String> = (source.send.iter().map(|port| format!("eager-send:{port}")))
        .chain(source.call.iter().map(|port| format!("eager-call:{port}")))
        .collect();
    ensure!(!tried.is_empty(), "the replaced component drives nothing");
    live.change(&layout)?;
    live.replaced(&before, &["producer"])?;
    net.events.grows(&ALL, 3)?;
    for counter in &tried {
        ensure!(
            net.events.number("source", counter, "err") == 1
                && net.events.number("source", counter, "ok") == 0,
            "{counter} was not refused"
        );
    }
    let reached = ALL
        .iter()
        .chain(&[("worker", "recv:work"), ("beat", "serve:far")])
        .flat_map(|(component, _)| {
            [
                "recv:data",
                "recv:ack",
                "serve:far",
                "serve:lost",
                "recv:work",
            ]
            .map(|c| (*component, c))
        })
        .filter(|(component, counter)| {
            net.events
                .number(component, &format!("eager-{counter}"), "ok")
                > 0
        })
        .collect::<Vec<_>>();
    ensure!(reached.is_empty(), "reached the running ones: {reached:?}");
    drop(main.stop());
    println!("a replacement sends nothing from prepare: passed");
    Ok(())
}
