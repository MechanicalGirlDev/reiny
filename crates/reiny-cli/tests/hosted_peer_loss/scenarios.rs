//! What the kept hosts do while a peer is away and after it is back.

use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};

use super::fixture::{CONSUMER, Deployment, HOSTS, Net, PRODUCER, STEADY, rss_kib, signal, wait};

/// Flows that never touch `source`, so they must go on whatever happens to it.
const KEPT: [(&str, &str); 7] = [
    ("receiver", "send:ack"),
    ("receiver", "call:far"),
    ("receiver", "serve:near"),
    ("worker", "send:work"),
    ("worker", "recv:beat"),
    ("worker", "recv:ack"),
    ("beat", "recv:work"),
];
const FROM_SOURCE: [(&str, &str); 2] = [("receiver", "recv:data"), ("receiver", "call:lost")];
const TO_SOURCE: (&str, &str) = ("source", "recv:ack");
/// The longest pause tolerated in a kept flow.
const LONGEST_STALL: Duration = Duration::from_secs(3);
/// One warning per source is expected; a warning per sample would exceed this at once.
const LOG_GROWTH: u64 = 16 * 1024;
/// What a kept host may grow while the peer is away. Normal growth stays below 1 MiB, and
/// 1 MiB lost with every failed call passes this within the shortest absence.
const RSS_GROWTH_KIB: u64 = 8 * 1024;

fn setting(name: &str, default: u64) -> Result<u64> {
    std::env::var(name).map_or(Ok(default), |text| Ok(text.parse()?))
}

fn away() -> Result<Duration> {
    Ok(Duration::from_secs(setting("REINY_PEER_LOSS_SECS", 3)?))
}

fn all_flows(net: &Net) -> Result<()> {
    let flows: Vec<_> = KEPT
        .iter()
        .chain(&FROM_SOURCE)
        .chain(&[TO_SOURCE])
        .copied()
        .collect();
    net.events.grows(&flows, 5).inspect_err(|_| net.dump())
}

/// The two kept hosts, `consumer` first.
struct Kept {
    pids: Vec<u64>,
    rss: Vec<u64>,
    log: Vec<u64>,
}

impl Kept {
    fn now(net: &Net, deployment: &Deployment) -> Result<Self> {
        let status = deployment.status()?;
        let pids = [CONSUMER, STEADY]
            .iter()
            .map(|host| {
                ensure!(
                    status["component_hosts"][host]["phase"] == "running"
                        && status["component_hosts"][host]["error"].is_null(),
                    "{host} is not running: {status}\n{}",
                    deployment.log_tail(host)
                );
                status["component_hosts"][host]["pid"]
                    .as_u64()
                    .with_context(|| format!("{host} has no process: {status}"))
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            net.events.pid("receiver") == Some(pids[0])
                && net.events.pid("worker") == Some(pids[0])
                && net.events.pid("beat") == Some(pids[1]),
            "a component reports from another process"
        );
        Ok(Self {
            rss: pids
                .iter()
                .map(|pid| rss_kib(*pid))
                .collect::<Result<_>>()?,
            log: [CONSUMER, STEADY]
                .iter()
                .map(|host| deployment.log_bytes(host))
                .collect::<Result<_>>()?,
            pids,
        })
    }
}

/// Watch the kept hosts for as long as the peer stays away and print one row of numbers.
fn absent(net: &Net, deployment: &Deployment, case: &str) -> Result<()> {
    // Lets data already on the way, and a call already waiting, finish.
    std::thread::sleep(Duration::from_secs(2));
    let before = Kept::now(net, deployment)?;
    let read =
        |(component, counter): &(&str, &str), field| net.events.number(component, counter, field);
    let data = read(&FROM_SOURCE[0], "ok");
    let calls = read(&FROM_SOURCE[1], "ok");
    let failed = read(&FROM_SOURCE[1], "err");
    let mut seen: Vec<_> = KEPT
        .iter()
        .map(|flow| (read(flow, "ok"), Instant::now(), Duration::ZERO))
        .collect();
    let errors: u64 = KEPT.iter().map(|flow| read(flow, "err")).sum();
    let end = Instant::now() + away()?;
    let mut peak = before.rss[0];
    while Instant::now() < end {
        std::thread::sleep(Duration::from_millis(100));
        for (flow, (count, since, longest)) in KEPT.iter().zip(&mut seen) {
            let now = read(flow, "ok");
            *longest = (*longest).max(since.elapsed());
            if now > *count {
                *count = now;
                *since = Instant::now();
            }
        }
        peak = peak.max(rss_kib(before.pids[0])?);
    }
    let after = Kept::now(net, deployment)?;
    let (stalled, stall) = KEPT
        .iter()
        .zip(&seen)
        .map(|(flow, (_, _, longest))| (flow, *longest))
        .max_by_key(|(_, longest)| *longest)
        .unwrap_or((&KEPT[0], Duration::ZERO));
    println!(
        "OBS case={case} away_s={} pid={:?}->{:?} rss_kib={:?}->{:?} consumer_peak={peak} log_bytes={:?}->{:?} \
         longest_stall_ms={} ({stalled:?}) data={} lost_ok={} lost_err={} last_error={:?}",
        away()?.as_secs(),
        before.pids,
        after.pids,
        before.rss,
        after.rss,
        before.log,
        after.log,
        stall.as_millis(),
        read(&FROM_SOURCE[0], "ok") - data,
        read(&FROM_SOURCE[1], "ok") - calls,
        read(&FROM_SOURCE[1], "err") - failed,
        net.events.detail("receiver", "call:lost"),
    );
    ensure!(before.pids == after.pids, "a kept host changed its process");
    ensure!(stall < LONGEST_STALL, "{stalled:?} stalled for {stall:?}");
    ensure!(
        KEPT.iter().map(|flow| read(flow, "err")).sum::<u64>() == errors,
        "a kept flow reported errors"
    );
    ensure!(
        read(&FROM_SOURCE[0], "ok") == data && read(&FROM_SOURCE[1], "ok") == calls,
        "the absent peer still delivers"
    );
    ensure!(
        read(&FROM_SOURCE[1], "err") > failed,
        "calls to the absent peer neither succeed nor fail"
    );
    for (index, host) in [CONSUMER, STEADY].iter().enumerate() {
        ensure!(
            after.rss[index] <= before.rss[index] + RSS_GROWTH_KIB,
            "{host} grew from {} to {} KiB",
            before.rss[index],
            after.rss[index]
        );
        if after.log[index] > before.log[index] {
            println!("LOG case={case} {host}:\n{}", deployment.log_tail(host));
        }
        ensure!(
            after.log[index] - before.log[index] <= LOG_GROWTH,
            "the log of {host} grew:\n{}",
            deployment.log_tail(host)
        );
    }
    Ok(())
}

fn back(net: &Net, deployment: &Deployment, case: &str) -> Result<()> {
    let started = Instant::now();
    all_flows(net)?;
    let kept = Kept::now(net, deployment)?;
    println!(
        "OBS back={case} flows_ms={} pid={:?} rss_kib={:?} log_bytes={:?}",
        started.elapsed().as_millis(),
        kept.pids,
        kept.rss,
        kept.log
    );
    Ok(())
}

fn reaped(net: &Net, deployment: &Deployment, real: &[&str], components: &[&str]) -> Result<()> {
    let status = deployment.stop()?;
    ensure!(status["phase"] == "stopped", "not stopped: {status}");
    for host in real {
        ensure!(
            status["component_hosts"][host]["pid"].is_null()
                && status["component_hosts"][host]["outcome"]["kind"] == "stopped",
            "{host} did not end cleanly: {status}"
        );
    }
    wait("component stop reports", || {
        Ok(components.iter().all(|name| net.events.stopped(name)))
    })
}

pub(super) fn one_owner_loses_a_host() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::start(&net, "main", &HOSTS, false)?;
    all_flows(&net)?;
    let start = Kept::now(&net, &main)?;
    println!(
        "OBS start pid={:?} rss_kib={:?} log_bytes={:?}",
        start.pids, start.rss, start.log
    );

    net.events.exit("source")?;
    wait("the owner to see the exit", || {
        Ok(main.status()?["component_hosts"][PRODUCER]["pid"].is_null())
    })?;
    ensure!(main.status()?["phase"] == "degraded");
    absent(&net, &main, "exit")?;

    let returned = Deployment::start(&net, "returned", &[PRODUCER], false)?;
    back(&net, &main, "exit")?;
    reaped(&net, &returned, &[PRODUCER], &["source"])?;
    absent(&net, &main, "ordered-stop")?;

    let changed = Deployment::start(&net, "changed", &[PRODUCER], true)?;
    // The new schema is refused, and the direction that did not change still works.
    net.events.grows(&[TO_SOURCE], 5)?;
    absent(&net, &main, "other-schema")?;
    let refusal = net.events.detail("receiver", "call:lost");
    ensure!(
        refusal.contains("fingerprint"),
        "unexpected refusal of a call: {refusal}"
    );
    reaped(&net, &changed, &[PRODUCER], &["source"])?;

    let crashing = Deployment::start(&net, "crashing", &[PRODUCER], false)?;
    back(&net, &main, "other-schema")?;
    signal(net.events.process("source")?, "-KILL")?;
    absent(&net, &main, "crash")?;
    drop(crashing);

    let silent = Deployment::start(&net, "silent", &[PRODUCER], false)?;
    back(&net, &main, "crash")?;
    // A peer that keeps its connection but neither reads nor writes, like a cut cable.
    let pid = net.events.process("source")?;
    signal(pid, "-STOP")?;
    let observed = absent(&net, &main, "silent");
    signal(pid, "-CONT")?;
    observed?;
    back(&net, &main, "silent")?;

    // Loss and return over and over, to see whether anything accumulates.
    for cycle in 1..=setting("REINY_PEER_LOSS_CYCLES", 2)? {
        signal(net.events.process("source")?, "-KILL")?;
        wait("the owner to see the crash", || {
            Ok(silent.status()?["component_hosts"][PRODUCER]["pid"].is_null())
        })?;
        silent.apply()?;
        back(&net, &main, &format!("cycle-{cycle}"))?;
    }

    // Removed for good: the kept hosts still hold the old placement entry.
    reaped(&net, &silent, &[PRODUCER], &["source"])?;
    absent(&net, &main, "removed")?;
    reaped(
        &net,
        &main,
        &[CONSUMER, STEADY],
        &["receiver", "worker", "beat"],
    )
}

pub(super) fn either_side_starts_and_stops_first() -> Result<()> {
    for consumer_first in [true, false] {
        let net = Net::new()?;
        let consuming = [CONSUMER, STEADY];
        let (kept, producing) = if consumer_first {
            let kept = Deployment::start(&net, "consuming", &consuming, false)?;
            net.events.grows(&KEPT, 5)?;
            (
                kept,
                Deployment::start(&net, "producing", &[PRODUCER], false)?,
            )
        } else {
            let producing = Deployment::start(&net, "producing", &[PRODUCER], false)?;
            net.events.grows(&[("source", "send:data")], 5)?;
            (
                Deployment::start(&net, "consuming", &consuming, false)?,
                producing,
            )
        };
        all_flows(&net)?;
        println!("OBS start consumer_first={consumer_first}: all flows");
        if consumer_first {
            reaped(&net, &producing, &[PRODUCER], &["source"])?;
            absent(&net, &kept, "producer-stops-first")?;
            reaped(&net, &kept, &consuming, &["receiver", "worker", "beat"])?;
        } else {
            let pid = net.events.pid("source");
            reaped(&net, &kept, &consuming, &["receiver", "worker", "beat"])?;
            std::thread::sleep(away()?);
            net.events.grows(&[("source", "send:data")], 5)?;
            ensure!(net.events.pid("source") == pid, "the producer changed");
            let status = producing.status()?;
            ensure!(
                status["component_hosts"][PRODUCER]["phase"] == "running",
                "the producer host fell over: {status}"
            );
            println!(
                "OBS case=consumer-stops-first away_s={}: producer kept",
                away()?.as_secs()
            );
            reaped(&net, &producing, &[PRODUCER], &["source"])?;
        }
    }
    Ok(())
}
