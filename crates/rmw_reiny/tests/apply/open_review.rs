//! Regression probes for open-topic delivery, graph scope, and wire metadata.

use std::time::Duration;

use prost::Message;
use reiny_engine_zenoh::zenoh::Wait;
use serde_json::json;

use crate::deployment::{Deployment, TEXT, fingerprint, module};

const OPEN: (&str, &str) = ("undeclared_topics", "open");

#[test]
#[ignore = "needs ROS 2"]
fn intra_process_open_publish_reaches_local_and_remote_once() {
    let d = Deployment::start(&[
        module("intra", "cpp", "open_intra").call(OPEN.0, OPEN.1),
        module("remote", "py", "scan_sink").call(OPEN.0, OPEN.1),
    ]);
    wait_for_port(&d, "remote", "@in/.scan", "@sub");
    d.open_the_gate();
    d.eventually("local received final message 50", || {
        d.notes("intra", "heard").iter().any(|n| n == "50")
    });
    d.eventually("remote received final message 50", || {
        d.notes("remote", "heard").iter().any(|n| n == "50")
    });
    assert!(d.stop(&["intra", "remote"]).0.status.success());
    let expected: Vec<_> = (1..=50).collect();
    for (subscriber, log) in [
        ("intra", "heard"),
        ("intra", "also_heard"),
        ("remote", "heard"),
    ] {
        let mut values: Vec<u32> = d
            .notes(subscriber, log)
            .iter()
            .map(|line| line.parse().unwrap())
            .collect();
        values.sort_unstable();
        assert_eq!(
            values,
            expected,
            "{subscriber}:{log} did not receive each message exactly once ({} received)",
            values.len()
        );
    }
}

#[test]
#[ignore = "needs ROS 2"]
fn declared_topic_info_does_not_list_a_remote_open_publisher() {
    let d = Deployment::start(&[
        module("wired", "native", "talk").talks(),
        module("unwired", "py", "talk").call(OPEN.0, OPEN.1),
        module("strict", "py", "declared_info").input("text", TEXT, &["wired"]),
    ]);
    d.eventually("strict observer has seen the remote open endpoint", || {
        !d.notes("strict", "graph_info").is_empty()
    });
    let got: serde_json::Value = serde_json::from_str(&d.notes("strict", "graph_info")[0]).unwrap();
    assert_eq!(
        got,
        json!([[], ["strict"]]),
        "endpoint info for the declared topic included a remote endpoint"
    );
}

#[test]
#[ignore = "needs ROS 2"]
fn an_open_subscription_can_ignore_its_own_process() {
    let d = Deployment::start(&[module("ignore", "cpp", "open_ignore").call(OPEN.0, OPEN.1)]);
    wait_for_port(&d, "ignore", "@in/.scan", "@sub");
    d.open_the_gate();
    d.eventually("local publication reached the bus", || {
        d.published().iter().any(|key| key == "ignore/.scan")
    });
    inject_pair(
        &d,
        [("remote", fingerprint(TEXT)), ("fence", fingerprint(TEXT))],
    );
    d.eventually("ignore-local received the remote fence", || {
        d.notes("ignore", "heard").iter().any(|s| s == "fence")
    });
    assert_eq!(
        d.notes("ignore", "heard"),
        ["remote", "fence"],
        "ignore-local delivered its own sample"
    );
}

#[test]
#[ignore = "needs ROS 2"]
fn open_stream_rejects_a_wrong_fingerprint_and_warns_once() {
    let d = Deployment::start(&[module("reader", "py", "scan_sink").call(OPEN.0, OPEN.1)]);
    wait_for_port(&d, "reader", "@in/.scan", "@sub");
    let right = fingerprint(TEXT);
    inject_pair(
        &d,
        [
            ("wrong", right ^ 1),
            ("wrong again", right ^ 1),
            ("fence", right),
        ],
    );
    d.eventually("the valid fingerprint arrived", || {
        d.notes("reader", "heard").iter().any(|s| s == "fence")
    });
    assert_eq!(
        d.notes("reader", "heard"),
        ["fence"],
        "open reader delivered a sample with the wrong fingerprint"
    );
    let warning = "dropping samples of another schema on this open topic";
    d.eventually("a wrong fingerprint was logged", || {
        d.logs().contains(warning)
    });
    assert!(d.stop(&["reader"]).0.status.success());
    assert_eq!(
        d.logs().matches(warning).count(),
        1,
        "the open-topic warning was not emitted once"
    );
}

#[test]
#[ignore = "needs ROS 2"]
fn open_endpoints_advertise_schema_and_both_presence_keys() {
    let d = Deployment::start(&[module("peer", "py", "open_exchange").call(OPEN.0, OPEN.1)]);
    d.eventually("both open handles were created", || {
        !d.notes("peer", "open_ready").is_empty()
    });
    // The handles are announced before the application writes its marker.
    wait_for_port(&d, "peer", "@out/.robot1.scan", "");
    wait_for_port(&d, "peer", "@in/.robot1.scan", "@sub");
    for port in ["@out/.robot1.scan", "@in/.robot1.scan"] {
        let descriptor = schema(&d, "peer", port);
        assert_eq!(
            reiny_build::message_fingerprint(&descriptor, TEXT).unwrap(),
            Some(fingerprint(TEXT)),
            "{port}"
        );
    }
}

#[test]
#[ignore = "needs ROS 2"]
fn open_qos_refusals_name_the_reason_for_both_endpoints() {
    let d = Deployment::start(&[module("qos", "py", "open_qos").call(OPEN.0, OPEN.1)]);
    d.eventually("volatile endpoints work after the refusals", || {
        !d.notes("qos", "open_ready").is_empty()
    });
    let logs = d.logs();
    for (operation, option) in [
        ("publisher", "retention: last"),
        ("subscription", "replay: last"),
    ] {
        assert!(
            logs.lines().any(|line| line
                .contains(&format!("rmw_create_{operation}: open topic `/scan`:"))
                && line.contains("open topics are volatile")
                && line.contains(option)),
            "missing open {operation} retention refusal: {logs}"
        );
        assert!(
            logs.lines().any(|line| line.contains(&format!(
                "rmw_create_{operation}: open topic `/scan`: a finite deadline is not supported"
            ))),
            "missing open {operation} deadline refusal: {logs}"
        );
    }
}

fn key(d: &Deployment, module: &str, port: &str, facet: &str) -> String {
    let tail = if facet.is_empty() {
        String::new()
    } else {
        format!("/{facet}")
    };
    format!("reiny/v3/{0}/{0}/{module}/{port}/{TEXT}{tail}", d.name)
}

fn schema(d: &Deployment, module: &str, port: &str) -> Vec<u8> {
    let key = key(d, module, port, &format!("@schema/{TEXT}"));
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    loop {
        let replies = d
            .router()
            .get(key.clone())
            .timeout(Duration::from_millis(250))
            .wait()
            .unwrap();
        if let Ok(reply) = replies.recv()
            && let Ok(sample) = reply.result()
        {
            return sample.payload().to_bytes().into_owned();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "open endpoint did not answer schema query: {key}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_port(d: &Deployment, module: &str, port: &str, facet: &str) {
    let key = key(d, module, port, facet);
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    loop {
        let replies = d
            .router()
            .liveliness()
            .get(key.clone())
            .timeout(Duration::from_millis(250))
            .wait()
            .unwrap();
        if replies.recv().is_ok_and(|reply| reply.result().is_ok()) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "missing presence for {port}: {key}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct ScanText {
    #[prost(string, tag = "1")]
    data: String,
}

fn inject_pair<const N: usize>(d: &Deployment, samples: [(&str, u64); N]) {
    let publisher = d
        .router()
        .declare_publisher(key(d, "fixture", "@out/.scan", ""))
        .wait()
        .unwrap();
    for (data, fingerprint) in samples {
        publisher
            .put(
                ScanText {
                    data: data.to_owned(),
                }
                .encode_to_vec(),
            )
            .attachment(fingerprint.to_le_bytes())
            .wait()
            .unwrap();
    }
}
