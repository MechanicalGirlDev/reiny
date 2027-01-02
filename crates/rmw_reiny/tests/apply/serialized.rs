//! Serialized buffers from the installed Fast DDS RMW and generic rclcpp endpoints.

use std::io::Write as _;
use std::process::{Command, Stdio};

use crate::deployment::{Deployment, TEXT, built, module};

#[test]
#[ignore = "needs ROS 2"]
fn fast_dds_cdr_interoperates_in_both_directions() {
    let run = |rmw: &str, input: &str| {
        let path = std::env::var("LD_LIBRARY_PATH").unwrap_or_default();
        let mut process = Command::new("python3")
            .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/nodes/cdr.py"))
            .env("LD_LIBRARY_PATH", format!("{}:{path}", built().display()))
            .env("RMW_IMPLEMENTATION", rmw)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        process
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let output = process.wait_with_output().unwrap();
        assert!(output.status.success(), "{rmw}: {}", output.status);
        String::from_utf8(output.stdout).unwrap()
    };
    let fast = run("rmw_fastrtps_cpp", "");
    let ours = run("rmw_reiny", &fast);
    run("rmw_fastrtps_cpp", &ours);
}

#[test]
#[ignore = "needs ROS 2"]
fn generic_endpoints_exchange_values_and_metadata() {
    let deployment = Deployment::start(&[
        module("writer", "cpp", "generic_talk").output("text", TEXT),
        module("reader", "cpp", "generic_listen").input("text", TEXT, &["writer"]),
    ]);
    deployment.eventually("five generic samples", || {
        deployment.notes("reader", "heard").len() >= 5
    });
    let heard = deployment.notes("reader", "heard");
    let heard = &heard[..5];
    deployment.eventually("the matching send log", || {
        deployment.notes("writer", "sent").contains(&heard[4])
    });
    let sent = deployment.notes("writer", "sent");
    assert!(heard.iter().all(|value| sent.contains(value)), "{heard:?}");
    let first = sent.iter().position(|value| value == &heard[0]).unwrap();
    assert_eq!(&sent[first..first + heard.len()], heard);
}
