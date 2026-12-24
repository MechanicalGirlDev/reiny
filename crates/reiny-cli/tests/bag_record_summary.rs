//! `reiny bag record` says at the end how much reached it and is not in the file.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::process::Command;
use std::time::Duration;

use prost::Message;
use reiny_engine_zenoh::zenoh::{self, Wait};

const BIN: &str = env!("CARGO_BIN_EXE_reiny");
const KEY: &str = "reiny/v3/lab/ctrl/@out/probe/bag.Probe";

#[derive(Clone, PartialEq, Message)]
struct Probe {
    #[prost(uint32, tag = "1")]
    seq: u32,
}

fn descriptor() -> Vec<u8> {
    prost_types::FileDescriptorSet {
        file: vec![prost_types::FileDescriptorProto {
            name: Some("bag.proto".into()),
            package: Some("bag".into()),
            syntax: Some("proto3".into()),
            message_type: vec![prost_types::DescriptorProto {
                name: Some("Probe".into()),
                field: vec![prost_types::FieldDescriptorProto {
                    name: Some("seq".into()),
                    number: Some(1),
                    label: Some(prost_types::field_descriptor_proto::Label::Optional as i32),
                    r#type: Some(prost_types::field_descriptor_proto::Type::Uint32 as i32),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// Play a launch with one publisher, record it for two seconds while `good` samples and `refused`
/// ones (of another schema) arrive, and return the recorder's status and its last line.
fn record(good: u32, refused: u32) -> (std::process::ExitStatus, String) {
    let mut config = zenoh::Config::default();
    for (k, v) in [
        ("listen/endpoints", "[\"tcp/127.0.0.1:0\"]"),
        ("scouting/multicast/enabled", "false"),
    ] {
        config.insert_json5(k, v).expect("zenoh config");
    }
    let fabric = zenoh::open(config).wait().expect("fabric session");
    let endpoint = fabric
        .info()
        .locators()
        .wait()
        .into_iter()
        .map(|locator| locator.to_string())
        .find(|locator| locator.starts_with("tcp/127.0.0.1:"))
        .expect("loopback locator");
    let fingerprint = reiny_build::message_fingerprint(&descriptor(), "bag.Probe")
        .unwrap()
        .unwrap();
    let _token = fabric
        .liveliness()
        .declare_token(KEY)
        .wait()
        .expect("token");
    let schema = format!("{KEY}/@schema/bag.Probe");
    let reply_key = schema.clone();
    let _schema = fabric
        .declare_queryable(schema)
        .callback(move |query| {
            query.reply(reply_key.clone(), descriptor()).wait().unwrap();
        })
        .wait()
        .expect("schema");
    let (up, ready) = std::sync::mpsc::channel();
    let _ready = fabric
        .liveliness()
        .declare_subscriber("reiny/v3/lab/bag/@ready")
        .history(true)
        .callback(move |_| {
            let _ = up.send(());
        })
        .wait()
        .expect("readiness");

    let dir = tempfile::tempdir().expect("dir");
    let bindings = dir.path().join("bindings.json");
    std::fs::write(
        &bindings,
        r#"{"version":3,"namespace":"bag","endpoint_namespace":"bag","outputs":{},
            "inputs":{"probe":{"contract":{"type":"bag.Probe"},
                               "sources":[{"namespace":"ctrl","port":"probe"}]}}}"#,
    )
    .expect("bindings");
    let recorder = Command::new(BIN)
        .args(["bag", "record", "--domain", "lab", "--zenoh-mode", "client"])
        .args(["--connect", &endpoint, "--duration", "2"])
        .arg("--module-bindings")
        .arg(&bindings)
        .arg("--out")
        .arg(dir.path().join("run.mcap"))
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("spawn record");
    ready
        .recv_timeout(Duration::from_secs(10))
        .expect("the recorder is ready");
    // Readiness can overtake the subscription on its way here.
    std::thread::sleep(Duration::from_millis(300));
    for seq in 0..good + refused {
        let fingerprint = if seq < good {
            fingerprint
        } else {
            !fingerprint
        };
        fabric
            .put(KEY, Probe { seq }.encode_to_vec())
            .attachment(fingerprint.to_le_bytes().to_vec())
            .wait()
            .expect("put");
    }
    let output = recorder.wait_with_output().expect("record");
    let said = String::from_utf8_lossy(&output.stdout);
    let last = said.lines().last().unwrap_or_default().to_owned();
    (output.status, last)
}

#[test]
fn a_complete_recording_says_that_nothing_was_dropped() {
    let (status, line) = record(5, 0);
    assert!(line.ends_with("— 5 messages, 0 dropped"), "{line}");
    assert!(status.success(), "{status:?}");
}

/// A sample of another schema arrives and is not written.
#[test]
fn what_reached_the_recorder_and_is_not_in_the_file_is_counted() {
    let (status, line) = record(5, 2);
    assert!(line.ends_with("— 5 messages, 2 dropped"), "{line}");
    assert_eq!(
        status.code(),
        Some(1),
        "a recording with a hole is not a success"
    );
}
