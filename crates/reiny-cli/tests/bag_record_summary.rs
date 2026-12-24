//! What `reiny bag record` leaves and says at its end.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

use prost::Message;
use reiny_engine_zenoh::zenoh::{self, Wait};

const BIN: &str = env!("CARGO_BIN_EXE_reiny");
const KEY: &str = "reiny/v3/lab/ctrl/@out/probe/bag.Probe";
const STOP: &str = "reiny/v3/lab/bag/@stop";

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

/// A launch with one publisher, which a recorder records.
struct Launch {
    fabric: zenoh::Session,
    endpoint: String,
    fingerprint: u64,
    dir: tempfile::TempDir,
    bindings: PathBuf,
    _token: zenoh::liveliness::LivelinessToken,
}

impl Launch {
    fn new() -> Self {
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
        let dir = tempfile::tempdir().expect("dir");
        let bindings = dir.path().join("bindings.json");
        std::fs::write(
            &bindings,
            r#"{"version":3,"namespace":"bag","endpoint_namespace":"bag","outputs":{},
                "inputs":{"probe":{"contract":{"type":"bag.Probe"},
                                   "sources":[{"namespace":"ctrl","port":"probe"}]}}}"#,
        )
        .expect("bindings");
        let token = fabric
            .liveliness()
            .declare_token(KEY)
            .wait()
            .expect("token");
        let schema = format!("{KEY}/@schema/bag.Probe");
        let reply_key = schema.clone();
        fabric
            .declare_queryable(schema)
            .callback(move |query| {
                query.reply(reply_key.clone(), descriptor()).wait().unwrap();
            })
            .background()
            .wait()
            .expect("schema");
        Self {
            fabric,
            endpoint,
            fingerprint,
            dir,
            bindings,
            _token: token,
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// Start a recorder into `out`, with `more` arguments and `env`, and wait until it is ready.
    fn record(&self, out: &Path, more: &[&str], env: &[(&str, &Path)]) -> Child {
        let (up, ready) = std::sync::mpsc::channel();
        let _ready = self
            .fabric
            .liveliness()
            .declare_subscriber("reiny/v3/lab/bag/@ready")
            .history(true)
            .callback(move |_| {
                let _ = up.send(());
            })
            .wait()
            .expect("readiness");
        let recorder = Command::new(BIN)
            .args(["bag", "record", "--domain", "lab", "--zenoh-mode", "client"])
            .args(["--connect", &self.endpoint])
            .args(more)
            .arg("--module-bindings")
            .arg(&self.bindings)
            .arg("--out")
            .arg(out)
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn record");
        ready
            .recv_timeout(Duration::from_secs(10))
            .expect("the recorder is ready");
        // Readiness can overtake the subscription on its way here.
        std::thread::sleep(Duration::from_millis(300));
        recorder
    }

    /// Publish `good` samples and `refused` ones (of another schema).
    fn publish(&self, good: u32, refused: u32) {
        for seq in 0..good + refused {
            let fingerprint = if seq < good {
                self.fingerprint
            } else {
                !self.fingerprint
            };
            self.fabric
                .put(KEY, Probe { seq }.encode_to_vec())
                .attachment(fingerprint.to_le_bytes().to_vec())
                .congestion_control(zenoh::qos::CongestionControl::Block)
                .wait()
                .expect("put");
        }
    }

    /// What the owner of a deployment sends to end a module.
    fn stop(&self) {
        let replies = self.fabric.get(STOP).wait().expect("stop");
        replies.recv().expect("an answer to the stop");
    }
}

fn last_line(output: &Output) -> String {
    let said = String::from_utf8_lossy(&output.stdout);
    said.lines().last().unwrap_or_default().to_owned()
}

fn record_two_seconds(good: u32, refused: u32) -> Output {
    let launch = Launch::new();
    let recorder = launch.record(&launch.path("run.mcap"), &["--duration", "2"], &[]);
    launch.publish(good, refused);
    recorder.wait_with_output().expect("record")
}

#[test]
fn a_complete_recording_says_that_nothing_was_dropped() {
    let output = record_two_seconds(5, 0);
    let line = last_line(&output);
    assert!(line.ends_with("— 5 messages, 0 dropped"), "{line}");
    assert!(output.status.success(), "{:?}", output.status);
}

/// A sample of another schema arrives and is not written.
#[test]
fn what_reached_the_recorder_and_is_not_in_the_file_is_counted() {
    let output = record_two_seconds(5, 2);
    let line = last_line(&output);
    assert!(
        line.ends_with("— complete file, 2 samples lost (5 messages written)"),
        "{line}"
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error
            .lines()
            .last()
            .is_some_and(|line| line.starts_with("complete file, 2 samples lost")),
        "{error}"
    );
    assert_eq!(
        output.status.code(),
        Some(1),
        "a recording with a hole is not a success"
    );
}

/// What still waits in the recorder when it is told to stop is written, not counted as lost.
#[test]
fn a_stop_under_load_loses_nothing() {
    let launch = Launch::new();
    let recorder = launch.record(&launch.path("run.mcap"), &[], &[]);
    launch.publish(3_000, 0);
    launch.stop();
    let output = recorder.wait_with_output().expect("record");
    let line = last_line(&output);
    assert!(line.ends_with(" messages, 0 dropped"), "{line}");
    assert!(output.status.success(), "{:?}", output.status);
}

#[cfg(target_os = "linux")]
#[test]
fn a_file_that_could_not_be_written_is_called_incomplete() {
    let launch = Launch::new();
    let recorder = launch.record(Path::new("/dev/full"), &["--duration", "1"], &[]);
    launch.publish(5, 0);
    let output = recorder.wait_with_output().expect("record");
    let line = last_line(&output);
    assert!(line.contains("— incomplete file"), "{line}: {output:?}");
    assert_eq!(output.status.code(), Some(1));
}
