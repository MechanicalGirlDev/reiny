//! `reiny bag record` and the publishers it has not seen yet when it starts.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use prost::Message;
use reiny_engine_zenoh::zenoh::{self, Wait};

const BIN: &str = env!("CARGO_BIN_EXE_reiny");
const FIRST: &str = "reiny/v3/lab/ctrl/@out/probe/bag.Probe";
const SECOND: &str = "reiny/v3/lab/imu/@out/probe/bag.Probe";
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

/// A router that the recorder connects to; its publishers appear when a test says so.
struct Fabric {
    session: zenoh::Session,
    endpoint: String,
    dir: tempfile::TempDir,
    bindings: PathBuf,
}

impl Fabric {
    /// Bindings of one input that reads from `sources`.
    fn new(sources: &[&str]) -> Self {
        let mut config = zenoh::Config::default();
        for (k, v) in [
            ("listen/endpoints", "[\"tcp/127.0.0.1:0\"]"),
            ("scouting/multicast/enabled", "false"),
        ] {
            config.insert_json5(k, v).expect("zenoh config");
        }
        let session = zenoh::open(config).wait().expect("fabric session");
        let endpoint = session
            .info()
            .locators()
            .wait()
            .into_iter()
            .map(|locator| locator.to_string())
            .find(|locator| locator.starts_with("tcp/127.0.0.1:"))
            .expect("loopback locator");
        let dir = tempfile::tempdir().expect("dir");
        let bindings = dir.path().join("bindings.json");
        let sources: Vec<_> = sources
            .iter()
            .map(|namespace| format!(r#"{{"namespace":"{namespace}","port":"probe"}}"#))
            .collect();
        std::fs::write(
            &bindings,
            format!(
                r#"{{"version":3,"namespace":"bag","endpoint_namespace":"bag","outputs":{{}},
                    "inputs":{{"probe":{{"contract":{{"type":"bag.Probe"}},"sources":[{}]}}}}}}"#,
                sources.join(",")
            ),
        )
        .expect("bindings");
        Self {
            session,
            endpoint,
            dir,
            bindings,
        }
    }

    /// The publisher of `key` can be seen from now on.
    fn announce(&self, key: &'static str) {
        let schema = format!("{key}/@schema/bag.Probe");
        let reply_key = schema.clone();
        self.session
            .declare_queryable(schema)
            .callback(move |query| {
                query.reply(reply_key.clone(), descriptor()).wait().unwrap();
            })
            .background()
            .wait()
            .expect("schema");
    }

    fn publish(&self, key: &str, seq: u32) {
        let fingerprint = reiny_build::message_fingerprint(&descriptor(), "bag.Probe")
            .unwrap()
            .unwrap();
        self.session
            .put(key, Probe { seq }.encode_to_vec())
            .attachment(fingerprint.to_le_bytes().to_vec())
            .congestion_control(zenoh::qos::CongestionControl::Block)
            .wait()
            .expect("put");
    }

    fn out(&self) -> PathBuf {
        self.dir.path().join("run.mcap")
    }

    fn record(&self) -> Recorder {
        self.record_with(&["--zenoh-mode", "client", "--connect", &self.endpoint])
    }

    /// A recorder that reaches the router as `link` says.
    fn record_with(&self, link: &[&str]) -> Recorder {
        let child = Command::new(BIN)
            .args(["bag", "record", "--domain", "lab", "--duration", "60"])
            .args(link)
            .arg("--module-bindings")
            .arg(&self.bindings)
            .arg("--out")
            .arg(self.out())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn record");
        Recorder(Some(child))
    }

    /// Wait until the recorder says it is ready.
    fn wait_ready(&self) {
        let (up, ready) = std::sync::mpsc::channel();
        let _ready = self
            .session
            .liveliness()
            .declare_subscriber("reiny/v3/lab/bag/@ready")
            .history(true)
            .callback(move |_| {
                let _ = up.send(());
            })
            .wait()
            .expect("readiness");
        ready
            .recv_timeout(Duration::from_secs(10))
            .expect("the recorder is ready");
        // Readiness can overtake the subscription on its way here.
        std::thread::sleep(Duration::from_millis(300));
    }

    /// What `reiny stop` sends to the module, until the recorder answers.
    fn stop(&self) {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let replies = self.session.get(STOP).wait().expect("stop");
            if replies
                .recv_timeout(Duration::from_millis(500))
                .is_ok_and(|reply| reply.is_some())
            {
                return;
            }
            assert!(Instant::now() < deadline, "the stop is not answered");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// Killed if a test fails before it has ended.
struct Recorder(Option<Child>);

impl Recorder {
    fn running(&mut self) -> bool {
        let child = self.0.as_mut().expect("child");
        child.try_wait().expect("record").is_none()
    }

    fn id(&self) -> u32 {
        self.0.as_ref().expect("child").id()
    }

    /// The output of a recorder that has to end within `limit`.
    fn finish(mut self, limit: Duration) -> Output {
        let deadline = Instant::now() + limit;
        while self.running() {
            assert!(Instant::now() < deadline, "the recorder is still there");
            std::thread::sleep(Duration::from_millis(10));
        }
        let child = self.0.take().expect("child");
        child.wait_with_output().expect("record")
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn last_line(said: &[u8]) -> String {
    let said = String::from_utf8_lossy(said);
    said.lines().last().unwrap_or_default().to_owned()
}

#[test]
fn a_publisher_seen_late_is_recorded() {
    let fabric = Fabric::new(&["ctrl"]);
    let mut recorder = fabric.record();
    std::thread::sleep(Duration::from_millis(1_500));
    assert!(recorder.running(), "it did not wait for the publisher");
    fabric.announce(FIRST);
    fabric.wait_ready();
    for seq in 0..3 {
        fabric.publish(FIRST, seq);
    }
    fabric.stop();
    let output = recorder.finish(Duration::from_secs(10));
    let line = last_line(&output.stdout);
    assert!(line.ends_with("— 3 messages, 0 dropped"), "{output:?}");
    assert!(output.status.success(), "{output:?}");
}

/// As a module of a deployment is started: the engine and its settings, no other fabric flag.
#[test]
fn a_recorder_given_the_engine_settings_of_a_deployment_waits_too() {
    let fabric = Fabric::new(&["ctrl"]);
    let settings = fabric.dir.path().join("engine.json");
    std::fs::write(
        &settings,
        format!(
            r#"{{"mode":"client","connect":{{"endpoints":["{}"]}},"scouting":{{"multicast":{{"enabled":false}}}}}}"#,
            fabric.endpoint
        ),
    )
    .expect("settings");
    let settings = settings.to_str().expect("path");
    let mut recorder = fabric.record_with(&["--engine", "zenoh", "--engine-config", settings]);
    std::thread::sleep(Duration::from_millis(1_500));
    assert!(recorder.running(), "it did not wait for the publisher");
    fabric.announce(FIRST);
    fabric.wait_ready();
    fabric.publish(FIRST, 0);
    fabric.stop();
    let output = recorder.finish(Duration::from_secs(10));
    let line = last_line(&output.stdout);
    assert!(line.ends_with("— 1 messages, 0 dropped"), "{output:?}");
    assert!(output.status.success(), "{output:?}");
}

#[test]
fn every_declared_publisher_is_waited_for() {
    let fabric = Fabric::new(&["ctrl", "imu"]);
    fabric.announce(FIRST);
    let mut recorder = fabric.record();
    std::thread::sleep(Duration::from_millis(1_500));
    assert!(recorder.running(), "it did not wait for the second one");
    assert!(!fabric.out().exists(), "it began with one of the two");
    fabric.announce(SECOND);
    fabric.wait_ready();
    fabric.publish(FIRST, 0);
    fabric.publish(SECOND, 1);
    fabric.stop();
    let output = recorder.finish(Duration::from_secs(10));
    let line = last_line(&output.stdout);
    assert!(line.ends_with("— 2 messages, 0 dropped"), "{output:?}");
}

#[test]
fn a_publisher_that_never_comes_ends_the_recorder_after_five_seconds() {
    let fabric = Fabric::new(&["ctrl", "imu"]);
    fabric.announce(FIRST);
    let started = Instant::now();
    let output = fabric.record().finish(Duration::from_secs(20));
    let took = started.elapsed();
    assert!(took >= Duration::from_secs(5), "{took:?}: {output:?}");
    assert!(took < Duration::from_secs(9), "{took:?}");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(
        last_line(&output.stderr),
        format!("no descriptor for declared endpoint {SECOND}")
    );
    assert!(!fabric.out().exists());
}

/// The first answer may take longer than the asking again does, as it could before.
#[test]
fn a_first_answer_that_is_slow_is_still_taken() {
    let fabric = Fabric::new(&["ctrl"]);
    let schema = format!("{FIRST}/@schema/bag.Probe");
    let reply_key = schema.clone();
    fabric
        .session
        .declare_queryable(schema)
        .callback(move |query| {
            let reply_key = reply_key.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_secs(6));
                query.reply(reply_key, descriptor()).wait().unwrap();
            });
        })
        .background()
        .wait()
        .expect("schema");
    let recorder = fabric.record();
    fabric.wait_ready();
    fabric.stop();
    let output = recorder.finish(Duration::from_secs(10));
    assert!(output.status.success(), "{output:?}");
}

/// Ctrl+C, SIGTERM and the stop of the module, while no publisher is there and while one does
/// not answer.
#[cfg(unix)]
#[test]
fn a_stop_during_the_wait_ends_the_recorder() {
    use std::os::unix::process::ExitStatusExt;

    for hung in [false, true] {
        for how in ["-INT", "-TERM", "bus"] {
            let fabric = Fabric::new(&["ctrl"]);
            let held = Arc::new(Mutex::new(Vec::new()));
            if hung {
                let held = Arc::clone(&held);
                fabric
                    .session
                    .declare_queryable(format!("{FIRST}/@schema/bag.Probe"))
                    .callback(move |query| held.lock().unwrap().push(query))
                    .background()
                    .wait()
                    .expect("schema");
            }
            let mut recorder = fabric.record();
            std::thread::sleep(Duration::from_millis(1_500));
            assert!(recorder.running(), "{how} hung={hung}: it did not wait");
            let asked = Instant::now();
            if how == "bus" {
                fabric.stop();
            } else {
                let sent = Command::new("kill")
                    .args([how, &recorder.id().to_string()])
                    .status()
                    .expect("kill");
                assert!(sent.success());
            }
            let output = recorder.finish(Duration::from_secs(10));
            let took = asked.elapsed();
            assert!(
                took < Duration::from_millis(1_500),
                "{how} hung={hung}: {took:?}"
            );
            match how {
                "-INT" => assert_eq!(output.status.code(), Some(130), "{output:?}"),
                "-TERM" => assert_eq!(output.status.signal(), Some(15), "{output:?}"),
                _ => assert!(output.status.success(), "{output:?}"),
            }
            let said = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(
                said.contains("stopped before recording; no file written"),
                "{how} hung={hung}: {said}"
            );
            assert!(!fabric.out().exists());
        }
    }
}
