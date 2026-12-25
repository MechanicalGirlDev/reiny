//! What `reiny bag record` leaves and says at its end.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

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

    /// The publisher keeps `seq` for whoever comes later, and the recorder asks for it.
    fn keeps_last(&self, seq: u32) {
        let bindings = std::fs::read_to_string(&self.bindings).expect("bindings");
        let last = bindings.replace(
            r#""type":"bag.Probe""#,
            r#""type":"bag.Probe","replay":"last""#,
        );
        assert_ne!(last, bindings);
        std::fs::write(&self.bindings, last).expect("bindings");
        let fingerprint = self.fingerprint.to_le_bytes().to_vec();
        self.fabric
            .declare_queryable(KEY)
            .callback(move |query| {
                query
                    .reply(KEY, Probe { seq }.encode_to_vec())
                    .attachment(fingerprint.clone())
                    .wait()
                    .unwrap();
            })
            .background()
            .wait()
            .expect("the last value");
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// Start a recorder into `out`, with `more` arguments and `env`, and wait until it is ready.
    fn record(&self, out: &Path, more: &[&str], env: &[(&str, &Path)]) -> Child {
        self.record_as(Command::new(BIN), out, more, env)
    }

    /// [`record`](Self::record) with `command` as the program that becomes the recorder.
    fn record_as(
        &self,
        mut command: Command,
        out: &Path,
        more: &[&str],
        env: &[(&str, &Path)],
    ) -> Child {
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
        let recorder = command
            .args(["bag", "record", "--domain", "lab", "--zenoh-mode", "client"])
            .args(["--connect", &self.endpoint])
            .args(more)
            // A test that fails before it reaps its recorder must not leave it running for good.
            .args(if more.contains(&"--duration") {
                &[][..]
            } else {
                &["--duration", "120"]
            })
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

    /// Publish a sample of about `len` bytes. Its first 16 KiB do not compress, so that the disk
    /// is written to for every such sample.
    fn publish_large(&self, seq: u32, len: usize) {
        let mut payload = Probe { seq }.encode_to_vec();
        let mut filler = vec![0_u8; len];
        let mut state = u64::from(seq) + 1;
        for byte in filler.iter_mut().take(16 << 10) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *byte = state.to_le_bytes()[0];
        }
        prost::encoding::bytes::encode(2, &filler, &mut payload);
        self.fabric
            .put(KEY, payload)
            .attachment(self.fingerprint.to_le_bytes().to_vec())
            .congestion_control(zenoh::qos::CongestionControl::Block)
            .wait()
            .expect("put");
    }

    /// What the owner of a deployment sends to end a module. The answer comes over the same
    /// thread as the samples, so it says that the recorder still receives.
    fn stop(&self) {
        let replies = self.fabric.get(STOP).wait().expect("stop");
        replies
            .recv_timeout(Duration::from_secs(5))
            .expect("the stop")
            .expect("an answer to the stop within 5 s");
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
    assert!(line.ends_with("— 3000 messages, 0 dropped"), "{line}");
    assert!(output.status.success(), "{:?}", output.status);
    let order: Vec<u32> = recorded(&launch.path("run.mcap"))
        .into_iter()
        .map(|(seq, _)| seq)
        .collect();
    assert_eq!(order, (0..3_000).collect::<Vec<_>>());
}

/// `(seq, log time in unix ns)` of every message of the file, in the order of the file.
fn recorded(file: &Path) -> Vec<(u32, u64)> {
    let bytes = std::fs::read(file).expect("the recording");
    mcap::MessageStream::new(&bytes)
        .expect("mcap")
        .map(|message| {
            let message = message.expect("message");
            let probe = Probe::decode(&*message.data).expect("probe");
            (probe.seq, message.log_time)
        })
        .collect()
}

fn unix_nanos() -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock");
    u64::try_from(now.as_nanos()).expect("clock")
}

/// Under a deployment the recorder is started again with the same `--out`.
#[test]
fn a_deployment_does_not_overwrite_an_earlier_recording() {
    let launch = Launch::new();
    let out = launch.path("run.mcap");
    let report = launch.path("report.json");
    std::fs::write(&out, "the first").expect("earlier recording");
    std::fs::write(launch.path("run.1.mcap"), "older still").expect("earlier recording");
    let recorder = launch.record(
        &out,
        &["--duration", "1"],
        &[("REINY_MODULE_REPORT", &report)],
    );
    let output = recorder.wait_with_output().expect("record");
    assert!(output.status.success(), "{output:?}");
    let kept = |name: &str| std::fs::read(launch.path(name)).unwrap_or_default();
    assert_eq!(kept("run.1.mcap"), b"older still");
    assert_eq!(kept("run.2.mcap"), b"the first");
    assert!(kept("run.mcap").starts_with(b"\x89MCAP"));
}

/// The same without a deployment: nothing that is there is written over.
#[test]
fn a_recording_by_hand_keeps_the_earlier_file() {
    let launch = Launch::new();
    let out = launch.path("run.mcap");
    std::fs::write(&out, "the first").expect("earlier recording");
    let recorder = launch.record(&out, &["--duration", "1"], &[]);
    let output = recorder.wait_with_output().expect("record");
    assert!(output.status.success(), "{output:?}");
    let kept = std::fs::read(launch.path("run.1.mcap")).unwrap_or_default();
    assert_eq!(kept, b"the first");
}

fn wait_for(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !path.exists() {
        assert!(Instant::now() < deadline, "no {}", path.display());
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The output of a recorder that has to end by itself now.
fn finish(mut recorder: Child) -> Output {
    let deadline = Instant::now() + Duration::from_secs(30);
    while recorder.try_wait().expect("record").is_none() {
        if Instant::now() >= deadline {
            recorder.kill().expect("kill");
            panic!("the recorder is still there");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    recorder.wait_with_output().expect("record")
}

#[cfg(unix)]
fn signal(recorder: &Child, name: &str) {
    let sent = Command::new("kill")
        .args([name, &recorder.id().to_string()])
        .status()
        .expect("kill");
    assert!(sent.success());
}

/// A recorder into `run.mcap` that has its file, and so listens to signals, and has three samples.
#[cfg(unix)]
fn recording_three(launch: &Launch, command: Command, env: &[(&str, &Path)]) -> Child {
    let out = launch.path("run.mcap");
    let recorder = launch.record_as(command, &out, &[], env);
    wait_for(&out);
    std::thread::sleep(Duration::from_millis(300));
    launch.publish(3, 0);
    std::thread::sleep(Duration::from_millis(300));
    recorder
}

#[cfg(unix)]
fn assert_three(launch: &Launch, output: &Output) {
    let line = last_line(output);
    assert!(
        line.ends_with("run.mcap — 3 messages, 0 dropped"),
        "{line}: {output:?}"
    );
    assert!(output.status.success(), "{:?}", output.status);
    assert_eq!(recorded(&launch.path("run.mcap")).len(), 3);
}

/// `kill`, `systemctl stop` and `docker stop` send SIGTERM, a closed terminal SIGHUP.
#[cfg(unix)]
#[test]
fn sigterm_and_sighup_leave_a_complete_file() {
    for name in ["-TERM", "-HUP", "-INT"] {
        let launch = Launch::new();
        let recorder = recording_three(&launch, Command::new(BIN), &[]);
        signal(&recorder, name);
        assert_three(&launch, &finish(recorder));
    }
}

/// With the terminal gone there is nobody to print to.
#[cfg(unix)]
#[test]
fn a_recorder_whose_terminal_is_gone_completes_the_file() {
    let launch = Launch::new();
    let mut recorder = recording_three(&launch, Command::new(BIN), &[]);
    drop(recorder.stdout.take());
    drop(recorder.stderr.take());
    signal(&recorder, "-HUP");
    let output = finish(recorder);
    assert!(output.status.success(), "{:?}", output.status);
    assert_eq!(recorded(&launch.path("run.mcap")).len(), 3);
}

#[cfg(unix)]
#[test]
fn under_nohup_a_hangup_changes_nothing() {
    let launch = Launch::new();
    let mut nohup = Command::new("nohup");
    nohup.arg(BIN);
    let mut recorder = recording_three(&launch, nohup, &[]);
    signal(&recorder, "-HUP");
    std::thread::sleep(Duration::from_millis(700));
    assert!(recorder.try_wait().expect("record").is_none(), "it ended");
    launch.stop();
    assert_three(&launch, &finish(recorder));
}

/// Somebody who sends the signal again must not get a file that cannot be read.
#[cfg(target_os = "linux")]
#[test]
fn a_second_signal_does_not_cut_the_file() {
    let launch = Launch::new();
    let (shim, hold) = hanging_disk(&launch);
    let env: [(&str, &Path); 2] = [("LD_PRELOAD", &shim), ("HOLD", &hold)];
    let recorder = recording_three(&launch, Command::new(BIN), &env);
    std::fs::write(&hold, "").expect("hold");
    signal(&recorder, "-TERM");
    std::thread::sleep(Duration::from_millis(700));
    signal(&recorder, "-TERM");
    std::thread::sleep(Duration::from_millis(700));
    std::fs::remove_file(&hold).expect("release");
    assert_three(&launch, &finish(recorder));
}

/// Only an owner kills 2 s after its stop. A recorder that was started by hand and is stopped over
/// the bus, and one of a deployment that ends otherwise, wait for a disk as long as after Ctrl+C.
#[cfg(target_os = "linux")]
#[test]
fn only_the_stop_of_an_owner_leaves_less_time() {
    for managed in [false, true] {
        let launch = Launch::new();
        let (shim, hold) = hanging_disk(&launch);
        let report = launch.path("report.json");
        let mut env: Vec<(&str, &Path)> = vec![("LD_PRELOAD", &shim), ("HOLD", &hold)];
        if managed {
            env.push(("REINY_MODULE_REPORT", &report));
        }
        let recorder = recording_three(&launch, Command::new(BIN), &env);
        std::fs::write(&hold, "").expect("hold");
        if managed {
            signal(&recorder, "-TERM");
        } else {
            launch.stop();
        }
        // Longer than a deployment's stop leaves for the whole file.
        std::thread::sleep(Duration::from_millis(2_500));
        std::fs::remove_file(&hold).expect("release");
        let output = finish(recorder);
        let said = String::from_utf8_lossy(&output.stdout);
        assert_eq!(said.lines().count(), 1, "managed={managed}: {said}");
        assert_three(&launch, &output);
    }
}

/// A file that is removed, or moved to another directory, is not called recorded under its name.
#[cfg(unix)]
#[test]
fn a_file_that_is_gone_from_its_directory_is_said_so() {
    for removed in [true, false] {
        let launch = Launch::new();
        let recorder = recording_three(&launch, Command::new(BIN), &[]);
        let out = launch.path("run.mcap");
        if removed {
            std::fs::remove_file(&out).expect("remove");
        } else {
            std::fs::create_dir(launch.path("elsewhere")).expect("dir");
            std::fs::rename(&out, launch.path("elsewhere").join("run.mcap")).expect("move");
        }
        signal(&recorder, "-INT");
        let output = finish(recorder);
        let line = last_line(&output);
        assert!(
            line.contains("run.mcap — moved or removed while recording")
                && line.ends_with("(3 messages written to it)"),
            "removed={removed}: {line}: {output:?}"
        );
        assert_eq!(output.status.code(), Some(1), "removed={removed}");
    }
}

/// Two recorders with one `--out`: neither writes over the other, and each says where its file is.
#[cfg(unix)]
#[test]
fn two_recorders_with_one_out_each_name_their_own_file() {
    let launch = Launch::new();
    let out = launch.path("run.mcap");
    let first = recording_three(&launch, Command::new(BIN), &[]);
    let second = launch.record(&out, &[], &[]);
    wait_for(&launch.path("run.1.mcap"));
    std::thread::sleep(Duration::from_millis(500));
    launch.publish(2, 0);
    std::thread::sleep(Duration::from_millis(300));
    signal(&first, "-INT");
    signal(&second, "-INT");
    for (recorder, name, messages) in [(first, "run.1.mcap", 5), (second, "run.mcap", 2)] {
        let output = finish(recorder);
        let line = last_line(&output);
        assert_eq!(
            line,
            format!(
                "{} — {messages} messages, 0 dropped",
                launch.path(name).display()
            ),
            "{output:?}"
        );
        assert_eq!(recorded(&launch.path(name)).len(), messages, "{name}");
    }
}

/// The value a publisher keeps comes by another way than the live samples.
#[test]
fn the_last_value_of_a_publisher_is_recorded() {
    let launch = Launch::new();
    launch.keeps_last(100);
    let recorder = launch.record(&launch.path("run.mcap"), &[], &[]);
    launch.publish(3, 0);
    std::thread::sleep(Duration::from_millis(500));
    launch.stop();
    let output = finish(recorder);
    let line = last_line(&output);
    assert!(
        line.ends_with("— 4 messages, 0 dropped"),
        "{line}: {output:?}"
    );
    let order: Vec<u32> = recorded(&launch.path("run.mcap"))
        .into_iter()
        .map(|(seq, _)| seq)
        .collect();
    assert_eq!(order, [100, 0, 1, 2]);
}

/// Recording through a link, onto another disk say: what is there is kept, and the link stays.
#[cfg(unix)]
#[test]
fn a_deployment_keeps_the_recording_behind_a_link() {
    let launch = Launch::new();
    let there = launch.path("disk");
    std::fs::create_dir(&there).expect("directory");
    std::fs::write(there.join("real.mcap"), "the first").expect("earlier recording");
    let out = launch.path("run.mcap");
    std::os::unix::fs::symlink(there.join("real.mcap"), &out).expect("link");
    let report = launch.path("report.json");
    let recorder = launch.record(
        &out,
        &["--duration", "1"],
        &[("REINY_MODULE_REPORT", &report)],
    );
    let output = recorder.wait_with_output().expect("record");
    assert!(output.status.success(), "{output:?}");
    let kept = std::fs::read(there.join("real.1.mcap")).unwrap_or_default();
    assert_eq!(kept, b"the first");
    assert!(out.symlink_metadata().expect("out").is_symlink());
    let new = std::fs::read(there.join("real.mcap")).unwrap_or_default();
    assert!(new.starts_with(b"\x89MCAP"));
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
    assert!(line.contains("No space left"), "why: {line}");
    assert_eq!(output.status.code(), Some(1));
}

/// A disk that can be made to hang: while the file `$HOLD` is there, a write to a recording waits, or with `$SLOW` takes that many microseconds.
#[cfg(target_os = "linux")]
const HANGING_DISK: &str = r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
ssize_t write(int fd, const void *buffer, size_t count) {
  static ssize_t (*real)(int, const void *, size_t);
  if (!real) real = (ssize_t (*)(int, const void *, size_t))dlsym(RTLD_NEXT, "write");
  const char *hold = getenv("HOLD");
  char link[64], path[4096];
  snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
  ssize_t n = hold ? readlink(link, path, sizeof path - 1) : 0;
  path[n > 0 ? n : 0] = 0;
  // A file another recorder moved aside keeps its old name here, followed by more.
  const char *slow = getenv("SLOW");
  if (strstr(path, ".mcap"))
    while (access(hold, F_OK) == 0) {
      usleep(slow ? atoi(slow) : 10000);
      if (slow) break;
    }
  return real(fd, buffer, count);
}
"#;

/// The disk of [`HANGING_DISK`], built for `launch`: the library to preload, and the file that
/// makes the disk hang while it is there.
#[cfg(target_os = "linux")]
fn hanging_disk(launch: &Launch) -> (PathBuf, PathBuf) {
    let (source, shim) = (launch.path("disk.c"), launch.path("disk.so"));
    std::fs::write(&source, HANGING_DISK).expect("source");
    let built = Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .args([&shim, &source])
        .arg("-ldl")
        .status()
        .expect("cc");
    assert!(built.success());
    (shim, launch.path("hold"))
}

/// A recorder of a deployment whose disk hangs from the moment its owner stops it: the recorder,
/// the lines it prints, and the file that keeps the disk hanging.
#[cfg(target_os = "linux")]
fn stopped_on_a_hanging_disk(
    launch: &Launch,
) -> (
    Child,
    std::io::Lines<BufReader<std::process::ChildStdout>>,
    PathBuf,
) {
    let (shim, hold) = hanging_disk(launch);
    let report = launch.path("report.json");
    let env: [(&str, &Path); 3] = [
        ("LD_PRELOAD", &shim),
        ("HOLD", &hold),
        ("REINY_MODULE_REPORT", &report),
    ];
    let mut recorder = launch.record(&launch.path("run.mcap"), &[], &env);
    launch.publish(5, 0);
    std::thread::sleep(Duration::from_millis(300));
    std::fs::write(&hold, "").expect("hold");
    launch.stop();
    let lines = BufReader::new(recorder.stdout.take().expect("stdout")).lines();
    (recorder, lines, hold)
}

/// More than the queue holds arrives while the disk hangs: the recorder goes on receiving, the
/// stop included, and says exactly how many it could not keep.
#[cfg(target_os = "linux")]
#[test]
fn a_full_queue_is_counted_and_does_not_hold_up_the_stop() {
    let launch = Launch::new();
    let (shim, hold) = hanging_disk(&launch);
    let env: [(&str, &Path); 2] = [("LD_PRELOAD", &shim), ("HOLD", &hold)];
    let recorder = launch.record(&launch.path("run.mcap"), &[], &env);
    std::fs::write(&hold, "").expect("hold");
    for seq in 0..300 {
        launch.publish_large(seq, 1 << 20);
    }
    launch.stop();
    std::thread::sleep(Duration::from_millis(200));
    std::fs::remove_file(&hold).expect("release");
    let output = recorder.wait_with_output().expect("record");
    let line = last_line(&output);
    let (lost, written) = line
        .split_once("— complete file, ")
        .and_then(|(_, rest)| rest.strip_suffix(" messages written)"))
        .and_then(|rest| rest.split_once(" samples lost ("))
        .unwrap_or_else(|| panic!("{line}: {output:?}"));
    let (lost, written): (u32, u32) = (lost.parse().unwrap(), written.parse().unwrap());
    assert_eq!(lost + written, 300, "{line}");
    assert!((44..=299).contains(&lost), "{line}");
    assert_eq!(output.status.code(), Some(1));
    // What was kept is what came first, in its order.
    let kept: Vec<u32> = recorded(&launch.path("run.mcap"))
        .into_iter()
        .map(|(seq, _)| seq)
        .collect();
    assert_eq!(kept, (0..written).collect::<Vec<_>>());
}

/// The log time of a sample is when it arrived, not when the disk got to it.
#[cfg(target_os = "linux")]
#[test]
fn a_sample_is_logged_at_the_time_it_arrived() {
    let launch = Launch::new();
    let (shim, hold) = hanging_disk(&launch);
    let env: [(&str, &Path); 2] = [("LD_PRELOAD", &shim), ("HOLD", &hold)];
    let recorder = launch.record(&launch.path("run.mcap"), &[], &env);
    std::fs::write(&hold, "").expect("hold");
    launch.publish_large(0, 2 << 20);
    std::thread::sleep(Duration::from_millis(300));
    let published = unix_nanos();
    for seq in 1..6 {
        launch.publish_large(seq, 100);
    }
    std::thread::sleep(Duration::from_secs(3));
    std::fs::remove_file(&hold).expect("release");
    launch.stop();
    let output = recorder.wait_with_output().expect("record");
    let line = last_line(&output);
    assert!(line.ends_with("— 6 messages, 0 dropped"), "{line}");
    for (seq, logged) in recorded(&launch.path("run.mcap")).into_iter().skip(1) {
        let after = Duration::from_nanos(logged.saturating_sub(published));
        assert!(
            after < Duration::from_secs(2),
            "{seq} logged {after:?} late"
        );
    }
}

/// The owner kills 2 s after its stop. A disk that answers before that still gets a complete
/// file, so the recorder says what stands and does not leave by itself yet.
#[cfg(target_os = "linux")]
#[test]
fn a_disk_that_answers_late_still_gets_a_complete_file() {
    let launch = Launch::new();
    let (mut recorder, mut lines, hold) = stopped_on_a_hanging_disk(&launch);
    let said = lines.next().expect("a line").expect("line");
    assert!(said.contains("— incomplete file"), "{said}");
    // Long enough for a recorder that gave up to be gone.
    std::thread::sleep(Duration::from_millis(500));
    std::fs::remove_file(&hold).expect("release");
    let rest: Vec<_> = lines.map(|line| line.expect("line")).collect();
    let status = recorder.wait().expect("record");
    assert!(
        rest.last()
            .is_some_and(|line| line.ends_with("— 5 messages, 0 dropped")),
        "{rest:?}"
    );
    assert!(status.success(), "{status:?}");
}

/// With nobody to kill it, the recorder does not stay on a disk that never answers.
#[cfg(target_os = "linux")]
#[test]
fn a_disk_that_never_answers_does_not_keep_the_recorder() {
    let launch = Launch::new();
    let (mut recorder, _lines, _hold) = stopped_on_a_hanging_disk(&launch);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = recorder.try_wait().expect("record") {
            break status;
        }
        if std::time::Instant::now() >= deadline {
            recorder.kill().expect("kill");
            panic!("the recorder is still there");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status.code(), Some(1));
}

/// A recorder that gives up on its disk must not call the file of another one incomplete.
#[cfg(target_os = "linux")]
#[test]
fn a_recorder_that_gives_up_names_its_own_file() {
    let launch = Launch::new();
    let (shim, hold) = hanging_disk(&launch);
    let env: [(&str, &Path); 2] = [("LD_PRELOAD", &shim), ("HOLD", &hold)];
    let first = recording_three(&launch, Command::new(BIN), &env);
    let second = launch.record(&launch.path("run.mcap"), &[], &[]);
    wait_for(&launch.path("run.1.mcap"));
    std::thread::sleep(Duration::from_millis(500));
    std::fs::write(&hold, "").expect("hold");
    signal(&first, "-INT");
    let output = finish(first);
    let line = last_line(&output);
    let mine = launch.path("run.1.mcap");
    assert!(
        line.starts_with(&format!("{} — incomplete file", mine.display())),
        "{line}: {output:?}"
    );
    assert_eq!(output.status.code(), Some(1));
    signal(&second, "-INT");
    assert!(finish(second).status.success());
}

/// A disk that is slow but answers every write gets a `--ready-json` recording complete, however
/// long that takes.
#[cfg(target_os = "linux")]
#[test]
fn a_ready_json_recorder_completes_its_file_on_a_slow_disk() {
    let launch = Launch::new();
    let (shim, hold) = hanging_disk(&launch);
    let mut recorder = Command::new(BIN)
        .args(["bag", "record", "--domain", "lab", "--zenoh-mode", "client"])
        .args(["--connect", &launch.endpoint, "--ready-json"])
        .args(["--duration", "120", "--module-bindings"])
        .arg(&launch.bindings)
        .arg("--out")
        .arg(launch.path("run.mcap"))
        .env("LD_PRELOAD", &shim)
        .env("HOLD", &hold)
        .env("SLOW", "100000")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn record");
    let mut ready = String::new();
    let mut stdout = BufReader::new(recorder.stdout.take().expect("stdout"));
    stdout.read_line(&mut ready).expect("ready");
    assert!(ready.contains("bag_ready"), "{ready}");
    std::thread::sleep(Duration::from_millis(300));
    std::fs::write(&hold, "").expect("slow");
    for seq in 0..220 {
        launch.publish_large(seq, 64 << 10);
    }
    std::thread::sleep(Duration::from_secs(1));
    let begin = Instant::now();
    signal(&recorder, "-INT");
    while recorder.try_wait().expect("record").is_none() {
        assert!(begin.elapsed() < Duration::from_secs(90), "still there");
        std::thread::sleep(Duration::from_millis(50));
    }
    let took = begin.elapsed();
    let output = recorder.wait_with_output().expect("record");
    let said: Vec<_> = stdout.lines().map(|line| line.expect("line")).collect();
    assert!(output.status.success(), "after {took:?}: {output:?}");
    assert!(
        said.iter()
            .any(|line| line.contains("bag_finished") && line.contains("220")),
        "{said:?}"
    );
    assert_eq!(recorded(&launch.path("run.mcap")).len(), 220);
}
