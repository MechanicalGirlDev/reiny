//! The end-to-end test of `reiny bag` — record → info → play against a real zenoh fabric, driven
//! through the built `reiny` binary.
//!
//! reiny-cli is a bin-only crate (it has no lib target), so `bagcmd` cannot be called directly.
//! Instead the real `CARGO_BIN_EXE_reiny` is started as a subprocess while the test side holds one
//! zenoh session "playing a launch", acting out the publisher / latched / presence parts — wired
//! deterministically over a fixed loopback TCP port with multicast off, as reiny's own e2e is.
//!
//! The fixture uses protobuf payloads and descriptors with matching fingerprints.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::process::Command;
use std::time::Duration;

use prost::Message;
use reiny_engine_zenoh::zenoh::{self, Wait};

/// Port 0: the kernel picks a free port, so concurrent runs on one host never collide.
const LISTEN: &str = "tcp/127.0.0.1:0";
/// The locator the fabric actually got, for the subprocesses to connect to.
static ENDPOINT: std::sync::OnceLock<String> = std::sync::OnceLock::new();

fn endpoint() -> &'static str {
    ENDPOINT
        .get()
        .expect("fabric() opens before any subprocess")
}
const BIN: &str = env!("CARGO_BIN_EXE_reiny");

#[derive(Clone, PartialEq, Message)]
struct Probe {
    #[prost(uint32, tag = "1")]
    seq: u32,
}

#[derive(Clone, PartialEq, Message)]
struct Config {
    #[prost(string, tag = "1")]
    value: String,
}

fn descriptor() -> Vec<u8> {
    prost_types::FileDescriptorSet {
        file: vec![prost_types::FileDescriptorProto {
            name: Some("bag.proto".into()),
            package: Some("bag".into()),
            syntax: Some("proto3".into()),
            message_type: ["Probe", "Config"]
                .into_iter()
                .map(|name| prost_types::DescriptorProto {
                    name: Some(name.into()),
                    field: vec![prost_types::FieldDescriptorProto {
                        name: Some(if name == "Probe" { "seq" } else { "value" }.into()),
                        number: Some(1),
                        label: Some(prost_types::field_descriptor_proto::Label::Optional as i32),
                        r#type: Some(if name == "Probe" {
                            prost_types::field_descriptor_proto::Type::Uint32
                        } else {
                            prost_types::field_descriptor_proto::Type::String
                        } as i32),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// Playing a launch: this one session listens on an ephemeral loopback port, and the others (the record / play subprocesses) connect as clients.
fn fabric() -> zenoh::Session {
    let mut config = zenoh::Config::default();
    for (k, v) in [
        ("listen/endpoints", format!("[\"{LISTEN}\"]")),
        ("scouting/multicast/enabled", "false".to_string()),
    ] {
        config.insert_json5(k, &v).expect("zenoh config");
    }
    let session = zenoh::open(config).wait().expect("fabric session");
    let locator = session
        .info()
        .locators()
        .wait()
        .into_iter()
        .map(|locator| locator.to_string())
        .find(|locator| locator.starts_with("tcp/127.0.0.1:"))
        .expect("loopback locator");
    ENDPOINT.set(locator).expect("one fabric per test binary");
    session
}

/// The fabric arguments every `reiny bag` subprocess shares (a client connecting to the listener).
fn bus_args(domain: &str) -> Vec<String> {
    let path = std::env::temp_dir().join(format!("reiny-bag-bindings-{}.json", std::process::id()));
    vec![
        "--module-bindings".into(),
        path.to_string_lossy().into_owned(),
        "--domain".into(),
        domain.into(),
        "--connect".into(),
        endpoint().into(),
        "--zenoh-mode".into(),
        "client".into(),
    ]
}

fn prepare_recording_bindings(path: &std::path::Path) -> reiny::bindings::ModuleBindings {
    let bindings: reiny::bindings::ModuleBindings = serde_yaml::from_str(
        "version: 3\nnamespace: bag\nendpoint_namespace: bag\ninputs:\n  probe:\n    contract: {type: bag.Probe}\n    sources: [{namespace: ctrl, port: probe}]\n  config:\n    contract: {type: bag.Config, replay: last}\n    sources: [{namespace: cfg, port: config}]\noutputs:\n  probe:\n    contract: {type: bag.Probe}\n  config:\n    contract: {type: bag.Config, retention: last}\n",
    ).unwrap();
    let mut recording_bindings = bindings.clone();
    recording_bindings.outputs.clear();
    std::fs::write(path, serde_json::to_vec(&recording_bindings).unwrap()).unwrap();
    bindings
}

/// A looping player, killed when the test is done with it, however the test ends.
struct Player(std::process::Child);

impl Drop for Player {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
#[allow(clippy::too_many_lines)] // one pass end to end, over one recording
fn record_info_play_round_trip_and_live_guard() {
    let bindings_path =
        std::env::temp_dir().join(format!("reiny-bag-bindings-{}.json", std::process::id()));
    let bindings = prepare_recording_bindings(&bindings_path);
    let probe_fp = reiny_build::message_fingerprint(&descriptor(), "bag.Probe")
        .unwrap()
        .unwrap();
    let bag = std::env::temp_dir().join(format!("reiny-bag-e2e-{}.mcap", std::process::id()));
    let _ = std::fs::remove_file(&bag);

    let fab = fabric();

    // --- set up what the launch offers ---
    // 1) The live type ctrl/Probe: a publisher plus a liveliness token (for presence and the safety catch).
    let probe_key = "reiny/v3/lab/ctrl/@out/probe/bag.Probe";
    let probe_pub = fab.declare_publisher(probe_key).wait().expect("probe pub");
    let _probe_token = fab
        .liveliness()
        .declare_token(probe_key)
        .wait()
        .expect("probe token");
    // 2) The latched cfg/Config: a queryable answering with the most recent value (record's snapshot picks it up).
    let cfg_key = "reiny/v3/lab/cfg/@out/config/bag.Config";
    let _cfg_token = fab.liveliness().declare_token(cfg_key).wait().unwrap();
    let cfg_fp = reiny_build::message_fingerprint(&descriptor(), "bag.Config")
        .unwrap()
        .unwrap();
    let (ready_sender, ready_receiver) = std::sync::mpsc::channel();
    let _cfg_q = fab
        .declare_queryable(cfg_key)
        .callback(move |query| {
            let _ = query
                .reply(
                    cfg_key,
                    Config {
                        value: "snapshot-value".into(),
                    }
                    .encode_to_vec(),
                )
                .attachment(cfg_fp.to_le_bytes().to_vec())
                .wait();
            ready_sender.send(()).unwrap();
        })
        .wait()
        .expect("cfg queryable");
    let mut schema_guards = Vec::new();
    for (key, name) in [(probe_key, "bag.Probe"), (cfg_key, "bag.Config")] {
        let key = format!("{key}/@schema/{name}");
        let reply_key = key.clone();
        schema_guards.push(
            fab.declare_queryable(key)
                .callback(move |query| {
                    query.reply(reply_key.clone(), descriptor()).wait().unwrap();
                })
                .wait()
                .unwrap(),
        );
    }

    // --- start record as a subprocess (1.5 s) ---
    let mut record = Command::new(BIN)
        .arg("bag")
        .arg("record")
        .args(bus_args("lab"))
        .args(["--duration", "1.5"])
        .arg("--out")
        .arg(&bag)
        .spawn()
        .expect("spawn record");

    // Wait until record has connected, subscribed and taken its snapshot before publishing anything live.
    ready_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("recording subscriber and snapshot ready");
    for seq in 0u32..5 {
        fab.put(probe_key, Probe { seq }.encode_to_vec())
            .attachment(probe_fp.to_le_bytes().to_vec())
            .wait()
            .expect("put probe");
    }

    let status = record.wait().expect("record wait");
    assert!(status.success(), "record exited with {status:?}");
    assert!(bag.is_file(), "bag file not written");

    // --- info: the snapshotted cfg and the live ctrl are both visible ---
    let info = Command::new(BIN)
        .args(["bag", "info"])
        .arg(&bag)
        .output()
        .expect("info");
    let info_out = String::from_utf8_lossy(&info.stdout);
    assert!(info.status.success(), "info failed: {info_out}");
    assert!(info_out.contains("ctrl"), "info lacks ctrl: {info_out}");
    assert!(info_out.contains("Probe"), "info lacks Probe: {info_out}");
    assert!(
        info_out.contains("cfg") && info_out.contains("latched"),
        "info lacks the latched cfg row: {info_out}"
    );
    assert!(
        info_out.contains(&format!("{probe_fp:016x}")),
        "info lacks the Probe fingerprint: {info_out}"
    );

    // A table that was not written is not a success; a reader that has gone changes nothing.
    let print_to = |stdout: std::process::Stdio| {
        let mut command = Command::new(BIN);
        command.args(["bag", "info"]).arg(&bag).stdout(stdout);
        command.output().expect("info")
    };
    let unread = print_to(std::io::pipe().expect("pipe").1.into());
    assert_eq!(unread.status.code(), Some(0), "info into a closed pipe");
    #[cfg(target_os = "linux")]
    {
        let full = std::fs::OpenOptions::new().write(true).open("/dev/full");
        let output = print_to(full.expect("/dev/full").into());
        let said = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{said}");
        assert!(said.contains("writing to standard output"), "{said}");
    }

    // --- play: into another domain, with the source rewritten to bag, and picked up on the test side ---
    let mut playing_bindings = bindings;
    playing_bindings.inputs.clear();
    std::fs::write(
        &bindings_path,
        serde_json::to_vec(&playing_bindings).unwrap(),
    )
    .unwrap();
    let play_args = |domain: &str| {
        let mut args = bus_args(domain);
        for argument in [
            "--map",
            "reiny/v3/lab/ctrl/@out/probe/bag.Probe=probe",
            "--map",
            "reiny/v3/lab/cfg/@out/config/bag.Config=config",
            "--as",
            "bag",
            "--rate",
            "8",
        ] {
            args.push(argument.into());
        }
        args
    };
    // Played once, into a domain nobody watches: it ends by itself. What it sends last is not
    // asserted here, because the process exits without waiting for that to leave it.
    let once = Command::new(BIN)
        .args(["bag", "play"])
        .arg(&bag)
        .args(play_args("once"))
        .output()
        .expect("play");
    assert!(
        once.status.success(),
        "play failed: {}",
        String::from_utf8_lossy(&once.stderr)
    );

    let collected = fab
        .declare_subscriber("reiny/v3/replay/**/@out/*/*")
        .wait()
        .expect("replay sub");
    // Its second message is older than its first: it is played at once.
    let disordered = bag.with_extension("disordered.mcap");
    make_second_message_older(&bag, &disordered);
    let mut play = Player(
        Command::new(BIN)
            .args(["bag", "play"])
            .arg(&disordered)
            .args(play_args("disordered"))
            .spawn()
            .expect("spawn play"),
    );
    let until = std::time::Instant::now() + Duration::from_secs(20);
    let played = loop {
        if let Some(status) = play.0.try_wait().expect("play status") {
            break status;
        }
        assert!(
            std::time::Instant::now() < until,
            "still playing after 20 s"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    std::fs::remove_file(&disordered).expect("remove the disordered bag");
    assert!(played.success(), "play of a disordered bag: {played}");

    // Looped, so that the player is still up while its messages arrive.
    let player = Player(
        Command::new(BIN)
            .args(["bag", "play"])
            .arg(&bag)
            .args(play_args("replay"))
            .arg("--loop")
            .spawn()
            .expect("spawn play"),
    );

    // Collect one whole pass, from a first Probe to the next one: Probe comes back from the source
    // bag with its fingerprint restored, and cfg once.
    let mut probe_values = Vec::new();
    let mut configs = 0;
    let mut saw_fp = false;
    loop {
        let sample = collected
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .expect("each replay message");
        let key = sample.key_expr().as_str().to_string();
        if key == "reiny/v3/replay/bag/@out/probe/bag.Probe" {
            let seq = Probe::decode(sample.payload().to_bytes().as_ref())
                .unwrap()
                .seq;
            if seq == 0 && !probe_values.is_empty() {
                break;
            }
            if seq == 0 || !probe_values.is_empty() {
                probe_values.push(seq);
            }
            if let Some(att) = sample.attachment()
                && let Ok(raw) = <[u8; 8]>::try_from(att.to_bytes().as_ref())
                && u64::from_le_bytes(raw) == probe_fp
            {
                saw_fp = true;
            }
        } else if key == "reiny/v3/replay/bag/@out/config/bag.Config" && !probe_values.is_empty() {
            configs += 1;
        }
    }
    drop(player);
    drop(collected);
    assert_eq!(probe_values, [0, 1, 2, 3, 4], "replayed Probe values");
    assert_eq!(configs, 1, "the latched cfg is replayed once a pass");
    assert!(saw_fp, "fingerprint attachment was not restored on replay");

    // --- the safety catch: replaying into domain lab, where a live ctrl/Probe is, without --force → refused ---
    let guarded = Command::new(BIN)
        .args(["bag", "play"])
        .arg(&bag)
        .args(bus_args("lab"))
        .args([
            "--map",
            "reiny/v3/lab/ctrl/@out/probe/bag.Probe=probe",
            "--map",
            "reiny/v3/lab/cfg/@out/config/bag.Config=config",
        ])
        .output()
        .expect("guarded play");
    assert!(
        !guarded.status.success(),
        "replay into a live domain must be refused without --force"
    );
    let stderr = String::from_utf8_lossy(&guarded.stderr);
    assert!(
        stderr.contains("live publisher"),
        "guard message missing: {stderr}"
    );

    // With --force it goes through.
    let forced = Command::new(BIN)
        .args(["bag", "play"])
        .arg(&bag)
        .args(bus_args("lab"))
        .args(["--force", "--rate", "8"])
        .args([
            "--map",
            "reiny/v3/lab/ctrl/@out/probe/bag.Probe=probe",
            "--map",
            "reiny/v3/lab/cfg/@out/config/bag.Config=config",
        ])
        .output()
        .expect("forced play");
    assert!(
        forced.status.success(),
        "forced replay failed: {}",
        String::from_utf8_lossy(&forced.stderr)
    );

    drop(probe_pub);
    let _ = std::fs::remove_file(&bag);
    std::fs::remove_file(bindings_path).unwrap();
}

/// `bag`, with the time of its second message put a second before that of the first.
fn make_second_message_older(bag: &std::path::Path, out: &std::path::Path) {
    let bytes = std::fs::read(bag).expect("read bag");
    let file = std::fs::File::create(out).expect("create bag");
    let mut writer = mcap::Writer::new(std::io::BufWriter::new(file)).expect("writer");
    let mut first = None;
    for (index, message) in mcap::MessageStream::new(&bytes).expect("bag").enumerate() {
        let mut message = message.expect("message");
        let first = *first.get_or_insert(message.log_time);
        if index == 1 {
            message.log_time = first - 1_000_000_000;
        }
        writer.write(&message).expect("write");
    }
    writer.finish().expect("finish");
}
