//! Run the installed `ros2` script directly, not through a child-launching wrapper.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use serde_json::{Value, json};

use crate::deployment::{Deployment, HUMBLE, Module, TEXT, module};

/// What the image of each distribution has: that of Humble comes without the MCAP plugin.
const STORAGE: &str = if HUMBLE { "sqlite3" } else { "mcap" };
const RECORDER: &[(&str, &str)] = &[
    ("split_bagfile", "SplitBagfile"),
    ("start_discovery", "StartDiscovery"),
    ("stop_discovery", "StopDiscovery"),
    ("is_discovery_running", "IsDiscoveryRunning"),
    ("record", "Record"),
    ("stop", "Stop"),
    ("pause", "Pause"),
    ("resume", "Resume"),
    ("is_paused", "IsPaused"),
];
/// The recorder of Humble offers a service with `--snapshot-mode` only.
const RECORDER_OF_HUMBLE: &[(&str, &str)] = &[];
/// Those that the player of Humble does not offer.
const PLAYER_SINCE_JAZZY: &[(&str, &str)] = &[("play", "Play"), ("stop", "Stop")];
const PLAYER: &[(&str, &str)] = &[
    ("pause", "Pause"),
    ("resume", "Resume"),
    ("toggle_paused", "TogglePaused"),
    ("is_paused", "IsPaused"),
    ("get_rate", "GetRate"),
    ("set_rate", "SetRate"),
    ("play_next", "PlayNext"),
    ("burst", "Burst"),
    ("seek", "Seek"),
];

fn control(mut bag: Module, node: &str, services: &[(&'static str, &str)]) -> Module {
    for (port, ty) in services {
        bag = bag
            .output(
                port,
                json!({
                    "type": format!("rosbag2_interfaces.srv.{ty}_Request"),
                    "response": format!("rosbag2_interfaces.srv.{ty}_Response"),
                }),
            )
            .named(port, format!("/{node}/{port}"));
    }
    bag
}

fn ros2() -> PathBuf {
    Path::new(&std::env::var("AMENT_PREFIX_PATH").unwrap()).join("bin")
}

fn writer_topic(deployment: &Deployment) -> String {
    format!("/{}/writer/text", deployment.name.replace('-', "_"))
}

fn setup(modules: &[Module]) -> Deployment {
    let deployment = Deployment::new(modules);
    let config = deployment.graph_config().with_file_name("deployment.yaml");
    let mut manifest: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    manifest["providers"]["bag"] = json!({"bin_dir": ros2()});
    for call in manifest["modules"].as_object_mut().unwrap().values_mut() {
        if call.get("provider").is_none() {
            call["provider"] = json!("local");
        }
    }
    let topic = writer_topic(&deployment);
    fs::write(
        &config,
        manifest
            .to_string()
            .replace("\"/writer/text\"", &format!("\"{topic}\"")),
    )
    .unwrap();
    let leaf = config.with_file_name("bag").join("main.yaml");
    let contents = fs::read_to_string(&leaf).unwrap();
    fs::write(
        leaf,
        contents.replace("\"/writer/text\"", &format!("\"{topic}\"")),
    )
    .unwrap();
    deployment
}

fn start(deployment: &Deployment) {
    if let Some(directory) = std::env::var_os("REINY_TEST_BAG_MANIFESTS") {
        let root = PathBuf::from(directory).join(&deployment.name);
        fs::create_dir_all(&root).unwrap();
        let config = deployment.graph_config();
        let source = config.parent().unwrap();
        for path in [
            "deployment.yaml",
            "zenoh.json",
            "bag/main.yaml",
            "writer/main.yaml",
            "fence/main.yaml",
            "reader/main.yaml",
            "strict/main.yaml",
        ] {
            if source.join(path).exists() {
                let file = root.join(path);
                fs::create_dir_all(file.parent().unwrap()).unwrap();
                fs::copy(source.join(path), file).unwrap();
            }
        }
    }
    let result = deployment.apply();
    assert!(
        result.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&result.stderr),
        deployment.logs()
    );
}

fn expect_soon(deployment: &Deployment, what: &str, mut done: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(12);
    while !done() {
        assert!(
            std::time::Instant::now() < deadline,
            "{what}: {}",
            deployment.logs()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn bag_module(arguments: Value) -> Module {
    module("bag", "ros2", "unused")
        .call("provider", "bag")
        .call("args", arguments)
}

fn writer(name: &'static str) -> Module {
    module(name, "cpp", "bag_talk").output("text", TEXT)
}

fn allow_writer(deployment: &Deployment, name: &str) {
    let gate = deployment
        .graph_config()
        .with_file_name("notes")
        .join(format!("{name}.go"));
    fs::write(gate, "send").unwrap();
    deployment.eventually("ten values sent", || {
        deployment.notes(name, "sent").len() == 10
    });
}

fn record(path: &Path, open: bool) -> (String, Vec<String>) {
    let select = if open { "/text" } else { "/writer/text" };
    let mut args = vec![
        json!("bag"),
        json!("record"),
        json!("--storage"),
        json!(STORAGE),
        json!("--output"),
        json!(path),
        json!("--include-unpublished-topics"),
        json!("--node-name"),
        json!("rosbag2_recorder"),
    ];
    // Humble has neither option: its topics are positional.
    if !HUMBLE {
        args.extend([json!("--disable-keyboard-controls"), json!("--topics")]);
    }
    args.push(json!(select));
    let services = if HUMBLE { RECORDER_OF_HUMBLE } else { RECORDER };
    let mut bag = control(bag_module(json!(args)), "rosbag2_recorder", services)
        .output("write_split", "rosbag2_interfaces.msg.WriteSplitEvent")
        .named("write_split", "/events/write_split");
    if cfg!(feature = "lyrical") {
        bag = bag
            .output("lost", "rosbag2_interfaces.msg.MessagesLostEvent")
            .named("lost", "/events/rosbag2_messages_lost");
    }
    let (bag, writer) = if open {
        (
            bag.call("undeclared_topics", "open"),
            module("writer", "cpp", "bag_talk").call("undeclared_topics", "open"),
        )
    } else {
        (
            bag.input("text", TEXT, &["writer"]).named("text", select),
            writer("writer"),
        )
    };
    let deployment = setup(&[writer, bag]);
    let topic = if open {
        select.to_owned()
    } else {
        writer_topic(&deployment)
    };
    start(&deployment);
    deployment.eventually("recording has started", || {
        deployment
            .logs()
            .contains(&format!("Subscribed to topic '{topic}'"))
    });
    allow_writer(&deployment, "writer");
    stop_recording(&deployment, path);
    let values = read_recording(path, &topic);
    assert_eq!(
        values,
        deployment.notes("writer", "sent"),
        "{}",
        deployment.logs()
    );
    (topic, values)
}

fn stop_recording(deployment: &Deployment, path: &Path) {
    let state = deployment.state();
    let pid = state["modules"][format!("{}/bag", deployment.name)]["pid"]
        .as_u64()
        .unwrap();
    fs::write(
        deployment
            .graph_config()
            .with_file_name("notes")
            .join("bag.pid"),
        pid.to_string(),
    )
    .unwrap();
    let started = std::time::Instant::now();
    let (stop, times) = deployment.stop(&["bag", "writer"]);
    println!(
        "stop command: {:?}; metadata exists: {}",
        started.elapsed(),
        path.join("metadata.yaml").is_file()
    );
    println!(
        "recording stop: recorder={:?}, writer={:?}",
        times[0], times[1]
    );
    assert!(stop.status.success());
    assert!(times[0] < Duration::from_secs(2), "{}", deployment.logs());
    assert!(
        deployment.logs().contains("Recording stopped"),
        "{}",
        deployment.logs()
    );
}

fn read_recording(path: &Path, topic: &str) -> Vec<String> {
    let info = Command::new(ros2().join("ros2"))
        .args(["bag", "info"])
        .arg(path)
        .output()
        .unwrap();
    assert!(
        info.status.success(),
        "{}",
        String::from_utf8_lossy(&info.stderr)
    );
    let result = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/nodes/read_bag.py"
        ))
        .arg(path)
        .arg(topic)
        .arg(STORAGE)
        .env("RMW_IMPLEMENTATION", "rmw_fastrtps_cpp")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn player(path: &Path, recorded_topic: &str, open: bool, profile: Option<&Path>) -> Module {
    let mut args = vec![
        json!("bag"),
        json!("play"),
        json!(path),
        json!("--delay"),
        json!("2"),
        json!("--disable-keyboard-controls"),
        json!("--disable-loan-message"),
        json!("--remap"),
        json!(format!(
            "{recorded_topic}:={}",
            if open { "/robot/text" } else { "/text" }
        )),
    ];
    if let Some(profile) = profile {
        args.extend([json!("--qos-profile-overrides-path"), json!(profile)]);
    }
    let mut bag = control(bag_module(json!(args)), "rosbag2_player", PLAYER);
    if !HUMBLE {
        bag = control(bag, "rosbag2_player", PLAYER_SINCE_JAZZY);
    }
    let bag = bag
        .call("kind", "task")
        .output("read_split", "rosbag2_interfaces.msg.ReadSplitEvent")
        .named("read_split", "/events/read_split");
    if open {
        bag.call("undeclared_topics", "open")
    } else {
        let ty = if profile.is_some() {
            json!({"type": TEXT, "retention": "last"})
        } else {
            json!(TEXT)
        };
        bag.output("text", ty)
    }
}

#[test]
#[ignore = "needs ROS 2 and rosbag2"]
fn stop_during_recording_leaves_a_readable_bag() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(record(&dir.path().join("bag"), false).1.len(), 10);
}

#[test]
#[ignore = "needs ROS 2 and rosbag2"]
fn replay_delivers_the_recorded_values_to_the_wired_declared_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bag");
    let (recorded_topic, values) = record(&path, false);
    let deployment = setup(&[
        player(&path, &recorded_topic, false, None),
        module("reader", "cpp", "generic_listen").input("text", TEXT, &["bag"]),
    ]);
    start(&deployment);
    expect_soon(&deployment, "all recorded values replayed", || {
        deployment.notes("reader", "heard").len() >= values.len()
    });
    assert_eq!(values, deployment.notes("reader", "heard"));
}

#[test]
#[ignore = "needs ROS 2 and rosbag2"]
fn open_playback_cannot_reach_a_declared_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bag");
    let (recorded_topic, values) = record(&path, false);
    let deployment = setup(&[
        player(&path, &recorded_topic, true, None),
        writer("fence"),
        module("reader", "cpp", "nested_listen").call("undeclared_topics", "open"),
        module("strict", "cpp", "nested_listen")
            .input("text", TEXT, &["fence"])
            .named("text", "/robot/text"),
    ]);
    start(&deployment);
    expect_soon(&deployment, "recorded values on the open input", || {
        deployment.notes("reader", "heard").len() >= values.len()
    });
    assert_eq!(values, deployment.notes("reader", "heard"));
    allow_writer(&deployment, "fence");
    deployment.eventually("wired values after playback", || {
        deployment
            .notes("strict", "heard")
            .last()
            .is_some_and(|value| value == "fence 9")
    });
    assert_eq!(
        deployment.notes("fence", "sent"),
        deployment.notes("strict", "heard")
    );
}

#[test]
#[ignore = "needs ROS 2 and rosbag2"]
fn open_recording_discovers_an_open_topic() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(record(&dir.path().join("bag"), true).1.len(), 10);
}

#[test]
#[ignore = "needs ROS 2 and rosbag2"]
fn transient_local_playback_uses_explicit_depth_one_and_declared_wiring() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bag");
    let (recorded_topic, values) = record(&path, false);
    let qos = dir.path().join("qos.yaml");
    fs::write(
        &qos,
        format!(
            "{recorded_topic}:\n  durability: transient_local\n  history: keep_last\n  depth: 1\n"
        ),
    )
    .unwrap();
    let deployment = setup(&[
        player(&path, &recorded_topic, false, Some(&qos)),
        module("reader", "cpp", "latched_listen").input(
            "text",
            json!({"type": TEXT, "replay": "last"}),
            &["bag"],
        ),
    ]);
    start(&deployment);
    expect_soon(&deployment, "transient local samples", || {
        deployment.notes("reader", "heard").len() >= values.len()
    });
    assert_eq!(values, deployment.notes("reader", "heard"));
}

fn module_state(deployment: &Deployment, name: &str) -> Value {
    deployment.state()["modules"][format!("{}/{name}", deployment.name)].clone()
}

fn edit_call(deployment: &Deployment, edit: impl FnOnce(&mut Value)) {
    let path = deployment.graph_config().with_file_name("deployment.yaml");
    let mut manifest = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    edit(&mut manifest);
    fs::write(path, manifest.to_string()).unwrap();
}

#[test]
#[ignore = "needs ROS 2 and rosbag2"]
fn completed_player_is_not_restarted_when_another_module_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bag");
    let (topic, values) = record(&path, false);
    let deployment = setup(&[
        player(&path, &topic, false, None),
        writer("other"),
        module("reader", "cpp", "generic_listen").input("text", TEXT, &["bag"]),
    ]);
    start(&deployment);
    expect_soon(&deployment, "player has exited", || {
        let state = module_state(&deployment, "bag");
        state["phase"] == "completed" || state["phase"] == "failed"
    });
    assert_eq!(values, deployment.notes("reader", "heard"));
    let before = module_state(&deployment, "bag");
    let owner = deployment.state()["owner_generation"].clone();
    let other = module_state(&deployment, "other");
    edit_call(&deployment, |manifest| {
        manifest["modules"]["other"]["args"]
            .as_array_mut()
            .unwrap()
            .push(json!("changed"));
    });
    start(&deployment);
    assert_eq!(owner, deployment.state()["owner_generation"]);
    assert_ne!(
        other["generation"],
        module_state(&deployment, "other")["generation"]
    );
    let after = module_state(&deployment, "bag");
    if before["generation"] != after["generation"] {
        expect_soon(&deployment, "restarted player has exited", || {
            module_state(&deployment, "bag")["phase"] == "failed"
        });
    }
    assert_eq!(
        values,
        deployment.notes("reader", "heard"),
        "player emitted a second copy"
    );
    assert_eq!(before["generation"], after["generation"]);
    assert_eq!(after["phase"], "completed");
}

#[test]
#[ignore = "needs ROS 2 and rosbag2"]
fn paused_player_sends_the_first_message_only_after_wired_resume() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bag");
    let (topic, values) = record(&path, false);
    let resume = json!({"type": "rosbag2_interfaces.srv.Resume_Request",
                        "response": "rosbag2_interfaces.srv.Resume_Response"});
    let deployment = setup(&[
        player(&path, &topic, false, None),
        module("reader", "py", "bag_resume")
            .input("text", TEXT, &["bag"])
            .input("resume", resume, &["bag"])
            .named("resume", "/rosbag2_player/resume"),
    ]);
    edit_call(&deployment, |manifest| {
        manifest["modules"]["bag"]["args"]
            .as_array_mut()
            .unwrap()
            .push(json!("--start-paused"));
    });
    start(&deployment);
    // Outlast the player's two-second delay before authorizing playback.
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        deployment.notes("reader", "heard").is_empty(),
        "played while paused"
    );
    let gate = deployment
        .graph_config()
        .with_file_name("notes")
        .join("reader.go");
    fs::write(gate, "resume").unwrap();
    expect_soon(&deployment, "resumed and all values played", || {
        !deployment.notes("reader", "resumed").is_empty()
            && deployment.notes("reader", "heard").len() >= values.len()
    });
    assert_eq!(values, deployment.notes("reader", "heard"));
}
