//! What `new` writes is a deployment that works: checked, built, planned, applied and
//! stopped as it is.

use std::path::Path;
use std::process::{Command, Output};

use reiny_engine_zenoh::zenoh::{self, Wait};

use super::Sandbox;

fn reiny(directory: &Path, arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reiny"))
        .current_dir(directory)
        .args(arguments)
        .env("CARGO", env!("CARGO"))
        // The project builds its release profile, which here only has to compile.
        .env("CARGO_PROFILE_RELEASE_OPT_LEVEL", "0")
        .env("CARGO_PROFILE_RELEASE_DEBUG", "0")
        .env(
            "CARGO_TARGET_DIR",
            Path::new(env!("CARGO_TARGET_TMPDIR")).join("new-lifecycle"),
        )
        .env("CARGO_NET_OFFLINE", "true")
        .output()
        .unwrap()
}

#[test]
fn a_new_project_is_checked_built_planned_applied_and_stopped() {
    let sandbox = Sandbox::new();
    let name = format!("lifecycle-{}", std::process::id());
    sandbox.success(&["new", &name, "--publish", "Ping"]);
    let project = sandbox.0.join(&name);
    assert!(project.join("Cargo.lock").is_file());

    // Only the bus is the test's own, so that nothing on the network is heard or told.
    let mut config = zenoh::Config::default();
    for (key, value) in [
        ("listen/endpoints", "[\"tcp/127.0.0.1:0\"]"),
        ("scouting/multicast/enabled", "false"),
    ] {
        config.insert_json5(key, value).unwrap();
    }
    let session = zenoh::open(config).wait().unwrap();
    let endpoint = session.info().locators().wait()[0].to_string();
    std::fs::write(
        project.join("engine.json"),
        format!(
            r#"{{"connect":{{"endpoints":["{endpoint}"]}},"scouting":{{"multicast":{{"enabled":false}}}}}}"#
        ),
    )
    .unwrap();
    let root = project.join("deployment.yaml");
    let mut text = std::fs::read_to_string(&root).unwrap();
    text.push_str("engine_config: engine.json\n");
    std::fs::write(&root, text).unwrap();

    for arguments in [
        &["check"] as &[&str],
        &["build"],
        &["plan", "."],
        &["apply", "--detach", "--ready-timeout", "60", "."],
        &["stop", "."],
    ] {
        let output = reiny(&project, arguments);
        assert!(
            output.status.success(),
            "{arguments:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
