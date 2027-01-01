//! Real ROS 2 nodes as reiny modules, under the real `reiny apply`. Every test needs a sourced ROS
//! installation, `reiny`, and `librmw_reiny.so` built with the feature of its distribution: see
//! `tests/README.md`.
#![cfg(all(
    feature = "jazzy",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#![allow(clippy::expect_used, clippy::unwrap_used)] // tests may fail by panicking

mod deployment;

use std::process::Command;
use std::time::{Duration, Instant};

use deployment::{Deployment, IMAGE, PATH, TEXT, gone, kill, module};
use serde_json::json;

const KINDS: [&str; 3] = ["py", "cpp", "native"];
/// A module is killed 2 s after it was asked to stop; the rest is the request and the machine.
const KILLED_BY: Duration = Duration::from_millis(3500);

/// Every kind of talker to every kind of listener, with nested arrays and 2 MiB of bytes. The
/// listeners compare every message with what was sent.
#[test]
#[ignore = "needs ROS 2"]
fn talkers_and_listeners_in_all_pairs() {
    let all = ["tpy", "tcpp", "tnative"];
    let deployment = Deployment::start(&[
        module("tpy", "py", "talk").talks(),
        module("tcpp", "cpp", "talk").talks(),
        module("tnative", "native", "talk").talks(),
        module("lpy", "py", "listen").listens(&all),
        module("lcpp", "cpp", "listen").listens(&all),
        module("lnative", "native", "listen").listens(&all),
    ]);
    for listener in ["lpy", "lcpp", "lnative"] {
        for talker in all {
            for topic in ["text", "path", "image"] {
                let start = format!("{topic} {talker} ");
                deployment.eventually(&format!("{listener}: {start}"), || {
                    let heard = deployment.notes(listener, "heard");
                    let bad: Vec<_> = heard.iter().filter(|line| line.contains("BAD")).collect();
                    assert!(bad.is_empty(), "{listener}: {bad:?}");
                    heard.iter().filter(|line| line.starts_with(&start)).count() >= 3
                });
            }
        }
    }
    println!("all nine pairs: text, nested arrays and 2 MiB images arrived as they were sent");
}

/// A value that was published once, long before: also for a subscription that is created again.
#[test]
#[ignore = "needs ROS 2"]
fn a_late_subscriber_gets_the_latched_value() {
    let last = json!({"type": TEXT, "retention": "last"});
    let replay = json!({"type": TEXT, "replay": "last"});
    for talker in KINDS {
        let deployment = Deployment::start(&[
            module("map", talker, "latch").output("map", last.clone()),
            module("lpy", "py", "late").input("map", replay.clone(), &["map"]),
            module("lcpp", "cpp", "late").input("map", replay.clone(), &["map"]),
            module("lnative", "native", "late").input("map", replay.clone(), &["map"]),
        ]);
        for (listener, turns) in [("lpy", 2), ("lcpp", 2), ("lnative", 1)] {
            deployment.eventually(listener, || {
                deployment.notes(listener, "heard").len() >= turns
            });
            let heard = deployment.notes(listener, "heard");
            assert_eq!(
                heard,
                ["first map map", "second map map"][..turns],
                "{talker} {listener}"
            );
        }
    }
}

/// The node ends, `reiny apply` fails, and the log of the node names the leaf and the topic.
#[test]
#[ignore = "needs ROS 2"]
fn an_undeclared_topic_ends_the_node() {
    for kind in ["py", "cpp"] {
        let deployment = Deployment::new(&[module("spy", kind, "undeclared").output("text", TEXT)]);
        let start = Instant::now();
        let apply = deployment.apply();
        println!("{kind}: apply failed after {:?}", start.elapsed());
        assert!(!apply.status.success());
        let logs = deployment.logs();
        let leaf = format!(
            "leaf `{}/spy` does not declare topic `/secret`",
            deployment.name
        );
        assert!(logs.contains(&leaf), "{kind}: {logs}");
        assert!(deployment.ready_since("spy").is_none());
    }
}

/// Every other refusal names its reason, and the node goes on after it.
#[test]
#[ignore = "needs ROS 2"]
fn refusals_name_their_reason() {
    let deployment = Deployment::start(&[module("node", "py", "refusals").output("text", TEXT)]);
    let refused = deployment.notes("node", "refused");
    for (what, reason) in [
        ("topic:", "does not declare topic `/secret`"),
        ("service:", "does not declare service `/secret_service`"),
        ("client:", "does not declare service `/secret_service`"),
        ("type:", "differs from actual type 'sensor_msgs.msg.Image'"),
        (
            "latched:",
            "transient local needs `retention: last` on the port",
        ),
        ("child 1:", "one leaf is one process"),
        ("fork 42", ""),
    ] {
        let line = refused.iter().find(|line| line.starts_with(what));
        assert!(
            line.is_some_and(|line| line.contains(reason)),
            "{what} {refused:#?}"
        );
    }
    // rcl replaces the text of a refused subscription by one of its own: the log has it.
    let reason = "declares topic `/text` as an output, and the node subscribes to it";
    let logs = deployment.logs();
    assert!(logs.contains(reason), "{logs}");
}

/// Nothing but the declared ports carries data, although the nodes log and have parameters.
#[test]
#[ignore = "needs ROS 2"]
fn what_every_node_opens_stays_inside_the_process() {
    let deployment = Deployment::start(&[
        module("tpy", "py", "talk").talks(),
        module("tcpp", "cpp", "talk").talks(),
    ]);
    let wanted = [
        "tcpp/image",
        "tcpp/path",
        "tcpp/text",
        "tpy/image",
        "tpy/path",
        "tpy/text",
    ];
    deployment.eventually("data of every port", || {
        wanted
            .iter()
            .all(|port| deployment.published().iter().any(|seen| seen == port))
    });
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(deployment.published(), wanted);
    let logs = deployment.logs();
    assert!(logs.contains("this line goes to /rosout"), "{logs}");
    assert_eq!(
        logs.matches("stay inside this process").count(),
        2,
        "once per node: {logs}"
    );
}

/// The node opens its second topic 2 s after the first.
#[test]
#[ignore = "needs ROS 2"]
fn readiness_waits_for_the_last_declared_topic() {
    let deployment = Deployment::new(&[module("slow", "py", "slow")
        .output("text", TEXT)
        .output("more", TEXT)]);
    std::thread::scope(|scope| {
        let apply = scope.spawn(|| deployment.apply());
        deployment.eventually("the second topic", || {
            // Looked at in this order: ready must not be seen first.
            let ready = deployment.ready_since("slow").is_some();
            let opening = !deployment.notes("slow", "opening").is_empty();
            assert!(opening || !ready, "ready before the last topic was opened");
            opening
        });
        assert!(
            apply.join().unwrap().status.success(),
            "{}",
            deployment.logs()
        );
    });
    assert!(deployment.ready_since("slow").is_some());
}

fn millis(times: &[Duration]) -> String {
    let times: Vec<_> = times
        .iter()
        .map(|time| format!("{} ms", time.as_millis()))
        .collect();
    times.join(", ")
}

/// A ROS node ends as fast as a native module, and with its own cleanup.
#[test]
#[ignore = "needs ROS 2"]
fn stop_while_spinning() {
    for (what, programs) in [
        ("SIGINT as usual", KINDS),
        (
            "SIGINT ignored",
            ["py-ignoring", "cpp-ignoring", "native-ignoring"],
        ),
    ] {
        let modules = [
            ("py", programs[0]),
            ("cpp", programs[1]),
            ("native", programs[2]),
        ];
        let deployment = Deployment::start(
            &modules.map(|(name, program)| module(name, program, "talk").talks()),
        );
        let (stop, times) = deployment.stop(&KINDS);
        println!(
            "stop, {what} (py, cpp, native): {}; exit {:?}",
            millis(&times),
            stop.status.code()
        );
        assert!(
            stop.status.success(),
            "{}",
            String::from_utf8_lossy(&stop.stderr)
        );
        for (kind, time) in KINDS.iter().zip(times) {
            assert!(
                time < Duration::from_secs(2),
                "{what}: {kind} took {time:?}"
            );
            assert_eq!(
                deployment.notes(kind, "clean").len(),
                1,
                "{what}: {kind} cleaned up\n{}",
                deployment.logs()
            );
        }
    }
}

/// A node that hangs is killed when a native module that hangs is, and holds up no other.
#[test]
#[ignore = "needs ROS 2"]
fn stop_with_a_hung_callback() {
    let deployment = Deployment::start(&[
        module("talker", "py", "talk").talks(),
        module("py", "py", "hang").input("text", TEXT, &["talker"]),
        module("cpp", "cpp", "hang").input("text", TEXT, &["talker"]),
        module("native", "native", "hang").input("text", TEXT, &["talker"]),
    ]);
    for kind in KINDS {
        deployment.eventually(kind, || !deployment.notes(kind, "hung").is_empty());
    }
    let (stop, times) = deployment.stop(&["talker", "py", "cpp", "native"]);
    println!(
        "stop, hung callback (talker, then hung py, cpp, native): {}; exit {:?}",
        millis(&times),
        stop.status.code()
    );
    assert!(
        stop.status.success(),
        "{}",
        String::from_utf8_lossy(&stop.stderr)
    );
    assert!(
        times[0] < Duration::from_secs(2),
        "the talker waited for the others"
    );
    assert!(times.iter().all(|time| *time < KILLED_BY), "{times:?}");
    assert_eq!(deployment.notes("talker", "clean").len(), 1);
}

/// Between its start and its first `spin` a node is stopped as well.
#[test]
#[ignore = "needs ROS 2"]
fn stop_before_the_first_spin() {
    let deployment = Deployment::start(&[
        module("node", "py", "unspun").talks(),
        module("ignoring", "py-ignoring", "unspun").talks(),
    ]);
    let (stop, times) = deployment.stop(&["node", "ignoring"]);
    println!(
        "stop before spin (py, py ignoring SIGINT): {}",
        millis(&times)
    );
    assert!(stop.status.success());
    assert!(times[1] < KILLED_BY, "{times:?}");
    // As under any other middleware: SIGINT wakes it out of its sleep.
    let clean = deployment.notes("node", "clean").len();
    assert_eq!(clean, 1, "{}", deployment.logs());
    assert!(times[0] < Duration::from_secs(2), "{times:?}");
}

/// The owner is killed: each node ends by itself.
#[test]
#[ignore = "needs ROS 2"]
fn the_end_of_the_owner_ends_the_nodes() {
    let deployment = Deployment::start(&[
        module("talker", "py", "talk").talks(),
        module("cpp", "cpp", "talk").talks(),
        module("native", "native", "talk").talks(),
        module("hung", "cpp", "hang").input("text", TEXT, &["talker"]),
        module("hungnative", "native", "hang").input("text", TEXT, &["talker"]),
    ]);
    deployment.eventually("hung", || !deployment.notes("hung", "hung").is_empty());
    let times = deployment.kill_owner(&["talker", "cpp", "native", "hung", "hungnative"]);
    println!(
        "owner killed (py, cpp, native, hung cpp, hung native): {}",
        millis(&times)
    );
    assert!(
        times[..3].iter().all(|time| *time < Duration::from_secs(2)),
        "{times:?}"
    );
    assert!(times[3..].iter().all(|time| *time < KILLED_BY), "{times:?}");
    for kind in ["talker", "cpp", "native"] {
        assert_eq!(
            deployment.notes(kind, "clean").len(),
            1,
            "{kind} cleaned up"
        );
    }
}

/// A node that is killed is started again by the owner and is heard again.
#[test]
#[ignore = "needs ROS 2"]
fn a_restarted_node_works_again() {
    for kind in ["py", "cpp"] {
        let deployment = Deployment::start(&[
            module("talker", kind, "talk")
                .talks()
                .call("restart", "always"),
            module("lpy", "py", "listen").listens(&["talker"]),
        ]);
        let heard = || deployment.notes("lpy", "heard").len();
        deployment.eventually("the first node", || heard() > 60);
        let first = deployment.pid("talker");
        kill(first);
        gone(&[first], Instant::now());
        let before = heard();
        let count =
            |line: &String| -> Option<u32> { line.strip_prefix("text talker ")?.parse().ok() };
        let highest = deployment
            .notes("lpy", "heard")
            .iter()
            .filter_map(count)
            .max();
        // Its first messages may come before the listener is connected to it.
        deployment.eventually("the second node", || {
            let heard = deployment.notes("lpy", "heard");
            let after = heard[before..].iter().filter_map(count);
            deployment.pid("talker") != first && after.filter(|n| Some(*n) < highest).count() > 2
        });
    }
}

/// Two nodes in one process, and a node that shuts ROS down and initializes it again.
#[test]
#[ignore = "needs ROS 2"]
fn two_nodes_in_one_process_and_a_second_init() {
    let deployment = Deployment::start(&[
        module("map", "cpp", "latch").output("map", json!({"type": TEXT, "retention": "last"})),
        module("pair", "py", "pair").talks().input(
            "map",
            json!({"type": TEXT, "replay": "last"}),
            &["map"],
        ),
        module("again", "py", "again").talks(),
        module("lcpp", "cpp", "listen").listens(&["pair", "again"]),
    ]);
    deployment.eventually("the second node", || {
        deployment.notes("pair", "heard") == ["map map"]
    });
    for talker in ["pair", "again"] {
        deployment.eventually(talker, || {
            let heard = deployment.notes("lcpp", "heard");
            heard
                .iter()
                .any(|line| *line == format!("image {talker} 10"))
        });
    }
    let (stop, times) = deployment.stop(&["pair", "again"]);
    println!("stop (two nodes, second init): {}", millis(&times));
    assert!(stop.status.success());
    assert!(
        times.iter().all(|time| *time < Duration::from_secs(2)),
        "{times:?}"
    );
}

/// What a pre-shutdown callback publishes is the last that goes out.
#[test]
#[ignore = "needs ROS 2"]
fn the_last_word_of_a_pre_shutdown_callback_arrives() {
    let deployment = Deployment::start(&[module("node", "cpp", "farewell").output("text", TEXT)]);
    let (stop, _) = deployment.stop(&["node"]);
    assert!(stop.status.success());
    deployment.eventually("the farewell", || {
        deployment
            .published()
            .iter()
            .any(|seen| seen == "node/text")
    });
}

/// Without a leaf a process has an empty graph and no bus, and ROS tools do not fail for it.
#[test]
#[ignore = "needs ROS 2"]
fn a_process_that_reiny_did_not_start_sees_nothing_and_says_nothing() {
    let library = std::env::current_exe().unwrap();
    let library = library.parent().unwrap().parent().unwrap();
    let path = std::env::var("LD_LIBRARY_PATH").unwrap_or_default();
    let run = |program: &str, arguments: &[&str]| {
        let output = Command::new(program)
            .args(arguments)
            .env("RMW_IMPLEMENTATION", "rmw_reiny")
            .env("LD_LIBRARY_PATH", format!("{}:{path}", library.display()))
            .output()
            .unwrap();
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        (
            output.status.code(),
            text(&output.stdout),
            text(&output.stderr),
        )
    };
    for list in ["topic", "node", "service"] {
        let (code, out, error) = run("ros2", &[list, "list", "--no-daemon"]);
        assert_eq!(
            (code, out.as_str()),
            (Some(0), ""),
            "ros2 {list} list: {error}"
        );
    }
    let node = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/nodes/node.py");
    let notes = tempfile::tempdir().unwrap();
    let directory = notes.path().to_str().unwrap();
    let (code, _, error) = run("python3", &[node, "talk", directory, "stray"]);
    assert_eq!(code, Some(1), "{error}");
    assert!(
        error.contains("was not started by reiny from a leaf"),
        "{error}"
    );
}

/// A setting that this version cannot carry out is refused at the start, by name.
#[test]
#[ignore = "needs ROS 2"]
fn open_mode_and_services_are_refused_for_now() {
    let service = json!({
        "type": "std_srvs.srv.SetBool_Request", "response": "std_srvs.srv.SetBool_Response",
    });
    for (module, reason) in [
        (
            module("node", "py", "talk")
                .talks()
                .call("undeclared_topics", "open"),
            "`undeclared_topics: open` is not supported yet",
        ),
        (
            module("node", "cpp", "talk")
                .talks()
                .output("enable", service),
            "`/enable` is a service, which rmw_reiny does not support yet",
        ),
    ] {
        let deployment = Deployment::new(&[module]);
        assert!(!deployment.apply().status.success());
        let logs = deployment.logs();
        assert!(logs.contains(reason), "{logs}");
        assert_eq!(deployment.published(), Vec::<String>::new());
    }
}

/// A node answers `@schema`, with the type that `protoc` makes of the same message.
#[test]
#[ignore = "needs ROS 2"]
fn the_types_of_a_node_are_described_on_the_bus() {
    let deployment = Deployment::start(&[
        module("talker", "cpp", "talk").talks(),
        module("listener", "py", "listen").listens(&["talker"]),
    ]);
    for (module, side) in [("talker", "@out"), ("listener", "@in")] {
        for (port, ty) in [("text", TEXT), ("path", PATH), ("image", IMAGE)] {
            let set = deployment.described(&format!("{module}/{side}/{port}/{ty}"), ty);
            let fingerprint = reiny_build::message_fingerprint(&set, ty).unwrap();
            assert_eq!(
                fingerprint,
                Some(deployment::fingerprint(ty)),
                "{module} {port}"
            );
        }
    }
}
