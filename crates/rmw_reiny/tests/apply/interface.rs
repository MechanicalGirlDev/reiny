//! What rcl and rclcpp rely on beyond the plain way of a message. `tests/nodes/direct.cpp` calls
//! the middleware functions themselves and notes what is wrong.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use serde_json::json;

use crate::deployment::{Deployment, HUMBLE, Module, TEXT, built, kill, module};

/// Run one part of `direct.cpp` and return its deployment when it is done and nothing was wrong.
fn direct(mode: &'static str) -> Deployment {
    let deployment = Deployment::new(&[module("direct", "direct", mode)
        .output("text", TEXT)
        .output("map", json!({"type": TEXT, "retention": "last"}))
        .output("limits", "rcl_interfaces.msg.ParameterDescriptor")
        .input("back", TEXT, &["direct.text"])]);
    let apply = deployment.apply();
    let said = String::from_utf8_lossy(&apply.stderr).into_owned();
    let wrong = deployment.notes("direct", "wrong");
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(apply.status.success(), "{said}\n{}", deployment.logs());
    deployment.eventually(mode, || {
        let runs = std::path::Path::new(&format!("/proc/{}", deployment.pid("direct"))).exists();
        let done = !deployment.notes("direct", "done").is_empty();
        assert!(done || runs, "the process ended\n{}", deployment.logs());
        done
    });
    let wrong = deployment.notes("direct", "wrong");
    assert!(wrong.is_empty(), "{wrong:#?}");
    deployment
}

/// The functions of the middleware interface that a library defines.
fn functions(library: &Path) -> BTreeSet<String> {
    let nm = Command::new("nm")
        .args(["-D", "--defined-only"])
        .arg(library)
        .output()
        .unwrap();
    assert!(
        nm.status.success(),
        "{}",
        String::from_utf8_lossy(&nm.stderr)
    );
    let text = String::from_utf8(nm.stdout).unwrap();
    let names = text.lines().filter_map(|line| line.rsplit(' ').next());
    names
        .filter(|name| name.starts_with("rmw_") && !name.starts_with("rmw_reiny_"))
        .map(str::to_owned)
        .collect()
}

/// `librmw_implementation` forwards each of its functions to one of the same name here. One that
/// is missing leaves an error text behind at each start, and is an error when a node calls it.
#[test]
#[ignore = "needs ROS 2"]
fn every_function_that_ros_looks_up_is_there_and_no_other() {
    let ros = std::env::var("AMENT_PREFIX_PATH").expect("source ROS first");
    let asked = functions(&Path::new(&ros).join("lib/librmw_implementation.so"));
    let here = functions(&built().join("librmw_reiny.so"));
    println!("{} functions", asked.len());
    assert!(asked.len() > 80, "{asked:?}");
    assert_eq!(asked, here);
}

/// What Fast CDR throws for becomes the error of `rmw_publish`, and the node goes on.
#[test]
#[ignore = "needs ROS 2"]
fn an_exception_of_the_serialiser_is_an_error() {
    let refused = direct("exceptions").notes("direct", "refused");
    println!("{refused:#?}");
    let expected = [
        // In Lyrical what Fast CDR throws has no text, only its type.
        if cfg!(feature = "lyrical") {
            "cannot serialize a std_msgs.msg.String: an exception of the type N8eprosima7fastcdr9exception17BadParamExceptionE"
        } else {
            "cannot serialize a std_msgs.msg.String: The string contains null characters"
        },
        "cannot serialize a rcl_interfaces.msg.ParameterDescriptor: ROS gives no reason; a sequence",
    ];
    // The Fast CDR of Humble does not throw for a NUL: it sends the text before it, which
    // `direct.cpp` checks. That a throw is caught is then shown by the unit test of `shim` only.
    let expected = &expected[usize::from(HUMBLE)..];
    for (line, text) in refused.iter().zip(expected) {
        assert!(line.contains(text), "{line}");
    }
    assert_eq!(refused.len(), expected.len());
}

/// Every exported function that can succeed without a service or an event.
#[test]
#[ignore = "needs ROS 2"]
fn success_leaves_no_error_text_behind() {
    direct("errors");
}

#[test]
#[ignore = "needs ROS 2"]
fn publishing_writes_nothing_that_threads_share() {
    direct("shared");
}

#[test]
#[ignore = "needs ROS 2"]
fn a_wait_refuses_null_entries() {
    direct("waits");
}

#[test]
#[ignore = "needs ROS 2"]
fn the_actual_qos_is_concrete() {
    let deployment = direct("qualities");
    let inside = "keep_last 256 reliable volatile automatic ---";
    let of_one = [
        format!("/rosout {inside}"),
        "/map keep_last 1 reliable transient_local automatic ---".to_owned(),
        format!("/text {inside}"),
        format!("/parameter_events {inside}"),
    ];
    // "System default" and, which Humble does not have, "best available".
    let asked = if HUMBLE {
        of_one.to_vec()
    } else {
        [&of_one[..], &of_one].concat()
    };
    assert_eq!(deployment.notes("direct", "qos"), asked);
    let refused = deployment.notes("direct", "keep-all");
    assert!(
        refused[0].contains("use keep last with depth 1"),
        "{refused:?}"
    );
    let reason = |line: &String| line.split(" at ").next().unwrap().to_owned();
    assert!(
        refused
            .iter()
            .all(|line| reason(line) == reason(&refused[0])),
        "{refused:?}"
    );
}

#[test]
#[ignore = "needs ROS 2"]
fn endpoints_are_counted() {
    direct("counts");
}

/// What the executors that do not wait register, as that of the recorder and the player of
/// Lyrical: a function for new messages, requests, answers and losses.
#[test]
#[ignore = "needs ROS 2"]
fn a_registered_function_is_told_of_new_data() {
    direct("callbacks");
}

fn talker(mode: &'static str) -> Module {
    module("talker", "cpp", mode).output("text", TEXT)
}

/// As `image_transport` does, the talker publishes only if somebody listens. Before, it publishes
/// a string that cannot be serialized. The listener follows how many publishers there are.
#[test]
#[ignore = "needs ROS 2"]
fn a_node_that_saves_work_without_readers_is_heard() {
    let deployment = Deployment::start(&[
        talker("lazy").call("restart", "always"),
        module("watcher", "cpp", "watch").input("text", TEXT, &["talker"]),
    ]);
    let counts = || deployment.notes("watcher", "publishers");
    let heard = || deployment.notes("watcher", "heard").len();
    deployment.eventually("a message", || heard() > 3);
    deployment.eventually("one publisher", || {
        counts().last().is_some_and(|last| last == "1 1")
    });
    let refused = deployment.notes("talker", "refused");
    // Humble sends the text before the NUL.
    let expected = if HUMBLE {
        "accepted"
    } else {
        "std_msgs.msg.String"
    };
    assert!(refused[0].contains(expected), "{refused:?}");
    let before = counts().len();
    kill(deployment.pid("talker"));
    deployment.eventually("none, and one again", || {
        counts()[before..].ends_with(&["1 1".into()])
    });
    assert_eq!(counts()[before], "0 0");
}

/// rclcpp drops a message whose gid is that of a publisher in the same process, since it has
/// delivered that inside. Here it has not: the reader inside listens on another topic.
#[test]
#[ignore = "needs ROS 2"]
fn intra_process_communication_drops_nothing() {
    let deployment = Deployment::start(&[
        talker("intra").input("back", TEXT, &["talker.text"]),
        module("watcher", "cpp", "watch").input("text", TEXT, &["talker"]),
    ]);
    for (reader, topic) in [("watcher", "text"), ("talker", "back")] {
        for publisher in ["one", "two"] {
            let start = format!("{topic} {publisher} ");
            deployment.eventually(&format!("{reader}: {start}"), || {
                let heard = deployment.notes(reader, "heard");
                heard.iter().filter(|line| line.starts_with(&start)).count() > 3
            });
        }
    }
    // On one topic a leaf either publishes or subscribes.
    let refused = deployment.notes("talker", "refused");
    assert_eq!(refused.len(), 1, "{refused:?}");
}

/// rclpy hands a string over as C does, where it ends at the first NUL.
#[test]
#[ignore = "needs ROS 2"]
fn a_string_of_rclpy_is_cut_at_a_nul() {
    let deployment = Deployment::start(&[
        module("talker", "py", "nul").output("text", TEXT),
        module("watcher", "cpp", "watch").input("text", TEXT, &["talker"]),
    ]);
    deployment.eventually("a message", || {
        !deployment.notes("watcher", "heard").is_empty()
    });
    assert_eq!(deployment.notes("watcher", "heard")[0], "text cut here");
    assert!(!deployment.logs().contains("cannot serialize"));
}

/// A wait set of rclcpp grows after it was created, which rcl does not tell the middleware.
#[test]
#[ignore = "needs ROS 2"]
fn a_wait_set_can_grow() {
    let deployment = Deployment::start(&[
        talker("lazy"),
        module("grower", "cpp", "grow").input("text", TEXT, &["talker"]),
    ]);
    deployment.eventually("the wait", || {
        !deployment.notes("grower", "waited").is_empty()
    });
    assert_eq!(deployment.notes("grower", "waited"), ["ready"]);
}
