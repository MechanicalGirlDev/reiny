//! How fast a node ends, always beside native modules in the same situation: a node may be no
//! slower than they are.

use std::time::{Duration, Instant};

use crate::deployment::{Deployment, Module, Router, TEXT, module, signal};

/// What loses the SIGINT, or waits for anything before it, costs a node the whole grace of 2 s
/// until it is killed. Differences below this are the machine and the client library.
const DEFECT: Duration = Duration::from_millis(1500);

#[derive(Clone, Copy, Debug)]
pub(crate) enum End {
    /// `reiny stop`.
    Stop,
    /// SIGKILL to the owner: the end of its lease.
    OwnerKilled,
}

/// End the deployment. Each row is a native module and the nodes that are in its situation.
pub(crate) fn compare(what: &str, deployment: &Deployment, end: End, rows: &[(&str, &[&str])]) {
    let names: Vec<&str> = rows
        .iter()
        .flat_map(|(native, nodes)| std::iter::once(native).chain(*nodes))
        .copied()
        .collect();
    let times = match end {
        End::Stop => {
            let (stop, times) = deployment.stop(&names);
            let said = String::from_utf8_lossy(&stop.stderr);
            assert!(stop.status.success(), "{what}: {said}");
            times
        }
        End::OwnerKilled => deployment.kill_owner(&names),
    };
    let of = |name: &str| times[names.iter().position(|other| *other == name).unwrap()];
    let shown: Vec<_> = names
        .iter()
        .map(|name| format!("{name} {} ms", of(name).as_millis()))
        .collect();
    println!("TIME {end:?}, {what}: {}", shown.join(", "));
    for (native, nodes) in rows {
        for node in *nodes {
            assert!(
                of(node) < of(native) + DEFECT,
                "{what}, {end:?}: {node} was slower than {native}: {shown:?}\n{}",
                deployment.logs()
            );
        }
    }
}

/// These ended by themselves, with their own cleanup, and were not killed.
pub(crate) fn cleaned_up(deployment: &Deployment, names: &[&str]) {
    for name in names {
        assert_eq!(
            deployment.notes(name, "clean").len(),
            1,
            "{name} did not clean up\n{}",
            deployment.logs()
        );
    }
}

pub(crate) fn wait_for(deployment: &Deployment, what: &str, names: &[&str]) {
    for name in names {
        deployment.eventually(name, || !deployment.notes(name, what).is_empty());
    }
}

/// Apply, and run `test` once each of `names` has noted `what`. Nothing becomes ready.
fn while_starting(deployment: &Deployment, what: &str, names: &[&str], test: impl FnOnce()) {
    std::thread::scope(|scope| {
        let apply = scope.spawn(|| {
            let apply = deployment.apply();
            println!(
                "apply: {}",
                String::from_utf8_lossy(&apply.stderr).trim_end()
            );
            apply
        });
        for name in names {
            deployment.eventually(name, || {
                assert!(!apply.is_finished(), "apply ended before {name} was {what}");
                !deployment.notes(name, what).is_empty()
            });
        }
        test();
        assert!(!apply.join().unwrap().status.success());
    });
}

pub(crate) const BOTH: [End; 2] = [End::Stop, End::OwnerKilled];

#[test]
#[ignore = "needs ROS 2"]
fn stop_while_spinning() {
    for end in BOTH {
        let deployment = Deployment::start(&[
            module("py", "py", "talk").talks(),
            module("cpp", "cpp", "talk").talks(),
            module("native", "native", "talk").talks(),
        ]);
        // See `stop_with_sigint_ignored`.
        wait_for(&deployment, "spinning", &["py"]);
        compare("spinning", &deployment, end, &[("native", &["py", "cpp"])]);
        cleaned_up(&deployment, &["py", "cpp", "native"]);
    }
}

/// As in the background of a script. `bare` has no handler for SIGINT either, which would then be
/// lost.
#[test]
#[ignore = "needs ROS 2"]
fn stop_with_sigint_ignored() {
    for end in BOTH {
        let deployment = Deployment::start(&[
            module("py", "py-ignoring", "talk").talks(),
            module("cpp", "cpp-ignoring", "talk").talks(),
            module("bare", "cpp-ignoring", "bare").talks(),
            module("native", "native-ignoring", "talk").talks(),
        ]);
        let rows: [(&str, &[&str]); 1] = [("native", &["py", "cpp", "bare"])];
        // Opening the last port reports ready before rclpy has its timer and its first wait set.
        // A SIGINT then makes rclpy raise "context is not valid", and the node skips its cleanup.
        // This test stops a spinning node; interrupting startup is tested separately.
        wait_for(&deployment, "spinning", &["py"]);
        compare("SIGINT ignored", &deployment, end, &rows);
        cleaned_up(&deployment, &["py", "cpp", "native"]);
    }
}

/// A node that hangs holds up no other.
#[test]
#[ignore = "needs ROS 2"]
fn stop_with_a_hung_callback() {
    for end in BOTH {
        let deployment = Deployment::start(&[
            module("talker", "py", "talk").talks(),
            module("native", "native", "talk").talks(),
            module("hungpy", "py", "hang").input("text", TEXT, &["talker"]),
            module("hungcpp", "cpp", "hang").input("text", TEXT, &["talker"]),
            module("hungnative", "native", "hang").input("text", TEXT, &["talker"]),
        ]);
        wait_for(&deployment, "hung", &["hungpy", "hungcpp", "hungnative"]);
        let rows: [(&str, &[&str]); 2] = [
            ("native", &["talker"]),
            ("hungnative", &["hungpy", "hungcpp"]),
        ];
        compare("hung callback", &deployment, end, &rows);
        cleaned_up(&deployment, &["talker", "native"]);
    }
}

/// Everything is open, and the node does something else than to spin. What it does can be ended
/// by SIGINT, or is `deaf` to it: then it is killed, as a native module that blocks.
#[test]
#[ignore = "needs ROS 2"]
fn stop_before_the_first_spin() {
    for end in BOTH {
        let deployment = Deployment::start(&[
            module("py", "py", "unspun").talks(),
            module("cpp", "cpp", "unspun").talks(),
            module("native", "native", "unspun").talks(),
            // Python has no handler of its own where SIGINT was ignored at its start.
            module("deafpy", "py-ignoring", "unspun").talks(),
            module("deafcpp", "cpp", "unspun-deaf").output("text", TEXT),
            module("deafnative", "native", "unspun-deaf").output("text", TEXT),
        ]);
        wait_for(&deployment, "waiting", &["py", "cpp", "deafpy", "deafcpp"]);
        let rows: [(&str, &[&str]); 2] = [
            ("native", &["py", "cpp"]),
            ("deafnative", &["deafpy", "deafcpp"]),
        ];
        compare("before spin", &deployment, end, &rows);
        cleaned_up(&deployment, &["py", "cpp", "native"]);
    }
}

/// A SIGINT to the process can be taken by any thread, also by one that is just starting, and then
/// does not wake the main thread out of a sleep. That is rare: so the node looks how it came.
#[test]
#[ignore = "needs ROS 2"]
fn the_main_thread_gets_the_sigint() {
    for end in BOTH {
        let deployment =
            Deployment::start(&[module("node", "cpp", "handler").output("text", TEXT)]);
        match end {
            End::Stop => drop(deployment.stop(&["node"])),
            End::OwnerKilled => drop(deployment.kill_owner(&["node"])),
        }
        assert_eq!(deployment.notes("node", "interrupted"), ["main thread"]);
    }
}

/// Before `rmw_init` nothing of reiny runs in the process yet, as before `run_with`.
#[test]
#[ignore = "needs ROS 2"]
fn stop_before_init() {
    let all = ["py", "cpp", "native"];
    let modules = all.map(|kind| module(kind, kind, "early").talks());
    let deployment = Deployment::new(&modules);
    while_starting(&deployment, "waiting", &all, || {
        let rows: [(&str, &[&str]); 1] = [("native", &["py", "cpp"])];
        compare("before init", &deployment, End::Stop, &rows);
    });
}

/// Inside `rmw_init`, which waits for a router that does not answer.
#[test]
#[ignore = "needs ROS 2"]
fn stop_during_init() {
    for end in BOTH {
        let router = Router::start();
        let all = ["py", "cpp", "native"];
        let modules = all.map(|kind| module(kind, kind, "gated").talks());
        let deployment = Deployment::behind(Some(router.endpoint.clone()), &modules);
        while_starting(&deployment, "pid", &all, || {
            router.suspend();
            deployment.open_the_gate();
            std::thread::sleep(Duration::from_secs(1));
            let rows: [(&str, &[&str]); 1] = [("native", &["py", "cpp"])];
            compare("inside init", &deployment, end, &rows);
            assert!(
                !deployment.logs().contains("launch up"),
                "init had returned"
            );
        });
    }
}

/// After `rmw_init`, and before the last declared topic is open.
#[test]
#[ignore = "needs ROS 2"]
fn stop_before_the_last_topic_is_open() {
    for end in BOTH {
        let two = |module: Module| module.output("text", TEXT).output("more", TEXT);
        let modules = [
            two(module("py", "py", "stall")),
            two(module("cpp", "cpp", "stall")),
            two(module("native", "native", "stall")),
            two(module("deafpy", "py-ignoring", "stall")),
            two(module("deafcpp", "cpp", "stall-deaf")),
            two(module("deafnative", "native", "stall-deaf")),
        ];
        let all = ["py", "cpp", "native", "deafpy", "deafcpp", "deafnative"];
        let deployment = Deployment::new(&modules);
        while_starting(&deployment, "waiting", &all, || {
            let rows: [(&str, &[&str]); 2] = [
                ("native", &["py", "cpp"]),
                ("deafnative", &["deafpy", "deafcpp"]),
            ];
            compare("before the last topic", &deployment, end, &rows);
            cleaned_up(&deployment, &["py", "cpp", "native"]);
        });
    }
}

const FLOODS: [&str; 3] = ["py", "cpp", "native"];

fn floods() -> Vec<Module> {
    let mut modules: Vec<_> = FLOODS
        .map(|kind| module(kind, kind, "flood").talks())
        .into();
    modules.push(module("listener", "native", "listen").listens(&FLOODS));
    modules
}

/// Another thread publishes as fast as it can, texts and images of 2 MiB.
#[test]
#[ignore = "needs ROS 2"]
fn stop_while_publishing_without_a_pause() {
    for end in BOTH {
        let deployment = Deployment::start(&floods());
        wait_for(&deployment, "flooding", &FLOODS);
        compare(
            "publishing",
            &deployment,
            end,
            &[("native", &["py", "cpp"])],
        );
        cleaned_up(&deployment, &FLOODS);
    }
}

/// The same while the only reader is suspended, or the router: nothing takes what is sent.
#[test]
#[ignore = "needs ROS 2"]
fn stop_while_sending_cannot_get_on() {
    for end in BOTH {
        for what in ["reader suspended", "router suspended"] {
            let router = Router::start();
            let deployment = Deployment::behind(Some(router.endpoint.clone()), &floods());
            let apply = deployment.apply();
            assert!(apply.status.success(), "{}", deployment.logs());
            wait_for(&deployment, "flooding", &FLOODS);
            if what == "reader suspended" {
                signal(deployment.pid("listener"), libc::SIGSTOP);
            } else {
                router.suspend();
            }
            // Until every buffer on the way is full.
            let full = Instant::now() + Duration::from_secs(2);
            std::thread::sleep(full - Instant::now());
            let held = FLOODS.map(|name| format!("{name} {} MiB", deployment.resident(name)));
            println!("MEMORY publishing, {what}: {}", held.join(", "));
            compare(what, &deployment, end, &[("native", &["py", "cpp"])]);
            // The native module may be killed here, and the time alone would hide a lost SIGINT.
            cleaned_up(&deployment, &["py", "cpp"]);
        }
    }
}
