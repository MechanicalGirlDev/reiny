//! Services: ROS nodes and native modules as servers and clients of each other.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::deployment::{Deployment, HUMBLE, Module, Router, TEXT, gone, kill, module, signal};
use crate::stop::{BOTH, cleaned_up, compare, wait_for};

const KINDS: [&str; 3] = ["py-services", "cpp-services", "native-services"];
const ROS: [&str; 2] = ["py-services", "cpp-services"];

fn rpc(name: &str) -> Value {
    json!({"type": format!("{name}_Request"), "response": format!("{name}_Response")})
}

fn server(name: &'static str, kind: &'static str, mode: &'static str) -> Module {
    module(name, kind, mode)
        .output("enable", rpc("std_srvs.srv.SetBool"))
        .output("set", rpc("rcl_interfaces.srv.SetParameters"))
}

fn client(name: &'static str, kind: &'static str, mode: &'static str, of: &str) -> Module {
    module(name, kind, mode)
        .input("enable", rpc("std_srvs.srv.SetBool"), &[of])
        .input("set", rpc("rcl_interfaces.srv.SetParameters"), &[of])
}

fn no_bad_answer(deployment: &Deployment, clients: &[&str]) {
    for client in clients {
        let heard = deployment.notes(client, "heard");
        let bad: Vec<_> = heard.iter().filter(|line| line.contains("BAD")).collect();
        assert!(bad.is_empty(), "{client}: {bad:?}");
    }
}

/// Every kind of server with a client of every kind at once. The clients compare each answer with
/// what their own request must give.
#[test]
#[ignore = "needs ROS 2"]
fn servers_and_clients_in_all_pairs() {
    let clients = ["py", "cpp", "native"];
    for kind in KINDS {
        let mut modules = vec![server("server", kind, "serve")];
        modules.extend(
            clients
                .iter()
                .zip(KINDS)
                .map(|(name, kind)| client(name, kind, "ask", "server")),
        );
        let deployment = Deployment::start(&modules);
        for name in clients {
            deployment.eventually(name, || {
                no_bad_answer(&deployment, &[name]);
                let heard = deployment.notes(name, "heard");
                let count = |what| heard.iter().filter(|line| line.starts_with(what)).count();
                count("set ") > 20 && count("enable ") > 20
            });
            let heard = deployment.notes(name, "heard");
            let server = |line: &&String| line.starts_with("enable ") && !line.ends_with(" server");
            assert_eq!(heard.iter().find(server), None);
        }
        println!("{kind} served py, cpp and native at once");
    }
}

/// The server holds the requests of three clients and answers from the middle.
#[test]
#[ignore = "needs ROS 2"]
fn deferred_answers_out_of_order_reach_their_requests() {
    for kind in KINDS {
        let clients = ["py", "cpp", "native"];
        let mut modules = vec![server("server", kind, "defer")];
        modules.extend(
            clients
                .iter()
                .zip(KINDS)
                .map(|(name, kind)| client(name, kind, "burst", "server")),
        );
        let deployment = Deployment::start(&modules);
        for name in clients {
            deployment.eventually(name, || deployment.notes(name, "heard").len() == 6);
            let heard: BTreeSet<_> = deployment.notes(name, "heard").into_iter().collect();
            let wanted: BTreeSet<_> = (1..=6).map(|n| format!("set {n}")).collect();
            assert_eq!(heard, wanted, "{kind}, {name}");
        }
        let mut order = deployment.notes("server", "served");
        let mut answered = Vec::new();
        while !order.is_empty() {
            answered.push(order.remove(order.len() / 2));
        }
        assert_eq!(answered, deployment.notes("server", "answered"), "{kind}");
    }
}

/// A request to a service that is not there is lost, as the log says, and is not sent again later.
/// The server is not ready before its last service is open.
#[test]
#[ignore = "needs ROS 2"]
fn a_server_that_comes_later() {
    for kind in ROS {
        let deployment = Deployment::new(&[
            server("server", kind, "opening"),
            client("py", ROS[0], "early", "server"),
            client("cpp", ROS[1], "early", "server"),
            client("orphan", ROS[0], "orphan", "server"),
        ]);
        std::thread::scope(|scope| {
            let apply = scope.spawn(|| deployment.apply());
            for name in ["py", "cpp"] {
                deployment.eventually(name, || deployment.notes(name, "early").len() == 2);
                let early = deployment.notes(name, "early");
                assert_eq!(early, ["available False", "answered False"], "{name}");
            }
            wait_for(&deployment, "early", &["orphan"]);
            deployment.eventually("the log", || {
                deployment
                    .logs()
                    .matches("gets no answer: no reply")
                    .count()
                    == 3
            });
            assert!(deployment.ready_since("server").is_none());
            deployment.open_the_gate();
            assert!(apply.join().unwrap().status.success());
        });
        assert!(deployment.ready_since("server").is_some());
        for name in ["py", "cpp"] {
            deployment.eventually(name, || !deployment.notes(name, "lost").is_empty());
            assert_eq!(deployment.notes(name, "heard"), ["set 2"]);
            assert_eq!(deployment.notes(name, "lost")[0], "answered False");
        }
        let served = deployment.notes("server", "served");
        assert!(served.iter().all(|line| line.ends_with(" 2")), "{served:?}");
        assert_eq!(served.len(), 2);
        let said = deployment.logs();
        assert_eq!(
            said.matches("gets no answer: no reply").count(),
            3,
            "{said}"
        );
    }
}

/// The server is killed over a request: nobody answers it, and nobody repeats it.
#[test]
#[ignore = "needs ROS 2"]
fn a_server_that_dies_over_a_request() {
    for kind in ROS {
        let deployment = Deployment::start(&[
            server("server", kind, "once").call("restart", "always"),
            client("py", ROS[0], "again", "server"),
            client("cpp", ROS[1], "again", "server"),
        ]);
        let served = || deployment.notes("server", "served");
        deployment.eventually("both requests", || served().len() == 2);
        let first = deployment.pid("server");
        kill(first);
        gone(&[first], Instant::now());
        deployment.eventually("the next server", || deployment.pid("server") != first);
        // Its services are present before it is ready.
        std::thread::sleep(Duration::from_secs(1));
        deployment.open_the_gate();
        for name in ["py", "cpp"] {
            deployment.eventually(name, || !deployment.notes(name, "lost").is_empty());
            assert_eq!(deployment.notes(name, "heard"), ["set 2"], "{kind}");
            assert_eq!(deployment.notes(name, "lost")[0], "answered False");
        }
        let numbers: Vec<_> = served()
            .iter()
            .map(|line| line.rsplit_once(' ').unwrap().1.to_owned())
            .collect();
        assert_eq!(numbers, ["1", "1", "2", "2"], "{kind}");
    }
}

/// Servers and clients are killed again and again while requests are under way.
#[test]
#[ignore = "needs ROS 2"]
fn a_request_runs_at_most_once() {
    let restarts = |module: Module| module.call("restart", "always");
    let deployment = Deployment::start(&[
        restarts(server("spy", ROS[0], "serve")),
        restarts(server("scpp", ROS[1], "serve")),
        restarts(client("cpy", ROS[0], "ask", "scpp")),
        restarts(client("ccpp", ROS[1], "ask", "spy")),
        restarts(client("cnative", KINDS[2], "ask", "scpp")),
    ]);
    let clients = ["cpy", "ccpp", "cnative"];
    for victim in ["spy", "scpp", "cpy", "ccpp", "spy", "scpp", "cnative"] {
        let heard = || clients.map(|client| deployment.notes(client, "heard").len());
        let before = heard();
        deployment.eventually("answers", || {
            heard()
                .iter()
                .zip(before)
                .all(|(now, before)| *now > before + 20)
        });
        let pid = deployment.pid(victim);
        kill(pid);
        gone(&[pid], Instant::now());
        deployment.eventually(victim, || deployment.pid(victim) != pid);
    }
    let before = clients.map(|client| deployment.notes(client, "heard").len());
    deployment.eventually("answers at the end", || {
        let heard = clients.map(|client| deployment.notes(client, "heard").len());
        heard
            .iter()
            .zip(before)
            .all(|(now, before)| *now > before + 20)
    });
    no_bad_answer(&deployment, &clients);
    for server in ["spy", "scpp"] {
        let served = deployment.notes(server, "served");
        let once: BTreeSet<_> = served.iter().collect();
        println!("{server}: {} requests, each at most once", served.len());
        assert_eq!(once.len(), served.len(), "{server} got a request twice");
    }
}

/// The only open requests are those of the stop: one that nobody will ever answer, at its client
/// and at its server.
#[test]
#[ignore = "needs ROS 2"]
fn stop_with_an_open_request() {
    for end in BOTH {
        let deployment = Deployment::start(&[
            server("mutepy", KINDS[0], "mute"),
            server("mutecpp", KINDS[1], "mute"),
            server("mutenative", KINDS[2], "mute"),
            client("py", KINDS[0], "waiting", "mutecpp"),
            client("cpp", KINDS[1], "waiting", "mutenative"),
            client("native", KINDS[2], "waiting", "mutepy"),
        ]);
        let servers = ["mutepy", "mutecpp", "mutenative"];
        wait_for(&deployment, "served", &servers);
        let rows: [(&str, &[&str]); 2] = [
            ("native", &["py", "cpp"]),
            ("mutenative", &["mutepy", "mutecpp"]),
        ];
        compare("open request", &deployment, end, &rows);
        cleaned_up(&deployment, &["py", "cpp", "native"]);
        cleaned_up(&deployment, &servers);
        no_bad_answer(&deployment, &["native"]);
    }
}

/// "Stop the motor", and the client is cleaned up at once: the request still goes out.
#[test]
#[ignore = "needs ROS 2"]
fn a_request_outlives_its_client() {
    for kind in ROS {
        let deployment = Deployment::start(&[
            server("server", KINDS[2], "serve"),
            client("node", kind, "drop", "server"),
        ]);
        wait_for(&deployment, "sent", &["node"]);
        let served = || deployment.notes("server", "served");
        let last = Instant::now() + Duration::from_secs(10);
        while served().len() < 200 && Instant::now() < last {
            std::thread::sleep(Duration::from_millis(50));
        }
        println!("{kind}: {} of 200 requests were served", served().len());
        let numbers: Vec<_> = served()
            .iter()
            .map(|line| line.rsplit_once(' ').unwrap().1.parse::<usize>().unwrap())
            .collect();
        assert_eq!(numbers, (1..=200).collect::<Vec<_>>(), "{kind}");
    }
}

/// Large requests while nothing takes them: a node gets an error before they fill the memory, and
/// stops like a native module.
#[test]
#[ignore = "needs ROS 2"]
fn stop_while_calls_cannot_get_on() {
    let clients = ["py", "cpp", "native"];
    for end in BOTH {
        for what in ["server suspended", "router suspended"] {
            let router = Router::start();
            let mut modules = vec![server("server", KINDS[2], "sink")];
            modules.extend(
                clients
                    .iter()
                    .zip(KINDS)
                    .map(|(name, kind)| client(name, kind, "flood", "server")),
            );
            let deployment = Deployment::behind(Some(router.endpoint.clone()), &modules);
            let apply = deployment.apply();
            assert!(apply.status.success(), "{}", deployment.logs());
            wait_for(&deployment, "flooding", &clients);
            if what == "server suspended" {
                signal(deployment.pid("server"), libc::SIGSTOP);
            } else {
                router.suspend();
            }
            std::thread::sleep(Duration::from_secs(3));
            let held = clients.map(|name| deployment.resident(name));
            println!("MEMORY calling, {what}: py, cpp, native {held:?} MiB");
            compare(what, &deployment, end, &[("native", &["py", "cpp"])]);
            cleaned_up(&deployment, &["py", "cpp"]);
            for (name, held) in ["py", "cpp"].iter().zip(held) {
                // 256 requests of 1 MiB, and the node itself.
                assert!(held < 600, "{name} holds {held} MiB");
                let refused = deployment.notes(name, "refused");
                assert!(
                    refused
                        .first()
                        .is_some_and(|line| line.contains("wait to be sent")),
                    "{name}: {:?}",
                    refused.first()
                );
            }
        }
    }
}

/// Bytes that are no message of the type: the caller gets the reason, the node never sees them,
/// and the service goes on.
#[test]
#[ignore = "needs ROS 2"]
fn a_request_that_cannot_be_converted() {
    for kind in ROS {
        let deployment = Deployment::start(&[
            server("server", kind, "serve"),
            client("caller", KINDS[2], "garbage", "server"),
        ]);
        deployment.eventually("answers", || deployment.notes("caller", "heard").len() == 6);
        no_bad_answer(&deployment, &["caller"]);
        assert_eq!(deployment.notes("server", "served").len(), 6);
        let failed = deployment.notes("caller", "failed");
        println!("{kind}: {failed:?}");
        assert_eq!(failed.len(), 1);
        let why = failed[0]
            .strip_prefix("server replied with error: ")
            .unwrap();
        let logs = deployment.logs();
        let said = logs
            .lines()
            .find(|line| line.contains("refusing a request"));
        assert!(
            said.is_some_and(|line| line.contains(why) && line.contains("/set")),
            "{logs}"
        );
    }
}

/// A leaf can let one of the services that every node has onto the bus.
#[test]
#[ignore = "needs ROS 2"]
fn a_declared_parameter_service_is_reached_from_outside() {
    for kind in ROS {
        let get = || rpc("rcl_interfaces.srv.GetParameters");
        let deployment = Deployment::start(&[
            module("node", kind, "idle")
                .output("parameters", get())
                .named("parameters", "/node/get_parameters"),
            module("asker", ROS[0], "parameters").input("parameters", get(), &["node"]),
        ]);
        deployment.eventually("the value", || {
            !deployment.notes("asker", "heard").is_empty()
        });
        // PARAMETER_BOOL and its value.
        assert_eq!(deployment.notes("asker", "heard"), ["1:False"], "{kind}");
    }
}

/// The C functions themselves, in the cases that the client libraries do not get into.
/// `tests/nodes/direct.cpp` notes what is wrong.
#[test]
#[ignore = "needs ROS 2"]
fn the_functions_of_services() {
    let deployment = Deployment::new(&[module("direct", "direct", "services")
        .output("serve", rpc("std_srvs.srv.SetBool"))
        .input("ask", rpc("std_srvs.srv.SetBool"), &["direct.serve"])
        .output("text", TEXT)]);
    let apply = deployment.apply();
    deployment.eventually("the end", || {
        let runs = std::path::Path::new(&format!("/proc/{}", deployment.pid("direct"))).exists();
        let done = !deployment.notes("direct", "done").is_empty();
        assert!(done || runs, "the process ended\n{}", deployment.logs());
        done
    });
    let wrong = deployment.notes("direct", "wrong");
    assert!(wrong.is_empty(), "{wrong:#?}\n{}", deployment.logs());
    assert!(apply.status.success(), "{}", deployment.logs());
    let said = deployment.notes("direct", "said");
    println!("{said:#?}");
    for (what, text) in [
        ("second server", "offers the service already"),
        (
            "not the type of the leaf",
            "rcl_interfaces.srv.GetParameters_Request",
        ),
        (
            "other type",
            "open already with another type than rcl_interfaces.srv.GetParameters_Request",
        ),
        ("as a topic", "but not as a topic"),
        ("topic as a service", "but not as a service"),
        ("call what it offers", "as an output, and the node calls it"),
        ("offer what it calls", "as an input, and the node offers it"),
        (
            "NUL in an answer",
            "cannot serialize a std_srvs.srv.SetBool_Response",
        ),
        (
            "never asked",
            "no request 9223372036854775807 waits for an answer",
        ),
        ("answered twice", "waits for an answer"),
    ] {
        // Humble sends the text before the NUL, which `direct.cpp` checks.
        if HUMBLE && what == "NUL in an answer" {
            continue;
        }
        let line = said.iter().find(|line| line.starts_with(what));
        assert!(
            line.is_some_and(|line| line.contains(text)),
            "{what}: {said:#?}"
        );
    }
}
