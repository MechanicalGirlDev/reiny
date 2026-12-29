//! All engines of one process share one limit for how long `Drop` waits. A test binary of its
//! own, because that limit is the process's.

#![allow(clippy::expect_used)] // tests may fail by panicking

use std::sync::{Mutex, mpsc};
use std::time::{Duration, Instant};

use iceoryx2::prelude::*;
use reiny_core::{CongestionControl, Qos};
use reiny_engine::{Engine, Guard, Key, RawPublisher};
use reiny_engine_iceoryx2::Iceoryx2;

const WAIT: Duration = Duration::from_secs(10);
/// What the drops of a process wait in all for threads that do not end.
const PATIENCE: Duration = Duration::from_millis(500);
/// After this the limit is whole again.
const RENEWED_AFTER: Duration = Duration::from_secs(2);

struct Launch {
    engine: Iceoryx2,
    subscriber: Guard,
    publisher: Box<dyn RawPublisher>,
    prefix: String,
}

fn launch(name: &str, on_sample: impl Fn() + Send + Sync + 'static) -> Launch {
    let mut config = Config::default();
    let prefix = format!("reiny_budget_{name}_{}_", std::process::id());
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("prefix");
    let engine = Iceoryx2::with_config(config).expect("engine");
    let key = Key::output("budget", "a", "out", "Probe");
    let subscriber = engine
        .subscribe(&key, Box::new(move |_| on_sample()))
        .expect("subscriber");
    let qos = Qos {
        congestion_control: CongestionControl::Drop,
        ..Qos::DEFAULT
    };
    let publisher = engine.publisher(&key, &qos).expect("publisher");
    publisher.put(vec![0], None).expect("put");
    Launch {
        engine,
        subscriber,
        publisher,
        prefix,
    }
}

/// An engine whose thread stays in a callback for as long as the returned sender lives.
fn stuck(name: &str) -> (Launch, mpsc::Sender<()>) {
    let (entered, inside) = mpsc::channel();
    let (release, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    let launched = launch(name, move || {
        let _ = entered.send(());
        let _ = held.lock().expect("held").recv();
    });
    inside.recv_timeout(WAIT).expect("the callback");
    (launched, release)
}

/// Drops them one after another, as a module with several contexts does.
fn drop_all(launches: Vec<Launch>) -> Duration {
    let (dropped, done) = mpsc::channel();
    let began = Instant::now();
    std::thread::spawn(move || {
        for launch in launches {
            drop((launch.publisher, launch.subscriber));
            drop(launch.engine);
        }
        let _ = dropped.send(());
    });
    done.recv_timeout(WAIT).expect("drop waits for ever");
    began.elapsed()
}

fn leftovers(prefix: &str) -> usize {
    let mut left = 0;
    let mut directories = vec!["/dev/shm".into(), std::path::PathBuf::from("/tmp/iceoryx2")];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
            let name = entry.path().to_string_lossy().into_owned();
            if entry.path().is_dir() {
                directories.push(entry.path());
            } else if name.contains(prefix) && !name.contains("global_mgmt") {
                left += 1;
            }
        }
    }
    left
}

#[test]
fn the_engines_of_a_process_share_one_limit_which_is_made_anew() {
    let (came, arrived) = mpsc::channel();
    let healthy = launch("healthy", move || {
        let _ = came.send(());
    });
    arrived.recv_timeout(WAIT).expect("the sample");
    let healthy_prefix = healthy.prefix.clone();

    let (three, releases): (Vec<_>, Vec<_>) =
        ["one", "two", "three"].map(stuck).into_iter().unzip();
    let together = drop_all(three);
    assert!(together >= PATIENCE, "did not wait: {together:?}");
    assert!(
        together < PATIENCE * 2,
        "each had its own limit: {together:?}"
    );

    // Nothing is left of the limit, but a thread that is not held still gets to end.
    drop_all(vec![healthy]);
    assert_eq!(leftovers(&healthy_prefix), 0);

    // A module that drops one engine, runs on, and drops another.
    std::thread::sleep(RENEWED_AFTER);
    let (later, release) = stuck("later");
    let waited = drop_all(vec![later]);
    assert!(
        waited >= PATIENCE,
        "the limit was not made anew: {waited:?}"
    );
    drop((releases, release));
}
