//! What `Drop` promises: the engine thread is over, and with it what the engine had in shared
//! memory, unless a callback of the program holds the thread; then `Drop` gives up on it.

#![allow(clippy::expect_used)] // tests may fail by panicking

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use iceoryx2::prelude::*;
use reiny_core::{CongestionControl, Qos};
use reiny_engine::{Engine, Key, QueryParams};
use reiny_engine_iceoryx2::Iceoryx2;

const WAIT: Duration = Duration::from_secs(10);
/// How long `Drop` waits for its thread before it gives up.
const PATIENCE: Duration = Duration::from_millis(500);

fn config(name: &str) -> (Config, String) {
    let mut config = Config::default();
    let prefix = format!("reiny_drop_{name}_{}_", std::process::id());
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("prefix");
    (config, prefix)
}

fn open(config: &Config) -> Iceoryx2 {
    Iceoryx2::with_config(config.clone()).expect("engine")
}

fn key() -> Key {
    Key::output("drop", "a", "out", "Probe")
}

fn dropping() -> Qos {
    Qos {
        congestion_control: CongestionControl::Drop,
        ..Qos::DEFAULT
    }
}

/// The files of `prefix` that are still there. `global_mgmt` is iceoryx2's own and stays.
fn leftovers(prefix: &str) -> Vec<String> {
    let mut left = Vec::new();
    let mut directories = vec!["/dev/shm".into(), std::path::PathBuf::from("/tmp/iceoryx2")];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
            if entry.path().is_dir() {
                directories.push(entry.path());
                continue;
            }
            let name = entry.path().to_string_lossy().into_owned();
            if name.contains(prefix) && !name.contains("global_mgmt") {
                left.push(name);
            }
        }
    }
    left
}

#[test]
fn nothing_is_left_behind_once_drop_has_returned() {
    for round in 0..5 {
        let (config, prefix) = config(&format!("files{round}"));
        let engine = open(&config);
        let (came, arrived) = mpsc::channel();
        let subscriber = engine
            .subscribe(
                &key(),
                Box::new(move |_| {
                    let _ = came.send(());
                }),
            )
            .expect("subscriber");
        let publisher = engine.publisher(&key(), &dropping()).expect("publisher");
        let token = engine
            .declare_alive(&Key::launch("drop", Some("a")))
            .expect("token");
        publisher.put(vec![0], None).expect("put");
        arrived.recv_timeout(WAIT).expect("the sample");
        drop((publisher, subscriber, token));
        drop(engine);
        assert_eq!(leftovers(&prefix), Vec::<String>::new(), "round {round}");
    }
}

#[test]
fn drop_from_a_callback_does_not_wait_for_itself() {
    let (config, _) = config("own");
    let engine = Arc::new(open(&config));
    let publisher = engine.publisher(&key(), &dropping()).expect("publisher");
    let last = Arc::new(Mutex::new(Some(Arc::clone(&engine))));
    let (took, how_long) = mpsc::channel();
    let _subscriber = engine
        .subscribe(
            &key(),
            Box::new(move |_| {
                if let Some(engine) = last.lock().expect("engine").take() {
                    assert_eq!(Arc::strong_count(&engine), 1);
                    let began = Instant::now();
                    drop(engine);
                    let _ = took.send(began.elapsed());
                }
            }),
        )
        .expect("subscriber");
    drop(engine);
    publisher.put(vec![0], None).expect("put");
    let elapsed = how_long
        .recv_timeout(WAIT)
        .expect("drop on the engine thread");
    assert!(elapsed < PATIENCE, "{elapsed:?}");
}

/// A publisher that never pauses must not keep the thread of a dropped engine delivering.
#[test]
fn a_dropped_engine_delivers_nothing_more_under_a_flood() {
    let (config, _) = config("flood");
    let engine = open(&config);
    let peer = open(&config);
    let delivered = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&delivered);
    let _subscriber = engine
        .subscribe(
            &key(),
            Box::new(move |_| {
                count.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(1));
            }),
        )
        .expect("subscriber");
    let publisher = peer.publisher(&key(), &dropping()).expect("publisher");
    let over = Arc::new(AtomicBool::new(false));
    let enough = Arc::clone(&over);
    let flood = std::thread::spawn(move || {
        while !enough.load(Ordering::SeqCst) {
            let _ = publisher.put(vec![0], None);
        }
    });
    let began = Instant::now();
    while delivered.load(Ordering::SeqCst) < 100 {
        assert!(began.elapsed() < WAIT, "nothing arrives");
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(engine);
    let at_return = delivered.load(Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(200));
    let later = delivered.load(Ordering::SeqCst);
    over.store(true, Ordering::SeqCst);
    flood.join().expect("flood");
    assert_eq!(later, at_return, "the thread still delivers");
}

/// Requests that already wait are not handed to the server of a dropped engine.
#[test]
fn a_dropped_engine_takes_no_further_request() {
    let (config, _) = config("served");
    let engine = open(&config);
    let peer = open(&config);
    let taken = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&taken);
    let (came, arrived) = mpsc::channel();
    let _server = engine
        .respond(
            &key(),
            Box::new(move |_| {
                if count.fetch_add(1, Ordering::SeqCst) == 0 {
                    let _ = came.send(());
                    // The others are sent and the engine is dropped meanwhile.
                    std::thread::sleep(Duration::from_millis(200));
                }
            }),
        )
        .expect("server");
    let ask = || {
        let params = QueryParams {
            payload: Some(vec![0]),
            attachment: None,
            timeout: WAIT,
        };
        peer.query(&key(), params).expect("query")
    };
    let first = ask();
    arrived.recv_timeout(WAIT).expect("the first request");
    let waiting: Vec<_> = (0..3).map(|_| ask()).collect();
    drop(engine);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(taken.load(Ordering::SeqCst), 1);
    drop((first, waiting));
}
