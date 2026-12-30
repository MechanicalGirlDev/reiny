//! One child per name: a second driver beside a running one is refused at once.

use super::*;
use crate::engine::{
    BoxFuture, Callback, Caps, Guard, QueryCallback, QueryParams, RawPublisher, RawReplies, Sample,
};
use std::any::Any;
use std::sync::mpsc;

async fn host(bus: Arc<dyn Engine>, directory: &Directory) -> ModuleContext {
    ModuleContext::open(options_in(directory, bus, host_bindings()))
        .await
        .expect("host")
}

/// Start the child with a runtime directory of its own, so that nothing but the name is shared.
fn start(
    host: &mut ModuleContext,
    directory: &Directory,
    runtime: &str,
) -> (crate::Result<OwnedChild>, std::io::PipeWriter) {
    let (mut command, hold_stdin) = helper_command(host, directory);
    let runtime = directory.0.join(runtime);
    std::fs::create_dir_all(&runtime).expect("runtime directory");
    (
        host.spawn_owned_child("driver", &mut command, &runtime),
        hold_stdin,
    )
}

fn refused(result: crate::Result<OwnedChild>) {
    let error = result
        .err()
        .expect("a second child of one name")
        .to_string();
    assert!(
        error.contains("owned child 'driver' is already running"),
        "{error}"
    );
}

async fn still_runs(child: &mut OwnedChild) {
    assert!(
        timeout(Duration::from_millis(200), child.wait())
            .await
            .is_err(),
        "the first child ended"
    );
}

#[tokio::test]
async fn two_threads_starting_one_name_get_one_child_and_one_error() {
    let directory = Directory::new();
    let bus = Arc::new(Local::new());
    let mut hosts = [
        host(bus.clone(), &directory).await,
        host(bus, &directory).await,
    ];
    // Staged once, before the threads run.
    drop(helper_command(&mut hosts[0], &directory));
    let runtime = tokio::runtime::Handle::current();
    let barrier = std::sync::Barrier::new(2);
    let results: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = hosts
            .iter_mut()
            .zip(["first", "second"])
            .map(|(host, name)| {
                let (runtime, barrier, directory) = (&runtime, &barrier, &directory);
                scope.spawn(move || {
                    let _runtime = runtime.enter();
                    barrier.wait();
                    start(host, directory, name)
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().expect("thread"))
            .collect()
    });
    let (mut children, mut errors, mut pipes) = (Vec::new(), Vec::new(), Vec::new());
    for (result, pipe) in results {
        pipes.push(pipe);
        match result {
            Ok(child) => children.push(child),
            Err(error) => errors.push(Err(error)),
        }
    }
    assert_eq!(children.len(), 1, "children");
    errors.into_iter().for_each(refused);
    still_runs(&mut children[0]).await;
    timeout(PATIENCE, children[0].kill())
        .await
        .expect("reap")
        .expect("status");
}

#[tokio::test]
async fn the_name_is_free_again_once_the_child_has_ended() {
    let directory = Directory::new();
    let bus = Arc::new(Local::new());
    let mut first = host(bus.clone(), &directory).await;
    let (child, _first_pipe) = start(&mut first, &directory, "first");
    let mut child = child.expect("first child");
    // A context made anew, as a program does after a fault, while the old child still runs.
    let mut anew = host(bus.clone(), &directory).await;
    refused(start(&mut anew, &directory, "second").0);
    still_runs(&mut child).await;
    timeout(PATIENCE, child.kill())
        .await
        .expect("reap")
        .expect("status");
    // A start that fails gives the name back as well: its runtime directory is taken.
    let taken = start(&mut anew, &directory, "first")
        .0
        .err()
        .expect("taken");
    assert!(taken.to_string().contains("runtime directory"), "{taken}");
    let (child, _second_pipe) = start(&mut anew, &directory, "third");
    timeout(PATIENCE, child.expect("the name is free").kill())
        .await
        .expect("reap")
        .expect("status");
}

#[tokio::test]
async fn an_engine_callback_is_answered_at_once() {
    let directory = Directory::new();
    let bus = Arc::new(Local::new());
    let mut first = host(bus.clone(), &directory).await;
    let (child, _first_pipe) = start(&mut first, &directory, "first");
    let mut child = child.expect("first child");
    let anew = std::sync::Mutex::new(host(bus.clone(), &directory).await);
    let runtime = tokio::runtime::Handle::current();
    let (answer, answered) = mpsc::channel();
    let key = Key::output(&domain(&directory), "test/poke", "test", "Poke");
    // Not dropped: the directory is removed by its owner.
    let place = std::mem::ManuallyDrop::new(Directory(directory.0.clone()));
    let _subscriber = bus
        .subscribe(
            &key,
            Box::new(move |_| {
                let _runtime = runtime.enter();
                let mut anew = anew.lock().expect("host");
                let _ = answer.send(
                    start(&mut anew, &place, "second")
                        .0
                        .map(|_| ())
                        .map_err(|error| error.to_string()),
                );
            }),
        )
        .expect("subscriber");
    bus.publisher(&key, &crate::Qos::default())
        .expect("publisher")
        .put(Vec::new(), None)
        .expect("poke");
    let result = tokio::task::spawn_blocking(move || answered.recv_timeout(PATIENCE))
        .await
        .expect("join")
        .expect("an answer from the callback");
    let error = result.expect_err("a second child of one name");
    assert!(
        error.contains("owned child 'driver' is already running"),
        "{error}"
    );
    still_runs(&mut child).await;
    timeout(PATIENCE, child.kill())
        .await
        .expect("reap")
        .expect("status");
}

/// `Local`, except that a watch begins by saying on the caller's thread that what it watches is
/// there, as Zenoh does with what its session already knows.
struct Announced(Local);

impl Engine for Announced {
    fn id(&self) -> &str {
        self.0.id()
    }

    fn caps(&self) -> Caps {
        self.0.caps()
    }

    fn publisher(&self, key: &Key, qos: &crate::Qos) -> crate::Result<Box<dyn RawPublisher>> {
        self.0.publisher(key, qos)
    }

    fn subscribe(&self, key: &Key, callback: Callback<Sample>) -> crate::Result<Guard> {
        self.0.subscribe(key, callback)
    }

    fn declare_alive(&self, key: &Key) -> crate::Result<Guard> {
        self.0.declare_alive(key)
    }

    fn alive(&self, key: &Key, timeout: Duration) -> BoxFuture<'_, crate::Result<Vec<Key>>> {
        self.0.alive(key, timeout)
    }

    fn watch_alive(&self, key: &Key, callback: Callback<Presence>) -> crate::Result<Guard> {
        callback(Presence::Joined(key.clone()));
        self.0.watch_alive(key, callback)
    }

    fn respond(&self, key: &Key, callback: QueryCallback) -> crate::Result<Guard> {
        self.0.respond(key, callback)
    }

    fn query(&self, key: &Key, params: QueryParams) -> crate::Result<Box<dyn RawReplies>> {
        self.0.query(key, params)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// A child that another program runs is seen only as far as the engine says so at once. What
/// arrives later is not waited for.
#[tokio::test]
async fn a_child_that_the_bus_already_has_is_not_started() {
    let directory = Directory::new();
    let mut host = host(Arc::new(Announced(Local::new())), &directory).await;
    let runtime = tokio::runtime::Handle::current();
    let (answer, answered) = mpsc::channel();
    // Not dropped: the directory is removed by its owner.
    let place = std::mem::ManuallyDrop::new(Directory(directory.0.clone()));
    std::thread::spawn(move || {
        let _runtime = runtime.enter();
        let (result, _pipe) = start(&mut host, &place, "first");
        let _ = answer.send(result.map(|_| ()).map_err(|error| error.to_string()));
    });
    let result = tokio::task::spawn_blocking(move || answered.recv_timeout(PATIENCE))
        .await
        .expect("join")
        .expect("the start hangs");
    let error = result.expect_err("started beside the other one");
    assert!(
        error.contains("owned child 'driver' is already running"),
        "{error}"
    );
}
