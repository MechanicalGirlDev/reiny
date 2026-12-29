//! `@stop` triggers the shutdown at once and is answered on the side; only the end of the module
//! waits for that answer.

use std::sync::atomic::AtomicBool;
use std::sync::{Mutex, OnceLock, mpsc};
use std::thread::ThreadId;
use std::time::Instant;

use super::*;
use crate::engine::{
    Callback, Caps, Guard, QueryCallback, RawPublisher, RawQuery, RawReplies, Sample,
};
use crate::managed::{STOP_ANSWER_PATIENCE, StopAnswers};
use crate::shutdown::{Shutdown, StopHook};

/// What the engine's reply does with the acknowledgement.
#[derive(Clone, Copy, PartialEq)]
enum Ack {
    /// Takes a moment, well within the patience.
    Slow,
    Fails,
    Panics,
    /// Until the test drops the sender.
    Blocks,
}

#[derive(Default)]
struct Observed {
    shutdown: OnceLock<Shutdown>,
    triggered_before_reply: AtomicBool,
    replied: AtomicBool,
    engine_released: OnceLock<Instant>,
}

/// [`Local`] with a chosen behaviour for the replies of its responders.
struct Faulty {
    bus: Arc<Local>,
    ack: Ack,
    observed: Arc<Observed>,
    release: Arc<Mutex<mpsc::Receiver<()>>>,
}

impl Drop for Faulty {
    fn drop(&mut self) {
        let _ = self.observed.engine_released.set(Instant::now());
    }
}

struct FaultyQuery {
    query: Box<dyn RawQuery>,
    ack: Ack,
    observed: Arc<Observed>,
    release: Arc<Mutex<mpsc::Receiver<()>>>,
}

#[expect(clippy::panic, reason = "one of the faults under test")]
impl RawQuery for FaultyQuery {
    fn key(&self) -> &Key {
        self.query.key()
    }

    fn payload(&self) -> Option<&[u8]> {
        self.query.payload()
    }

    fn attachment(&self) -> Option<&[u8]> {
        self.query.attachment()
    }

    fn reply(
        self: Box<Self>,
        key: &Key,
        payload: Vec<u8>,
        attachment: Option<Vec<u8>>,
    ) -> crate::Result<()> {
        let triggered = self
            .observed
            .shutdown
            .get()
            .is_some_and(Shutdown::is_triggered);
        self.observed
            .triggered_before_reply
            .store(triggered, Ordering::SeqCst);
        match self.ack {
            Ack::Slow => std::thread::sleep(Duration::from_millis(30)),
            Ack::Fails => anyhow::bail!("injected reply failure"),
            Ack::Panics => panic!("injected reply panic"),
            Ack::Blocks => {
                let _released = self.release.lock().expect("release").recv();
            }
        }
        let result = self.query.reply(key, payload, attachment);
        self.observed.replied.store(true, Ordering::SeqCst);
        result
    }

    fn reply_err(self: Box<Self>, message: Vec<u8>) -> crate::Result<()> {
        self.query.reply_err(message)
    }
}

impl Engine for Faulty {
    fn id(&self) -> &str {
        self.bus.id()
    }

    fn caps(&self) -> Caps {
        self.bus.caps()
    }

    fn publisher(&self, key: &Key, qos: &Qos) -> crate::Result<Box<dyn RawPublisher>> {
        self.bus.publisher(key, qos)
    }

    fn subscribe(&self, key: &Key, on_sample: Callback<Sample>) -> crate::Result<Guard> {
        self.bus.subscribe(key, on_sample)
    }

    fn declare_alive(&self, key: &Key) -> crate::Result<Guard> {
        self.bus.declare_alive(key)
    }

    fn alive(
        &self,
        key: &Key,
        timeout: Duration,
    ) -> crate::engine::BoxFuture<'_, crate::Result<Vec<Key>>> {
        self.bus.alive(key, timeout)
    }

    fn watch_alive(&self, key: &Key, on_event: Callback<Presence>) -> crate::Result<Guard> {
        self.bus.watch_alive(key, on_event)
    }

    fn respond(&self, key: &Key, on_query: QueryCallback) -> crate::Result<Guard> {
        let (ack, observed, release) = (
            self.ack,
            Arc::clone(&self.observed),
            Arc::clone(&self.release),
        );
        self.bus.respond(
            key,
            Box::new(move |query| {
                on_query(Box::new(FaultyQuery {
                    query,
                    ack,
                    observed: Arc::clone(&observed),
                    release: Arc::clone(&release),
                }));
            }),
        )
    }

    fn query(&self, key: &Key, params: QueryParams) -> crate::Result<Box<dyn RawReplies>> {
        self.bus.query(key, params)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// A module on a [`Faulty`] engine, and what is needed to stop it.
struct Stopped {
    context: ModuleContext,
    engine: Arc<Faulty>,
    observed: Arc<Observed>,
    held: mpsc::Sender<()>,
}

impl Stopped {
    async fn open(ack: Ack) -> Self {
        let observed = Arc::new(Observed::default());
        let (held, release) = mpsc::channel();
        let engine = Arc::new(Faulty {
            bus: Arc::new(Local::new()),
            ack,
            observed: Arc::clone(&observed),
            release: Arc::new(Mutex::new(release)),
        });
        let context = ModuleContext::open(options(engine.clone(), bindings(RECEIVER)))
            .await
            .expect("managed context");
        assert!(observed.shutdown.set(context.shutdown_handle()).is_ok());
        Self {
            context,
            engine,
            observed,
            held,
        }
    }

    /// Send `@stop` and wait for the shutdown, whatever becomes of the reply.
    async fn stop(&self) -> Box<dyn RawReplies> {
        let replies = self
            .engine
            .query(
                &Key::module(DOMAIN, Some(RECEIVER), "@stop"),
                QueryParams {
                    payload: Some(Vec::new()),
                    attachment: None,
                    timeout: PATIENCE,
                },
            )
            .expect("stop query");
        timeout(PATIENCE, self.context.shutdown())
            .await
            .expect("shutdown is triggered whatever becomes of the reply");
        replies
    }
}

/// Drop the module, which must end whatever the reply does; returns how long that took.
async fn end(context: ModuleContext) -> Duration {
    let dropping = tokio::task::spawn_blocking(move || {
        let started = Instant::now();
        drop(context);
        started.elapsed()
    });
    timeout(PATIENCE, dropping)
        .await
        .expect("the end of the module is bounded")
        .expect("drop")
}

async fn acknowledged(mut replies: Box<dyn RawReplies>) -> bool {
    timeout(PATIENCE, replies.next())
        .await
        .expect("the query ends")
        .is_some_and(|reply| reply.is_ok_and(|sample| sample.payload == b"ack"))
}

/// What the shutdown finds listed at the moment it is triggered.
struct Listed {
    answers: StopAnswers,
    at_trigger: AtomicU64,
}

impl StopHook for Listed {
    fn mark_stop(&self) {
        self.at_trigger
            .store(self.answers.pending().len() as u64, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_answer_is_listed_before_the_shutdown_and_sent_after_it() {
    let module = Stopped::open(Ack::Slow).await;
    let listed = Arc::new(Listed {
        answers: module.context.module.stop_answers.clone(),
        at_trigger: AtomicU64::new(0),
    });
    module.context.attach_step_gate(listed.clone());

    let replies = module.stop().await;

    assert!(acknowledged(replies).await);
    assert!(
        module
            .observed
            .triggered_before_reply
            .load(Ordering::SeqCst)
    );
    assert_eq!(listed.at_trigger.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blocking_reply_holds_only_the_end_of_the_module_and_not_for_long() {
    let module = Stopped::open(Ack::Blocks).await;
    let replies = module.stop().await;
    let Stopped {
        context,
        engine,
        observed,
        held,
    } = module;
    // The module is now the only holder of its engine.
    drop(engine);
    // Here the application cleans up: the reply is still blocked.
    assert!(!observed.replied.load(Ordering::SeqCst));
    let ending = Instant::now();

    let took = end(context).await;

    assert!(took >= STOP_ANSWER_PATIENCE, "{took:?}");
    assert!(!observed.replied.load(Ordering::SeqCst));
    // The engine was given up after the wait, not before it.
    let released = *observed.engine_released.get().expect("engine released");
    assert!(released.duration_since(ending) >= STOP_ANSWER_PATIENCE);
    drop(held);
    assert!(acknowledged(replies).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_end_of_the_module_waits_for_the_answer() {
    let module = Stopped::open(Ack::Slow).await;
    let replies = module.stop().await;

    let took = end(module.context).await;

    // Either the reply returned in time, or the whole patience was spent on it.
    assert!(
        module.observed.replied.load(Ordering::SeqCst) || took >= STOP_ANSWER_PATIENCE,
        "{took:?}"
    );
    assert!(acknowledged(replies).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_reply_does_not_hold_the_stop() {
    let module = Stopped::open(Ack::Fails).await;
    let replies = module.stop().await;
    end(module.context).await;
    assert!(!acknowledged(replies).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_reply_does_not_hold_the_stop() {
    let module = Stopped::open(Ack::Panics).await;
    let replies = module.stop().await;
    end(module.context).await;
    assert!(!acknowledged(replies).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_module_that_was_not_stopped_ends_without_waiting() {
    let mut quickest = PATIENCE;
    // The quickest of several, so that a busy machine does not look like a wait.
    for _ in 0..5 {
        let module = Stopped::open(Ack::Blocks).await;
        quickest = quickest.min(end(module.context).await);
    }
    assert!(quickest < STOP_ANSWER_PATIENCE, "{quickest:?}");
}

// The rules of `StopAnswers` itself, without an engine around it.

/// A query whose reply returns only once the test drops the sender.
struct Held {
    key: Key,
    release: mpsc::Receiver<()>,
    replied: Arc<AtomicBool>,
}

impl RawQuery for Held {
    fn key(&self) -> &Key {
        &self.key
    }

    fn payload(&self) -> Option<&[u8]> {
        None
    }

    fn attachment(&self) -> Option<&[u8]> {
        None
    }

    fn reply(self: Box<Self>, _: &Key, _: Vec<u8>, _: Option<Vec<u8>>) -> crate::Result<()> {
        self.replied.store(true, Ordering::SeqCst);
        let _released = self.release.recv();
        Ok(())
    }

    fn reply_err(self: Box<Self>, _: Vec<u8>) -> crate::Result<()> {
        Ok(())
    }
}

/// Which thread triggered the shutdown.
#[derive(Default)]
struct TriggeredBy(OnceLock<ThreadId>);

impl StopHook for TriggeredBy {
    fn mark_stop(&self) {
        let _ = self.0.set(std::thread::current().id());
    }
}

/// Call [`StopAnswers::stop`] on a thread of the test's own, with a reply that blocks: whether
/// it was triggered by that very thread, and whether the reply was entered.
fn stop_with_a_blocked_reply(
    answers: &StopAnswers,
    thread: std::thread::Builder,
) -> (bool, Arc<AtomicBool>, mpsc::Sender<()>) {
    let shutdown = Shutdown::new();
    let triggered = Arc::new(TriggeredBy::default());
    shutdown.attach_step_gate(triggered.clone());
    let (held, release) = mpsc::channel();
    let replied = Arc::new(AtomicBool::new(false));
    let key = Key::module(DOMAIN, Some(RECEIVER), "@stop");
    let query = Held {
        key: key.clone(),
        release,
        replied: Arc::clone(&replied),
    };
    let (returned, stopped) = mpsc::channel();
    let answers = answers.clone();
    std::thread::spawn(move || {
        answers.stop(thread, &shutdown, Box::new(query), key);
        let _ = returned.send(std::thread::current().id());
    });
    let caller = stopped
        .recv_timeout(PATIENCE)
        .expect("the stop returns although the reply blocks");
    (triggered.0.get() == Some(&caller), replied, held)
}

/// An answer that is still on its way until the sender is dropped.
fn listed(answers: &StopAnswers) -> mpsc::Sender<()> {
    let (sending, sent) = mpsc::channel();
    answers.pending().push(sent);
    sending
}

#[test]
fn the_caller_triggers_the_shutdown_and_does_not_reply_itself() {
    let (by_the_caller, _, _held) =
        stop_with_a_blocked_reply(&StopAnswers::default(), std::thread::Builder::new());
    assert!(by_the_caller);
}

#[test]
fn a_stop_is_heeded_when_no_thread_can_be_started() {
    let answers = StopAnswers::default();
    // No system has a stack this large to give.
    let impossible = std::thread::Builder::new().stack_size(usize::MAX / 4);

    let (by_the_caller, replied, _held) = stop_with_a_blocked_reply(&answers, impossible);

    assert!(by_the_caller);
    assert!(!replied.load(Ordering::SeqCst), "a thread was started");
    // Nothing is on its way, so the end of the module has nothing to wait for.
    let (ended, end) = mpsc::channel();
    std::thread::spawn(move || {
        answers.wait(PATIENCE * 10);
        let _ = ended.send(());
    });
    end.recv_timeout(PATIENCE).expect("nothing to wait for");
}

#[test]
fn every_answer_is_waited_for() {
    let answers = StopAnswers::default();
    drop(listed(&answers));
    let _on_its_way = listed(&answers);
    drop(listed(&answers));
    let patience = Duration::from_millis(50);

    let started = Instant::now();
    answers.wait(patience);

    assert!(started.elapsed() >= patience);
}

#[test]
fn the_patience_is_for_all_answers_together() {
    let answers = StopAnswers::default();
    let _on_their_way: Vec<_> = (0..100).map(|_| listed(&answers)).collect();
    let patience = Duration::from_millis(50);

    let started = Instant::now();
    answers.wait(patience);
    let took = started.elapsed();

    assert!(took >= patience, "{took:?}");
    // One patience each would be a hundred times as long.
    assert!(took < patience * 50, "{took:?}");
}

#[test]
fn another_stop_is_not_held_up_by_the_wait() {
    let answers = StopAnswers::default();
    let on_its_way = listed(&answers);
    let waiter = std::thread::spawn({
        let answers = answers.clone();
        move || answers.wait(PATIENCE * 10)
    });

    // The wait has taken the list and left the lock free.
    let deadline = Instant::now() + PATIENCE;
    while !answers.0.try_lock().is_ok_and(|pending| pending.is_empty()) {
        assert!(Instant::now() < deadline, "the lock is held while waiting");
        std::thread::sleep(Duration::from_millis(1));
    }

    drop(on_its_way);
    waiter.join().expect("waiter");
}
