//! The component host of the peer-loss test: the real SDK `ProcessHost` with one generic
//! component, whose named ports and traffic come from its instance configuration.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reiny::component::process::protocol::{FactoryRegistration, HostOutcome};
use reiny::component::process::{Bootstrap, ProcessHost, ProcessLimits, ProcessRegistry};
use reiny::component::{
    Component, ComponentContext, ComponentFactory, ComponentFuture, StopReason,
};
use reiny::{MessageType, Service};
use tokio::task::JoinSet;

/// Padding of the `ack` stream, large enough to fill the buffers of a peer that stops reading.
const PADDING: usize = 16 * 1024;
const SEND_PERIOD: Duration = Duration::from_millis(20);
const CALL_PERIOD: Duration = Duration::from_millis(100);
const CALL_TIMEOUT: Duration = Duration::from_secs(1);

macro_rules! message {
    ($name:ident, $wire:literal, $fingerprint:literal) => {
        #[derive(Clone, PartialEq, prost::Message)]
        struct $name {
            #[prost(uint64, tag = "1")]
            sequence: u64,
            #[prost(bytes = "vec", tag = "2")]
            padding: Vec<u8>,
        }

        impl MessageType for $name {
            const TYPE_NAME: &'static str = $wire;
            const SCHEMA_FINGERPRINT: u64 = $fingerprint;
            const DESCRIPTOR: Option<reiny::Descriptor> = None;
        }
    };
}

message!(Value, "loss.Value", 0x10);
message!(OtherValue, "loss.Value", 0x11);
message!(Ask, "loss.Ask", 0x20);
message!(OtherAsk, "loss.Ask", 0x21);
message!(Answer, "loss.Answer", 0x30);
message!(OtherAnswer, "loss.Answer", 0x31);

impl Service for Ask {
    type Response = Answer;
}

impl Service for OtherAsk {
    type Response = OtherAnswer;
}

#[derive(Clone, Default, serde::Serialize)]
struct Counter {
    ok: u64,
    err: u64,
    last: u64,
    detail: String,
}

type Counters = Arc<Mutex<BTreeMap<String, Counter>>>;

fn count(counters: &Counters, key: &str, result: Result<(u64, String), String>) {
    let mut counters = counters
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let counter = counters.entry(key.to_owned()).or_default();
    match result {
        Ok((last, detail)) => {
            counter.ok += 1;
            counter.last = last;
            counter.detail = detail;
        }
        Err(error) => {
            counter.err += 1;
            counter.detail = error;
        }
    }
}

type Work = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Above any sequence number of a `run`.
const EAGER: u64 = 1 << 40;

async fn send<T>(
    context: &ComponentContext,
    port: &str,
    eager: bool,
    counters: Counters,
) -> reiny::Result<Work>
where
    T: prost::Message + MessageType + Default + From<(u64, usize)> + 'static,
{
    let output = context.output::<T>(port)?;
    let key = format!("send:{port}");
    let padding = if port == "ack" { PADDING } else { 0 };
    if eager {
        let sent = output.send(T::from((EAGER, 0))).await;
        let sent = sent.map(|()| (0, String::new()));
        let key = format!("eager-{key}");
        count(&counters, &key, sent.map_err(|error| format!("{error:#}")));
    }
    Ok(Box::pin(async move {
        for sequence in 1..=u64::MAX {
            let sent = output.send(T::from((sequence, padding))).await;
            count(
                &counters,
                &key,
                sent.map(|()| (sequence, String::new()))
                    .map_err(|error| format!("{error:#}")),
            );
            tokio::time::sleep(SEND_PERIOD).await;
        }
    }))
}

fn receive<T>(context: &ComponentContext, port: &str, counters: Counters) -> reiny::Result<Work>
where
    T: prost::Message + MessageType + Default + Sequenced + 'static,
{
    let mut input = context.input::<T>(port)?;
    let key = format!("recv:{port}");
    Ok(Box::pin(async move {
        while let Some(envelope) = input.recv_envelope().await {
            let sequence = envelope.value.sequence();
            let key = if sequence >= EAGER {
                format!("eager-{key}")
            } else {
                key.clone()
            };
            count(&counters, &key, Ok((sequence, envelope.source.clone())));
        }
        count(&counters, &key, Err("input closed".into()));
    }))
}

async fn call<S>(
    context: &ComponentContext,
    port: &str,
    eager: bool,
    counters: Counters,
) -> reiny::Result<Work>
where
    S: Service + From<(u64, usize)> + 'static,
    S::Response: Sequenced,
{
    let client = context.rpc_client::<S>(port)?;
    let key = format!("call:{port}");
    if eager {
        let reply = client
            .call_with_timeout(S::from((EAGER, 0)), CALL_TIMEOUT)
            .await;
        let reply = reply.map(|_| (0, String::new()));
        let key = format!("eager-{key}");
        count(&counters, &key, reply.map_err(|error| error.to_string()));
    }
    Ok(Box::pin(async move {
        for sequence in 1..=u64::MAX {
            let reply = client
                .call_with_timeout(S::from((sequence, 0)), CALL_TIMEOUT)
                .await;
            count(
                &counters,
                &key,
                reply
                    .map(|answer| (answer.sequence(), String::new()))
                    .map_err(|error| error.to_string()),
            );
            tokio::time::sleep(CALL_PERIOD).await;
        }
    }))
}

fn serve_calls<S>(context: &ComponentContext, port: &str, counters: Counters) -> reiny::Result<Work>
where
    S: Service + Sequenced + 'static,
    S::Response: From<(u64, usize)>,
{
    let mut server = context.rpc_server::<S>(port)?;
    let key = format!("serve:{port}");
    Ok(Box::pin(async move {
        while let Some(request) = server.recv().await {
            let sequence = request.value.sequence();
            if sequence >= EAGER {
                count(
                    &counters,
                    &format!("eager-{key}"),
                    Ok((sequence, String::new())),
                );
            }
            let replied = request.reply(S::Response::from((sequence, 0))).await;
            count(
                &counters,
                &key,
                replied
                    .map(|()| (sequence, String::new()))
                    .map_err(|error| format!("{error:#}")),
            );
        }
        count(&counters, &key, Err("server closed".into()));
    }))
}

trait Sequenced {
    fn sequence(&self) -> u64;
}

macro_rules! sequenced {
    ($($name:ident),*) => {$(
        impl Sequenced for $name {
            fn sequence(&self) -> u64 {
                self.sequence
            }
        }

        impl From<(u64, usize)> for $name {
            fn from((sequence, padding): (u64, usize)) -> Self {
                Self {
                    sequence,
                    padding: vec![0; padding],
                }
            }
        }
    )*};
}

sequenced!(Value, OtherValue, Ask, OtherAsk, Answer, OtherAnswer);

#[derive(Clone, Default, serde::Deserialize, serde::Serialize)]
pub(crate) struct Settings {
    /// Where to report; empty for a stand-in that only declares its ports.
    pub(crate) events: String,
    pub(crate) send: Vec<String>,
    pub(crate) recv: Vec<String>,
    pub(crate) call: Vec<String>,
    pub(crate) serve: Vec<String>,
    /// Ports compiled against the other schema of the same type name.
    pub(crate) other: Vec<String>,
    /// Changes nothing but the component's fingerprint.
    pub(crate) revision: u32,
    pub(crate) fail_prepare: bool,
    /// Send and call once in `prepare`, with a sequence number that no `run` reaches.
    pub(crate) eager: bool,
    pub(crate) prepare_millis: u64,
    /// How long the component takes to stop, after it has reported that it was asked to.
    pub(crate) stop_millis: u64,
    /// The stop hook fails, after `stop_millis`.
    pub(crate) fail_stop: bool,
}

/// Set by a component told to fail: its host then lingers after reporting the failure, so
/// that an `apply` which answers before the process is gone is seen to.
static LINGER: AtomicBool = AtomicBool::new(false);

struct Factory;

impl ComponentFactory for Factory {
    fn create(&self, config: Option<&toml::Table>) -> reiny::Result<Box<dyn Component>> {
        let config = config.ok_or_else(|| std::io::Error::other("settings required"))?;
        Ok(Box::new(Node {
            settings: config.clone().try_into().map_err(std::io::Error::other)?,
            counters: Counters::default(),
            work: Vec::new(),
            events: None,
        }))
    }
}

struct Node {
    settings: Settings,
    counters: Counters,
    work: Vec<Work>,
    events: Option<TcpStream>,
}

impl Node {
    fn report(&mut self, namespace: &str, event: &str) -> reiny::Result<()> {
        let Some(events) = &mut self.events else {
            return Ok(());
        };
        let counters = self
            .counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut line = serde_json::to_vec(&serde_json::json!({
            "namespace": namespace,
            "event": event,
            "pid": std::process::id(),
            "counters": counters,
        }))?;
        line.push(b'\n');
        events.write_all(&line)?;
        Ok(())
    }

    async fn open(&mut self, context: &ComponentContext) -> reiny::Result<()> {
        let settings = self.settings.clone();
        let other = |port: &String| settings.other.contains(port);
        for port in &settings.recv {
            let counters = Arc::clone(&self.counters);
            self.work.push(if other(port) {
                receive::<OtherValue>(context, port, counters)?
            } else {
                receive::<Value>(context, port, counters)?
            });
        }
        for port in &settings.serve {
            let counters = Arc::clone(&self.counters);
            self.work.push(if other(port) {
                serve_calls::<OtherAsk>(context, port, counters)?
            } else {
                serve_calls::<Ask>(context, port, counters)?
            });
        }
        for port in &settings.send {
            let counters = Arc::clone(&self.counters);
            self.work.push(if other(port) {
                send::<OtherValue>(context, port, settings.eager, counters).await?
            } else {
                send::<Value>(context, port, settings.eager, counters).await?
            });
        }
        for port in &settings.call {
            let counters = Arc::clone(&self.counters);
            self.work.push(if other(port) {
                call::<OtherAsk>(context, port, settings.eager, counters).await?
            } else {
                call::<Ask>(context, port, settings.eager, counters).await?
            });
        }
        Ok(())
    }
}

impl Component for Node {
    fn prepare<'a>(&'a mut self, context: &'a ComponentContext) -> ComponentFuture<'a> {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(self.settings.prepare_millis)).await;
            if self.settings.fail_prepare {
                LINGER.store(true, Ordering::Relaxed);
                return Err(std::io::Error::other("told to fail preparation").into());
            }
            // The reason reaches the owner only as a code; the host log keeps the text.
            self.open(context)
                .await
                .inspect_err(|error| eprintln!("{}: {error:#}", context.id()))?;
            if !self.settings.events.is_empty() {
                let events = TcpStream::connect(&self.settings.events)?;
                let commands = BufReader::new(events.try_clone()?);
                // A plain thread: it must be able to end the process whatever the runtime does.
                std::thread::spawn(move || {
                    if commands.lines().map_while(Result::ok).any(|l| l == "exit") {
                        std::process::exit(23);
                    }
                });
                self.events = Some(events);
            }
            Ok(())
        })
    }

    fn run<'a>(&'a mut self, context: &'a ComponentContext) -> ComponentFuture<'a> {
        Box::pin(async move {
            let mut tasks = JoinSet::new();
            // A stand-in declares its ports and stays silent.
            if self.events.is_some() {
                for work in self.work.drain(..) {
                    tasks.spawn(work);
                }
            }
            loop {
                tokio::select! {
                    () = context.shutdown() => return Ok(()),
                    () = tokio::time::sleep(Duration::from_millis(200)) => {
                        self.report(context.id(), "status")?;
                    }
                }
            }
        })
    }

    fn stop<'a>(&'a mut self, context: &'a ComponentContext, _: StopReason) -> ComponentFuture<'a> {
        Box::pin(async move {
            self.work.clear();
            self.report(context.id(), "stop")?;
            tokio::time::sleep(Duration::from_millis(self.settings.stop_millis)).await;
            if self.settings.fail_stop {
                return Err(std::io::Error::other("told to fail its stop").into());
            }
            Ok(())
        })
    }
}

/// Serve the private owner bootstrap on stdin, as an application host does.
pub(crate) fn run() -> reiny::Result<()> {
    // Warnings reach the host's stderr log, so that the test can see the log grow.
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(std::io::stderr)
        .try_init();
    let bootstrap = Bootstrap::read(&mut std::io::stdin().lock())?;
    let mut registry = ProcessRegistry::new();
    registry.register(
        FactoryRegistration {
            factory: "node".into(),
            revision: "1".into(),
        },
        Arc::new(Factory),
    )?;
    let outcome = ProcessHost::run(
        bootstrap,
        registry,
        ProcessLimits::default(),
        Some(Box::new(reiny_engine_zenoh::ZenohOptions::default())),
    )?;
    if LINGER.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_secs(1));
    }
    match outcome {
        HostOutcome::Stopped {} => Ok(()),
        HostOutcome::Failed { .. } | HostOutcome::Unresponsive { .. } => std::process::exit(1),
    }
}
