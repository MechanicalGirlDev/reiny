//! `reiny bag record / play / info` — recording, replaying and summarizing the bus (the equivalent of rosbag2; the format is MCAP).
//!
//! reiny's share is only what cannot be written without knowing zenoh's key shape and reiny's
//! conventions (domain / source / presence / latched / fingerprints / `@schema`). Operations that
//! need none of that vocabulary — cutting by time or topic, producing statistics — are left to the `mcap` CLI (`docs/design/bag.md`).
//!
//! Recording and playback use named SDK endpoints on a tokio runtime. File inspection remains synchronous.

// Every numeric cast in this file is a bounded conversion of a time (ns), a rate or a date; making
// each one a try_from would only line up `.unwrap()`s behind it. The one-letter bindings in civil() are the calendar's own notation.
#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    clippy::many_single_char_names
)]

mod outfile;
mod queue;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use reiny::bindings::{PortKind, Replay};
use reiny_engine_zenoh::zenoh::{self, Wait};

use crate::bus::{
    BusArgs, KEY_ROOT, KeyParts, contract_schemas, input_keys, input_policy, key_source,
    output_key, schema_fingerprint, verify_fingerprint,
};

#[derive(Args)]
pub(crate) struct BagArgs {
    #[command(subcommand)]
    command: BagCommand,
}

#[derive(Subcommand)]
enum BagCommand {
    /// Subscribe to the bus and record into MCAP (until Ctrl+C or `--duration`).
    Record(RecordArgs),
    /// Replay an MCAP onto the bus.
    Play(PlayArgs),
    /// Summarize what is in an MCAP.
    Info(InfoArgs),
}

pub(crate) fn run(args: BagArgs) -> Result<()> {
    match args.command {
        BagCommand::Record(a) => record(&a),
        BagCommand::Play(a) => play(&a),
        BagCommand::Info(a) => info(&a),
    }
}

// ===========================================================================
// record
// ===========================================================================

#[derive(Args)]
struct RecordArgs {
    /// The output file (default: `<yyyymmdd-HHMMSS>.mcap`, UTC).
    #[arg(long)]
    out: Option<PathBuf>,
    /// Filter the declared inputs by type segment (repeatable).
    #[arg(long = "type")]
    types: Vec<String>,
    /// Filter the declared inputs by source id (repeatable).
    #[arg(long)]
    from: Vec<String>,
    /// Do not record this type (repeatable).
    #[arg(long = "exclude-type")]
    exclude_types: Vec<String>,
    /// Stop after this many seconds (default: at Ctrl+C).
    #[arg(long)]
    duration: Option<f64>,
    /// Do not record the latched values (the snapshot) from before recording started.
    #[arg(long)]
    no_snapshot: bool,
    /// Register before publishers start; emit `bag_ready` and `bag_finished` JSONL on stdout.
    #[arg(long)]
    ready_json: bool,
    #[command(flatten)]
    bus: BusArgs,
}

/// A channel's state while recording: the MCAP `channel_id` and whether its schema is registered.
struct RecordChannels<W: std::io::Write + std::io::Seek> {
    writer: mcap::Writer<W>,
    /// key → (`channel_id`, `sequence`).
    channels: BTreeMap<String, (u16, u32)>,
    /// The descriptor sets already fetched (FQN → subset bytes), handed to the schema when a channel is created.
    schemas: BTreeMap<String, (String, Vec<u8>)>,
    fingerprints: BTreeMap<String, u64>,
}

fn record(args: &RecordArgs) -> Result<()> {
    if args.ready_json {
        return record_registered(args);
    }
    // Set by the owner of a deployment for its modules, which it kills 2 s after a stop.
    let managed = std::env::var_os("REINY_MODULE_REPORT").is_some();
    let bindings = args.bus.bindings()?;
    let domain = args.bus.domain();
    let contracts = record_contracts(args, &bindings, &domain)?;
    let (session, _) = args.bus.open()?;
    // Before the wait for the publishers, so that a signal or a stop of the module ends it.
    let (runtime, cloudy) = args.bus.context(session.clone(), bindings.clone())?;
    let Stops {
        stop,
        signalled,
        module_stopping,
    } = Stops::watch(&runtime, &cloudy)?;
    let found = contract_schemas(&session, &contracts, &|| stop.load(Ordering::SeqCst))?;
    drop(session);
    let Some(schemas) = found.filter(|_| !stop.load(Ordering::SeqCst)) else {
        anyhow::ensure!(
            !cloudy.transport_closed(),
            "the transport closed before recording; no file written"
        );
        return stopped_before_recording(signalled.get().copied());
    };
    let mut fingerprints = BTreeMap::new();
    for (key, (fqn, set)) in &schemas {
        fingerprints.insert(key.clone(), schema_fingerprint(set, fqn)?);
    }
    // Before the inputs: what arrives from their declaration on goes into it.
    let queue = queue::Queue::new(queue::QUEUE_BYTES);
    let inputs = record_inputs(&cloudy, &bindings, &domain, &fingerprints, &queue.intake)?;
    let out = args
        .out
        .clone()
        .unwrap_or_else(|| PathBuf::from(format!("{}.mcap", utc_stamp(now_unix_nanos()))));

    let file = outfile::create(&out)?;
    // To find the file again at the end: another recorder may move it.
    let created = file
        .try_clone()
        .with_context(|| format!("creating {}", out.display()))?;
    let file = std::io::BufWriter::new(file);
    let writer = mcap::Writer::with_options(
        file,
        mcap::WriteOptions::new().compression(Some(mcap::Compression::Zstd)),
    )
    .map_err(anyhow::Error::msg)?;
    let mut sink = McapSink {
        state: RecordChannels {
            writer,
            channels: BTreeMap::new(),
            schemas,
            fingerprints,
        },
        contracts,
        filter: Filter::new(&args.types, &args.from, &args.exclude_types),
    };

    // Only an owner kills soon after its stop: by hand there is the full time.
    let owner_stops = move || managed && module_stopping.load(Ordering::SeqCst);
    let deadline = args
        .duration
        .map(|s| Instant::now() + Duration::from_secs_f64(s));

    tracing::info!(out = %out.display(), domain = %domain, "recording; Ctrl+C to stop");
    let late_file = created
        .try_clone()
        .with_context(|| format!("creating {}", out.display()))?;
    let outcome = queue::run(
        runtime.handle(),
        queue,
        inputs,
        &mut sink,
        move || stop.load(Ordering::SeqCst) || deadline.is_some_and(|at| Instant::now() >= at),
        owner_stops.clone(),
        queue::LIMITS,
        late(late_file, out.clone(), owner_stops),
    );

    let found = outfile::now_at(&created, &out);
    let out = found.as_deref().unwrap_or(&out).display().to_string();
    let queue::Outcome { written, dropped } = match outcome {
        Ok(outcome) => outcome,
        Err(error) => {
            say(&format!("{out} — incomplete file: {error:#}"));
            return Err(error.context(format!("incomplete file: {out}")));
        }
    };
    let ending = Ending {
        written,
        dropped,
        transport_closed: cloudy.transport_closed(),
        moved_away: found.is_none(),
    };
    tracing::info!(messages = written, dropped, out = %out, "recording finished");
    say(&format!("{out} — {ending}"));
    // Not all that was sent is in the file: a script must be able to tell.
    ensure_whole(&ending, &out)
}

/// What tells a recorder to leave, besides `--duration`.
struct Stops {
    /// A signal or a stop of the module.
    stop: Arc<AtomicBool>,
    /// The signal, if it was one.
    signalled: Arc<std::sync::OnceLock<crate::signals::Signal>>,
    module_stopping: Arc<AtomicBool>,
}

impl Stops {
    fn watch(
        runtime: &tokio::runtime::Runtime,
        cloudy: &Arc<reiny::ModuleContext>,
    ) -> Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let signalled = Arc::new(std::sync::OnceLock::new());
        crate::signals::on_stop({
            let stop = Arc::clone(&stop);
            let signalled = Arc::clone(&signalled);
            move |signal| {
                let _ = signalled.set(signal);
                stop.store(true, Ordering::SeqCst);
            }
        })?;
        let module_stopping = Arc::new(AtomicBool::new(false));
        {
            let cloudy = Arc::clone(cloudy);
            let stop = Arc::clone(&stop);
            let module_stopping = Arc::clone(&module_stopping);
            runtime.spawn(async move {
                cloudy.shutdown().await;
                module_stopping.store(true, Ordering::SeqCst);
                stop.store(true, Ordering::SeqCst);
            });
        }
        Ok(Self {
            stop,
            signalled,
            module_stopping,
        })
    }
}

/// The end of a recorder that was told to stop while it still waited for its publishers.
fn stopped_before_recording(signal: Option<crate::signals::Signal>) -> Result<()> {
    const SAID: &str = "stopped before recording; no file written";
    let Some(signal) = signal else {
        // The stop of its module, which it has followed.
        say(SAID);
        return Ok(());
    };
    // Ends as the signal asks for, as it did before there was anything to clean up.
    crate::signals::note_end(signal);
    Err(anyhow::Error::new(reiny_launch::PrepareError::Cancelled).context(SAID))
}

/// How a recording with a completed file ended.
#[derive(Clone, Copy)]
struct Ending {
    written: u64,
    /// Arrived and not written.
    dropped: u64,
    /// Nothing sent after that arrived, and how much that was cannot be known.
    transport_closed: bool,
    /// The file is no longer in its directory.
    moved_away: bool,
}

/// What the last line says after the name of the file.
impl std::fmt::Display for Ending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            written,
            dropped,
            transport_closed,
            moved_away,
        } = *self;
        if moved_away {
            return write!(
                f,
                "moved or removed while recording: the file is not under this name \
                 ({written} messages written to it)"
            );
        }
        if dropped == 0 && !transport_closed {
            return write!(f, "{written} messages, 0 dropped");
        }
        write!(f, "complete file")?;
        if dropped > 0 {
            write!(f, ", {dropped} samples lost")?;
        }
        if transport_closed {
            write!(
                f,
                ", but the transport closed: what was sent after that is missing"
            )?;
        }
        write!(f, " ({written} messages written)")
    }
}

/// Exit 1 unless all that was sent to the recorder is in the file it names.
fn ensure_whole(ending: &Ending, out: &str) -> Result<()> {
    if ending.dropped == 0 && !ending.transport_closed && !ending.moved_away {
        return Ok(());
    }
    bail!("{ending}: {out}")
}

/// Print a line; one that cannot be written must not end the recorder another way.
fn say(line: &str) {
    out!("{line}");
}

/// What becomes of a file that is not complete by its deadline. An owner kills 2 s after its
/// stop: the line goes out before that, but the process stays, as a disk that answers meanwhile
/// still gets a complete file.
fn late(
    created: std::fs::File,
    out: PathBuf,
    stopped_by_owner: impl FnOnce() -> bool + Send + 'static,
) -> impl FnOnce(u64) + Send + 'static {
    move |written| {
        // An owner kills soon after the line.
        let (stay, patience) = if stopped_by_owner() {
            (OUTLASTS_THE_KILL, Duration::from_millis(100))
        } else {
            (Duration::ZERO, LOOKUP)
        };
        let out = name_when_late(created, out, patience);
        give_up(&out, written, stay)
    }
}

/// How the recording's file, created at `out`, is called by a recorder that gives up on a disk
/// that does not answer: by the name it is under now if that can be told within `patience`, and
/// never by one that may be another recorder's file.
fn name_when_late(created: std::fs::File, out: PathBuf, patience: Duration) -> String {
    let shown = format!("the file created as {}", out.display());
    let (tell, told) = std::sync::mpsc::sync_channel(1);
    // The directory may be on the disk that hangs.
    std::thread::spawn(move || {
        // Only unix can tell files apart.
        if cfg!(unix)
            && let Some(found) = outfile::now_at(&created, &out)
        {
            let _ = tell.send(found.display().to_string());
        }
    });
    told.recv_timeout(patience).unwrap_or(shown)
}

/// How long a recorder that nobody is about to kill looks for the name of its file.
const LOOKUP: Duration = Duration::from_secs(1);

/// Longer than an owner waits before it kills, and an end for a recorder nobody kills.
const OUTLASTS_THE_KILL: Duration = Duration::from_secs(5);

/// Say that the file is incomplete and end the process after `stay`: the thread that writes it
/// does not return. If it does after all, the file is completed and the process ends before that.
fn give_up(out: &str, written: u64, stay: Duration) -> ! {
    let line = format!(
        "{out} — incomplete file: the disk did not take the rest in time ({written} messages \
         handed to the file, of which fewer may be readable)"
    );
    aside(move || say(&line));
    std::thread::sleep(stay);
    let error = format!("incomplete file: {out}");
    err!("{error}");
    crate::output::finish();
    std::process::exit(1)
}

/// Print from a thread of its own, as the output may be a file on the disk that hangs.
fn aside(print: impl FnOnce() + Send + 'static) {
    let (done, printing) = std::sync::mpsc::sync_channel::<()>(0);
    std::thread::spawn(move || {
        let _done = done;
        print();
    });
    // Short: a deployment that is stopping kills soon after.
    let _ = printing.recv_timeout(Duration::from_millis(100));
}

/// The recording's file.
struct McapSink {
    state: RecordChannels<std::io::BufWriter<std::fs::File>>,
    contracts: BTreeMap<String, reiny::bindings::EndpointContract>,
    filter: Filter,
}

impl queue::Sink for McapSink {
    fn write(&mut self, key: &str, sample: reiny::RawEnvelope, log: u64) -> Result<bool> {
        let pubt = sample.timestamp.unwrap_or(log);
        let latched = self.contracts[key].replay == Replay::Last;
        write_sample(
            &mut self.state,
            key,
            &sample.payload,
            sample.schema,
            log,
            pubt,
            latched,
            &self.filter,
        )
    }

    fn finish(&mut self) -> Result<()> {
        self.state.writer.finish().context("finishing the file")?;
        Ok(())
    }
}

/// A declared input of the recording. Its samples go into the queue as they arrive.
struct RecorderInput(reiny::RawSubscriber);

impl queue::Input for RecorderInput {
    async fn follow(&mut self) {
        // Nothing is handed out here. Being polled brings the retained values of a latched input.
        while self.0.recv().await.is_some() {}
    }
}

/// This is transport tooling, not a compiled application port: registration and schema
/// verification are separate. In particular, `bag_ready` never claims SDK module readiness.
#[derive(serde::Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum RecordEvent<'a> {
    BagReady {
        v: u32,
        domain: &'a str,
        inputs: usize,
        sources: usize,
    },
    BagFinished {
        v: u32,
        messages: u64,
    },
}

fn record_event(event: &RecordEvent<'_>) -> Result<()> {
    crate::output::deliver(event_line(event)?)?;
    Ok(())
}

fn event_line(event: &RecordEvent<'_>) -> Result<Vec<u8>> {
    let mut line = serde_json::to_vec(event)?;
    line.push(b'\n');
    Ok(line)
}

enum PendingRecord {
    Live(reiny::engine::Sample),
    Presence(reiny::engine::Presence),
}

struct RegisteredRecord {
    // Drop the receiver first, unblocking callbacks before dropping declarations.
    receiver: Option<zenoh::handlers::FifoChannelHandler<PendingRecord>>,
    _guards: Vec<reiny::engine::Guard>,
    engine: reiny_engine_zenoh::Zenoh,
    bindings: reiny::bindings::ModuleBindings,
    contracts: BTreeMap<String, reiny::bindings::EndpointContract>,
    domain: String,
}

fn record_registered(args: &RecordArgs) -> Result<()> {
    let bindings = args.bus.bindings()?;
    anyhow::ensure!(
        std::env::var_os("REINY_MODULE_REPORT").is_none(),
        "--ready-json registers a transport recorder, not a managed application; run it before apply"
    );
    let domain = args.bus.domain();
    let contracts = record_contracts(args, &bindings, &domain)?;
    let (stop, mut stopping) = tokio::sync::watch::channel(false);
    let untold = stop.clone();
    let runtime = tokio::runtime::Runtime::new()?;
    let interrupt = stop.clone();
    crate::signals::on_stop(move |_| {
        interrupt.send_replace(true);
    })?;
    let (session, _) = args.bus.open()?;
    let engine = reiny_engine_zenoh::Zenoh::from_session(session);
    let out = args
        .out
        .clone()
        .unwrap_or_else(|| PathBuf::from(format!("{}.mcap", utc_stamp(now_unix_nanos()))));
    let file = std::io::BufWriter::new(outfile::create(&out)?);
    let mut state = RecordChannels {
        writer: mcap::Writer::with_options(
            file,
            mcap::WriteOptions::new().compression(Some(mcap::Compression::Zstd)),
        )
        .map_err(anyhow::Error::msg)?,
        channels: BTreeMap::new(),
        schemas: BTreeMap::new(),
        fingerprints: BTreeMap::new(),
    };
    let mut registered = register_record(engine, bindings, contracts, domain, stop)?;
    anyhow::ensure!(!*stopping.borrow(), "bag registration cancelled");
    let ready = event_line(&RecordEvent::BagReady {
        v: 1,
        domain: &registered.domain,
        inputs: registered.bindings.inputs.len(),
        sources: registered.contracts.len(),
    })?;
    // Waited for beside the recording, which a reader that is slow must not hold.
    let told = std::thread::spawn(move || {
        crate::output::deliver(ready).inspect_err(|_| {
            untold.send_replace(true);
        })
    });
    let result = runtime.block_on(registered.record_pending(args, &mut state, &mut stopping));
    // Even a rejected sample leaves an inspectable finalized file, but never a success sentinel.
    state.writer.finish().map_err(anyhow::Error::msg)?;
    told.join()
        .map_err(|_| anyhow::anyhow!("writing `bag_ready` panicked"))??;
    let count = result?;
    record_event(&RecordEvent::BagFinished {
        v: 1,
        messages: count,
    })?;
    Ok(())
}

fn register_record(
    engine: reiny_engine_zenoh::Zenoh,
    bindings: reiny::bindings::ModuleBindings,
    contracts: BTreeMap<String, reiny::bindings::EndpointContract>,
    domain: String,
    stop: tokio::sync::watch::Sender<bool>,
) -> Result<RegisteredRecord> {
    use reiny::engine::{Engine, Key};
    use zenoh::handlers::IntoHandler;
    let mut guards = Vec::new();
    // The receiver drops before the guards, unblocking callbacks even on failure.
    let (sender, receiver) = zenoh::handlers::FifoChannel::new(256).into_handler();
    for key in contracts.keys() {
        let key = Key::parse(key).context("invalid declared record key")?;
        let sender = sender.clone();
        guards.push(engine.subscribe(
            &key,
            Box::new(move |sample| {
                sender.call(PendingRecord::Live(sample));
            }),
        )?);
    }
    // Watch retained sources only after every live subscription is installed.
    for (key, contract) in &contracts {
        if contract.replay == Replay::Last {
            let key = Key::parse(key).context("invalid declared record key")?;
            let sender = sender.clone();
            guards.push(engine.watch_alive(
                &key,
                Box::new(move |event| {
                    sender.call(PendingRecord::Presence(event));
                }),
            )?);
        }
    }
    for (name, port) in &bindings.inputs {
        guards.push(
            engine.declare_alive(
                &Key::input(&domain, &bindings.namespace, name, &port.contract.type_name)
                    .with_chunk(reiny::engine::SUB_CHUNK),
            )?,
        );
    }
    let stop_key = Key::module(
        &domain,
        Some(&bindings.namespace),
        reiny::engine::STOP_CHUNK,
    );
    let reply_key = stop_key.clone();
    guards.push(engine.respond(
        &stop_key,
        Box::new(move |query| {
            // As a signal does: nothing waits for an output without end from here on.
            crate::output::interrupt();
            stop.send_replace(true);
            let _ = query.reply(&reply_key, b"ack".to_vec(), None);
        }),
    )?);
    Ok(RegisteredRecord {
        receiver: Some(receiver),
        _guards: guards,
        engine,
        bindings,
        contracts,
        domain,
    })
}

impl RegisteredRecord {
    async fn record_pending<W: std::io::Write + std::io::Seek>(
        &mut self,
        args: &RecordArgs,
        state: &mut RecordChannels<W>,
        stopping: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Result<u64> {
        use reiny::engine::Engine;
        let filter = Filter::new(&args.types, &args.from, &args.exclude_types);
        let mut count = 0;
        let mut seen = std::collections::HashSet::new();
        let mut queried = std::collections::HashSet::new();
        let mut snapshots = std::collections::VecDeque::<Box<dyn reiny::engine::RawReplies>>::new();
        let deadline = async {
            match args.duration {
                Some(seconds) => tokio::time::sleep(Duration::from_secs_f64(seconds)).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(deadline);
        let mut closing = false;
        let mut pending = std::collections::VecDeque::new();
        loop {
            let sample = tokio::select! {
                biased;
                _ = stopping.changed(), if !closing => {
                    closing = true;
                    if let Some(receiver) = self.receiver.take() {
                        pending.extend(receiver.drain());
                    }
                    snapshots.clear();
                    continue;
                }
                () = &mut deadline, if !closing => {
                    closing = true;
                    if let Some(receiver) = self.receiver.take() {
                        pending.extend(receiver.drain());
                    }
                    snapshots.clear();
                    continue;
                }
                event = async {
                    match &self.receiver {
                        Some(receiver) => receiver.recv_async().await.ok(),
                        None => pending.pop_front(),
                    }
                } => {
                    match event {
                        None => break,
                        Some(PendingRecord::Live(sample)) => {
                            seen.insert(sample.key.clone());
                            sample
                        }
                        Some(PendingRecord::Presence(reiny::engine::Presence::Joined(key))) => {
                            if !closing && queried.insert(key.clone()) {
                                snapshots.push_back(self.engine.query(&key, record_query())?);
                            }
                            continue;
                        }
                        Some(PendingRecord::Presence(reiny::engine::Presence::Left(key))) => {
                            queried.remove(&key);
                            seen.remove(&key);
                            continue;
                        }
                    }
                }
                reply = async {
                    match snapshots.front_mut() {
                        Some(replies) => replies.next().await,
                        None => std::future::pending().await,
                    }
                } => {
                    match reply {
                        None => { snapshots.pop_front(); continue; }
                        Some(Err(_)) => continue,
                        Some(Ok(sample)) if seen.contains(&sample.key) => continue,
                        Some(Ok(sample)) => sample,
                    }
                }
            };
            if self.write_verified(state, &sample, &filter).await? {
                count += 1;
            }
        }
        Ok(count)
    }

    async fn write_verified<W: std::io::Write + std::io::Seek>(
        &self,
        state: &mut RecordChannels<W>,
        sample: &reiny::engine::Sample,
        filter: &Filter,
    ) -> Result<bool> {
        let key = sample.key.to_string();
        let contract = self
            .contracts
            .get(&key)
            .context("undeclared record source")?;
        if !state.fingerprints.contains_key(&key) {
            self.discover_schema(&sample.key, state).await?;
        }
        let fingerprint = sample
            .attachment
            .as_deref()
            .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
            .map(u64::from_le_bytes);
        let now = now_unix_nanos();
        write_sample(
            state,
            &key,
            &sample.payload,
            fingerprint,
            now,
            sample.timestamp.unwrap_or(now),
            contract.replay == Replay::Last,
            filter,
        )
    }

    async fn discover_schema<W: std::io::Write + std::io::Seek>(
        &self,
        source_key: &reiny::engine::Key,
        state: &mut RecordChannels<W>,
    ) -> Result<()> {
        use reiny::engine::{Engine, Key};
        let key = source_key.to_string();
        let contract = &self.contracts[&key];
        let schema_key = source_key.with_chunk(format!("@schema/{}", contract.type_name));
        let mut replies = self.engine.query(&schema_key, record_query())?;
        let mut descriptor = None;
        while let Some(reply) = replies.next().await {
            let reply =
                reply.map_err(|error| anyhow::anyhow!("{}", String::from_utf8_lossy(&error)))?;
            anyhow::ensure!(
                reply.key == schema_key,
                "descriptor source differs from declared endpoint"
            );
            let set = reiny_build::descriptor_subset(&reply.payload, &contract.type_name)?
                .context("descriptor does not contain declared type")?;
            let fingerprint = schema_fingerprint(&set, &contract.type_name)?;
            if let Some((previous, _)) = &descriptor {
                anyhow::ensure!(*previous == fingerprint, "conflicting endpoint descriptors");
            }
            descriptor = Some((fingerprint, set));
        }
        let (fingerprint, set) =
            descriptor.with_context(|| format!("no descriptor for declared endpoint {key}"))?;
        for port in self.bindings.inputs.values() {
            if port.sources.iter().any(|source| {
                source_key.source.as_deref() == Some(&source.namespace)
                    && source_key.port() == Some(&source.port)
            }) {
                for source in &port.sources {
                    let other = Key::output(
                        &self.domain,
                        &source.namespace,
                        &source.port,
                        &port.contract.type_name,
                    )
                    .to_string();
                    anyhow::ensure!(
                        state
                            .fingerprints
                            .get(&other)
                            .is_none_or(|expected| *expected == fingerprint),
                        "declared input sources disagree on schema fingerprint"
                    );
                }
            }
        }
        state.fingerprints.insert(key.clone(), fingerprint);
        state.schemas.insert(key, (contract.type_name.clone(), set));
        Ok(())
    }
}

fn record_query() -> reiny::engine::QueryParams {
    reiny::engine::QueryParams {
        payload: None,
        attachment: None,
        timeout: Duration::from_secs(3),
    }
}

fn record_contracts(
    args: &RecordArgs,
    bindings: &reiny::bindings::ModuleBindings,
    domain: &str,
) -> Result<BTreeMap<String, reiny::bindings::EndpointContract>> {
    anyhow::ensure!(
        bindings.outputs.is_empty(),
        "bag record contract cannot contain outputs"
    );
    let mut contracts = BTreeMap::new();
    for (name, port) in &bindings.inputs {
        anyhow::ensure!(
            port.contract.kind == PortKind::Stream,
            "bag record supports only stream inputs"
        );
        let (contract, keys) = input_keys(bindings, domain, name, PortKind::Stream, None)?;
        input_policy(&contract, true)?;
        anyhow::ensure!(
            !args.no_snapshot || contract.replay == Replay::Live,
            "--no-snapshot conflicts with the declared replay:last input policy"
        );
        for key in keys {
            contracts.insert(key, contract.clone());
        }
    }
    anyhow::ensure!(
        !contracts.is_empty(),
        "bag record requires declared stream inputs"
    );
    Ok(contracts)
}

fn record_inputs(
    cloudy: &reiny::ModuleContext,
    bindings: &reiny::bindings::ModuleBindings,
    domain: &str,
    fingerprints: &BTreeMap<String, u64>,
    intake: &queue::Intake,
) -> Result<Vec<RecorderInput>> {
    let mut inputs = Vec::new();
    for (name, port) in &bindings.inputs {
        let (_, keys) = input_keys(bindings, domain, name, PortKind::Stream, None)?;
        let expected = fingerprints[&keys[0]];
        anyhow::ensure!(
            keys.iter().all(|key| fingerprints[key] == expected),
            "declared input sources disagree on schema fingerprint"
        );
        let intake = intake.clone();
        let prefix = format!("{KEY_ROOT}/{domain}");
        let ty = crate::bus::topic_type(&port.contract).to_owned();
        // On the engine's receive thread: `offer` never waits.
        let each = move |sample: Option<reiny::RawEnvelope>| {
            intake.offer(sample.map(|sample| {
                let (source, port) = (&sample.source, &sample.source_port);
                (format!("{prefix}/{source}/@out/{port}/{ty}"), sample)
            }));
        };
        inputs.push(RecorderInput(cloudy.raw_input_each(
            name,
            &port.contract.type_name,
            expected,
            each,
        )?));
    }
    cloudy.ready()?;
    Ok(inputs)
}

/// Write one sample into the MCAP, creating the channel (and its schema, if any) the first time a key
#[allow(clippy::too_many_arguments)]
fn write_sample<W: std::io::Write + std::io::Seek>(
    state: &mut RecordChannels<W>,
    key: &str,
    payload: &[u8],
    fingerprint: Option<u64>,
    log_time: u64,
    publish_time: u64,
    latched: bool,
    filter: &Filter,
) -> Result<bool> {
    let Some(parts) = KeyParts::parse(key) else {
        return Ok(false);
    };
    if !filter.accepts(&parts) {
        return Ok(false);
    }
    let expected = state
        .fingerprints
        .get(key)
        .context("sample came from an undeclared input")?;
    verify_fingerprint(*expected, fingerprint)?;

    let channel_id = if let Some(&(id, _)) = state.channels.get(key) {
        id
    } else {
        let schema_id = match state.schemas.get(key) {
            Some((fqn, subset)) => state
                .writer
                .add_schema(fqn, "protobuf", subset)
                .context("writing the file")?,
            None => 0,
        };
        let mut meta: BTreeMap<String, String> = BTreeMap::new();
        meta.insert("reiny.domain".to_string(), parts.domain.to_string());
        meta.insert("reiny.source".to_string(), parts.source.to_string());
        meta.insert("reiny.port".to_string(), parts.port.to_string());
        meta.insert("reiny.key".to_string(), key.to_string());
        meta.insert(
            "reiny.fingerprint_version".to_string(),
            reiny::SCHEMA_FINGERPRINT_VERSION.to_string(),
        );
        meta.insert("reiny.type".to_string(), parts.ty.to_string());
        if let Some(fp) = fingerprint {
            meta.insert("reiny.schema".to_string(), format!("{fp:016x}"));
        }
        if latched {
            meta.insert("reiny.latched".to_string(), "true".to_string());
        }
        let id = state
            .writer
            .add_channel(schema_id, key, "protobuf", &meta)
            .context("writing the file")?;
        state.channels.insert(key.to_string(), (id, 0));
        id
    };

    let seq = match state.channels.get_mut(key) {
        Some(entry) => {
            let s = entry.1;
            entry.1 += 1;
            s
        }
        None => return Ok(false), // inserted just above, so it should be there; do not panic if not.
    };
    state
        .writer
        .write_to_known_channel(
            &mcap::records::MessageHeader {
                channel_id,
                sequence: seq,
                log_time,
                publish_time,
            },
            payload,
        )
        .context("writing the file")?;
    Ok(true)
}

// ===========================================================================
// play
// ===========================================================================

#[derive(Args)]
struct PlayArgs {
    /// The MCAP to replay.
    file: PathBuf,
    /// Map an exact recorded endpoint key to a declared output (repeatable).
    #[arg(long = "map", value_name = "RECORDED-KEY=OUTPUT")]
    mappings: Vec<String>,
    /// Require this source identity (it must equal the contract's endpoint namespace).
    #[arg(long = "as")]
    as_id: Option<String>,
    /// The replay speed (1.0 = real time, 2.0 = twice as fast).
    #[arg(long, default_value_t = 1.0)]
    rate: f64,
    /// Go back to the start on reaching the end.
    #[arg(long = "loop")]
    looping: bool,
    /// Skip this many seconds from the start.
    #[arg(long)]
    start: Option<f64>,
    /// How long to replay (in seconds, counted from `--start`).
    #[arg(long)]
    duration: Option<f64>,
    /// Replay only this type (repeatable).
    #[arg(long = "type")]
    types: Vec<String>,
    /// Replay only this source (repeatable; matched against the id before any rewrite).
    #[arg(long)]
    from: Vec<String>,
    /// Replay into a domain that has live publishers too (this removes the safety catch).
    #[arg(long)]
    force: bool,
    #[command(flatten)]
    bus: BusArgs,
}

/// What a channel needs at replay time: its output key and reiny's conventions.
struct PlayChannel {
    /// The mapped named output key, with the target domain and declared namespace.
    key: String,
    ty: String,
    publisher: Arc<reiny::DeclaredPublisher>,
}

fn play(args: &PlayArgs) -> Result<()> {
    let bindings = args.bus.bindings()?;
    anyhow::ensure!(
        bindings.inputs.is_empty(),
        "bag play contract cannot contain inputs"
    );
    anyhow::ensure!(
        !args.mappings.is_empty(),
        "bag play requires --map recorded-key=output"
    );
    let domain = args.bus.domain();
    if !(args.rate.is_finite() && args.rate > 0.0) {
        bail!("--rate must be a positive number");
    }
    let bytes =
        std::fs::read(&args.file).with_context(|| format!("reading {}", args.file.display()))?;

    // Build the channel catalogue first (the type, latched and fingerprint are wanted before any message body is read).
    let summary = mcap::Summary::read(&bytes)
        .map_err(anyhow::Error::msg)?
        .context("bag has no summary section; recover it with `mcap recover`")?;

    let plan = playback_plan(args, &bindings, &domain, &summary)?;
    let (session, _) = args.bus.open()?;

    // The safety catch: refuse by default when the replay domain has a live publisher of the same type.
    // Looked at **before** declaring our own publishers (so as not to count them).
    if !args.force {
        guard_live_publishers(&session, &domain, &plan)?;
    }

    // Stand up each channel's publisher + liveliness token (+ latched queryable).
    let (runtime, cloudy) = args.bus.context(session, bindings)?;
    let channels = declare_play_channels(&cloudy, plan)?;
    let stop = Arc::new(AtomicBool::new(false));
    {
        let stop = Arc::clone(&stop);
        ctrlc::set_handler(move || stop.store(true, Ordering::SeqCst))
            .context("installing Ctrl+C handler")?;
    }
    {
        let cloudy = Arc::clone(&cloudy);
        let stop = Arc::clone(&stop);
        runtime.spawn(async move {
            cloudy.shutdown().await;
            stop.store(true, Ordering::SeqCst);
        });
    }
    cloudy.ready()?;

    let msgs = replay_order(&bytes, args.start, args.duration)?;
    if msgs.is_empty() {
        tracing::warn!("no messages in the selected range");
        return Ok(());
    }
    for time in msgs.iter().filter_map(|it| it.set_back_to) {
        tracing::warn!(
            "the clock of the recorder was set back: the replay goes on from {} without waiting",
            utc_full(time)
        );
    }
    let first = msgs[0].at;

    loop {
        let t0 = Instant::now();
        for Due {
            at,
            channel_id,
            data,
            ..
        } in &msgs
        {
            if stop.load(Ordering::SeqCst) {
                return Ok(());
            }
            let Some(ch) = channels.get(channel_id) else {
                continue;
            };
            // Sleep to an absolute deadline (so it does not drift the way accumulated relative sleeps do).
            // What is a little older than the first one played is due at once.
            let target = t0 + after(at.saturating_sub(first), args.rate);
            while !stop.load(Ordering::SeqCst) && Instant::now() < target {
                std::thread::sleep(
                    target
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(50)),
                );
            }
            if stop.load(Ordering::SeqCst) {
                return Ok(());
            }
            ch.publisher
                .send(data.clone())
                .with_context(|| format!("publishing {} to {}", ch.ty, ch.key))?;
        }
        if !args.looping {
            break;
        }
    }
    tracing::info!(messages = msgs.len(), "playback finished");
    Ok(())
}

/// A channel's information after filtering and before declaring.
struct PlannedChannel {
    key: String,
    ty: String,
    name: String,
    fqn: String,
    fingerprint: u64,
}

fn playback_mappings(arguments: &[String]) -> Result<BTreeMap<&str, &str>> {
    let mut mappings = BTreeMap::new();
    let mut outputs = std::collections::BTreeSet::new();
    for mapping in arguments {
        let (recorded, output) = mapping
            .split_once('=')
            .context("--map requires recorded-key=output")?;
        anyhow::ensure!(
            KeyParts::parse(recorded).is_some()
                && recorded.contains("/@out/")
                && !output.is_empty(),
            "--map requires an exact recorded endpoint key and an output name"
        );
        anyhow::ensure!(
            mappings.insert(recorded, output).is_none(),
            "duplicate mapping for recorded endpoint {recorded}"
        );
        anyhow::ensure!(
            outputs.insert(output),
            "multiple recorded endpoints map to output {output}"
        );
    }
    Ok(mappings)
}

fn playback_plan(
    args: &PlayArgs,
    bindings: &reiny::bindings::ModuleBindings,
    domain: &str,
    summary: &mcap::Summary,
) -> Result<BTreeMap<u16, PlannedChannel>> {
    let filter = Filter::new(&args.types, &args.from, &[]);
    let mut plan = BTreeMap::new();
    let mappings = playback_mappings(&args.mappings)?;
    let mut used = std::collections::BTreeSet::new();
    for (id, ch) in &summary.channels {
        let Some(parts) = KeyParts::parse(&ch.topic) else {
            continue;
        };
        if !filter.accepts(&parts) {
            continue;
        }
        let schema = ch
            .schema
            .as_ref()
            .context("bag playback requires a protobuf schema for every selected channel")?;
        anyhow::ensure!(
            schema.encoding == "protobuf" && ch.message_encoding == "protobuf",
            "bag playback requires protobuf channel and schema encodings"
        );
        let name = mappings
            .get(ch.topic.as_str())
            .with_context(|| format!("missing --map for recorded endpoint {}", ch.topic))?;
        anyhow::ensure!(
            used.insert(ch.topic.as_str()),
            "ambiguous recorded endpoint {} has multiple channels",
            ch.topic
        );
        let output = bindings
            .outputs
            .get(*name)
            .with_context(|| format!("undeclared mapped output {name}"))?;
        anyhow::ensure!(
            output.contract.kind == PortKind::Stream && output.contract.type_name == schema.name,
            "bag channel {} is incompatible with mapped output {name}",
            ch.topic
        );
        anyhow::ensure!(
            parts.ty == crate::bus::topic_type(&output.contract),
            "bag channel type differs from its descriptor"
        );
        let (_, key) = output_key(
            bindings,
            domain,
            name,
            PortKind::Stream,
            args.as_id.as_deref(),
        )?;
        let fingerprint = schema_fingerprint(&schema.data, &schema.name)?;
        anyhow::ensure!(
            ch.metadata.get("reiny.key").map(String::as_str) == Some(ch.topic.as_str())
                && ch.metadata.get("reiny.port").map(String::as_str) == Some(parts.port)
                && ch.metadata.get("reiny.source").map(String::as_str) == Some(parts.source)
                && ch.metadata.get("reiny.domain").map(String::as_str) == Some(parts.domain)
                && ch.metadata.get("reiny.type").map(String::as_str) == Some(parts.ty)
                && ch.metadata.get("reiny.fingerprint_version")
                    == Some(&reiny::SCHEMA_FINGERPRINT_VERSION.to_string()),
            "bag channel {} lacks consistent named endpoint metadata",
            ch.topic
        );
        let recorded = ch
            .metadata
            .get("reiny.schema")
            .and_then(|value| u64::from_str_radix(value, 16).ok());
        verify_fingerprint(fingerprint, recorded)?;
        plan.insert(
            *id,
            PlannedChannel {
                key,
                ty: parts.ty.to_string(),
                name: (*name).to_string(),
                fqn: schema.name.clone(),
                fingerprint,
            },
        );
    }
    if plan.is_empty() {
        bail!("nothing to play (no channels matched the filters)");
    }
    anyhow::ensure!(
        used.len() == mappings.len(),
        "--map names an absent or filtered recorded endpoint"
    );
    anyhow::ensure!(
        mappings.len() == bindings.outputs.len(),
        "bag play must map every declared output"
    );
    Ok(plan)
}

/// For each planned channel, look for a live publisher **other than ours** in the replay domain.
fn guard_live_publishers(
    session: &zenoh::Session,
    domain: &str,
    plan: &BTreeMap<u16, PlannedChannel>,
) -> Result<()> {
    let mut types: Vec<&str> = plan.values().map(|p| p.ty.as_str()).collect();
    types.sort_unstable();
    types.dedup();
    for ty in types {
        let key = format!("{KEY_ROOT}/{domain}/**/@out/*/{ty}");
        let Ok(replies) = session.liveliness().get(&key).wait() else {
            continue;
        };
        let mut live: Vec<String> = Vec::new();
        for reply in &replies {
            if let Ok(sample) = reply.result() {
                let id = key_source(sample.key_expr().as_str());
                if !id.is_empty() && !live.iter().any(|s| s == id) {
                    live.push(id.to_string());
                }
            }
        }
        if !live.is_empty() {
            bail!(
                "live publisher(s) for {ty} in domain {domain:?}: {}\n       \
                 replay elsewhere (--domain) or override with --force",
                live.join(", ")
            );
        }
    }
    Ok(())
}

fn declare_play_channels(
    cloudy: &reiny::ModuleContext,
    plan: BTreeMap<u16, PlannedChannel>,
) -> Result<BTreeMap<u16, PlayChannel>> {
    let mut channels = BTreeMap::new();
    let mut publishers = BTreeMap::new();
    for (id, p) in plan {
        if !publishers.contains_key(&p.name) {
            publishers.insert(
                p.name.clone(),
                Arc::new(cloudy.raw_output(&p.name, &p.fqn, p.fingerprint)?),
            );
        }
        let publisher = Arc::clone(&publishers[&p.name]);
        channels.insert(
            id,
            PlayChannel {
                key: p.key,
                ty: p.ty,
                publisher,
            },
        );
    }
    Ok(channels)
}

/// A message older than the newest one before it by more than this: the recorder's clock was set
/// back. By less, it is only out of order.
///
/// Five inputs of 100 to 1000 Hz step back 5 ms at most, on two cores too: this is 20 times that.
const SET_BACK: u64 = 100_000_000;

/// The time of a replay at rate 1, in ns from the first message of the file. It follows the
/// stamps, except where the clock was set back: there it goes on without a pause.
#[derive(Default)]
struct Timeline {
    /// A stamp and its time in the replay, from which the following stamps are counted.
    base: Option<(u64, u64)>,
    /// The newest stamp since then.
    newest: u64,
}

impl Timeline {
    /// When the message stamped `time`, the next one of the file, is due, and whether the clock
    /// was set back before it.
    fn due(&mut self, time: u64) -> (u64, bool) {
        let (stamp, at) = *self.base.get_or_insert((time, 0));
        if time.saturating_add(SET_BACK) < self.newest {
            let now = at.saturating_add(self.newest.saturating_sub(stamp));
            self.base = Some((time, now));
            self.newest = time;
            return (now, true);
        }
        self.newest = self.newest.max(time);
        (at.saturating_add(time.saturating_sub(stamp)), false)
    }
}

/// How long after the start a message due `at` ns into the replay is sent.
fn after(at: u64, rate: f64) -> Duration {
    Duration::from_nanos((at as f64 / rate) as u64)
}

struct Due {
    /// See [`Timeline`].
    at: u64,
    channel_id: u16,
    data: Vec<u8>,
    /// The stamp of this message, if the clock was set back before it.
    set_back_to: Option<u64>,
}

/// Read an MCAP linearly, in the order of the file, cut to `--start` / `--duration` of the replay.
fn replay_order(bytes: &[u8], start: Option<f64>, duration: Option<f64>) -> Result<Vec<Due>> {
    let mut timeline = Timeline::default();
    let mut out = Vec::new();
    for msg in mcap::MessageStream::new(bytes).map_err(anyhow::Error::msg)? {
        let msg = msg.map_err(anyhow::Error::msg)?;
        let (at, set_back) = timeline.due(msg.log_time);
        if let Some(s) = start
            && at < (s * 1e9) as u64
        {
            continue;
        }
        if let Some(d) = duration {
            // Not the end of the bag: a later message can be a little earlier.
            let from = start.unwrap_or(0.0);
            if at > ((from + d) * 1e9) as u64 {
                continue;
            }
        }
        out.push(Due {
            at,
            channel_id: msg.channel.id,
            data: msg.data.into_owned(),
            set_back_to: set_back.then_some(msg.log_time),
        });
    }
    Ok(out)
}

// ===========================================================================
// info
// ===========================================================================

#[derive(Args)]
struct InfoArgs {
    /// The MCAP to summarize.
    file: PathBuf,
}

fn info(args: &InfoArgs) -> Result<()> {
    let bytes =
        std::fs::read(&args.file).with_context(|| format!("reading {}", args.file.display()))?;
    let summary = mcap::Summary::read(&bytes)
        .map_err(anyhow::Error::msg)?
        .context("bag has no summary section; recover it with `mcap recover`")?;
    let stats = summary
        .stats
        .as_ref()
        .context("bag has no statistics record")?;

    let start = stats.message_start_time;
    let end = stats.message_end_time;
    let span_s = (end.saturating_sub(start)) as f64 / 1e9;
    result!(
        "{}  {:.1} s  ({} → {})  {} messages",
        args.file.display(),
        span_s,
        utc_full(start),
        utc_full(end),
        stats.message_count,
    );

    // The domain comes from the channels' metadata (they should agree; if not, list them).
    let mut domains: Vec<&str> = summary
        .channels
        .values()
        .filter_map(|c| c.metadata.get("reiny.domain").map(String::as_str))
        .collect();
    domains.sort_unstable();
    domains.dedup();
    if !domains.is_empty() {
        result!("domain: {}", domains.join(", "));
    }

    // One row per channel: source / type / count / mean Hz / latched / schema + fingerprint.
    let mut rows: Vec<Row> = summary
        .channels
        .iter()
        .map(|(id, ch)| {
            let count = stats.channel_message_counts.get(id).copied().unwrap_or(0);
            let m = &ch.metadata;
            Row {
                source: format!(
                    "{}:{}",
                    m.get("reiny.source").map_or("", String::as_str),
                    m.get("reiny.port").map_or("", String::as_str)
                ),
                ty: m
                    .get("reiny.type")
                    .cloned()
                    .unwrap_or_else(|| ch.topic.clone()),
                count,
                hz: if span_s > 0.0 {
                    count as f64 / span_s
                } else {
                    0.0
                },
                latched: m.get("reiny.latched").map(String::as_str) == Some("true"),
                schema: ch.schema.as_ref().map(|s| s.name.clone()),
                fingerprint: m.get("reiny.schema").cloned(),
            }
        })
        .collect();
    rows.sort_by(|a, b| (&a.source, &a.ty).cmp(&(&b.source, &b.ty)));

    let w_src = rows.iter().map(|r| r.source.len()).max().unwrap_or(0);
    let w_ty = rows.iter().map(|r| r.ty.len()).max().unwrap_or(0);
    for r in &rows {
        let latched = if r.latched { "latched" } else { "       " };
        // The descriptor (its type name, if any) and the fingerprint are printed independently — a stage-1 bag carries only the fingerprint.
        let schema = r.schema.as_deref().map_or("—".to_string(), str::to_string);
        let fp = r
            .fingerprint
            .as_deref()
            .map_or(String::new(), |f| format!("  {f}"));
        result!(
            "  {:<w_src$}  {:<w_ty$}  {:>7}  {:>6.1} Hz  {latched}  schema {schema}{fp}",
            r.source,
            r.ty,
            r.count,
            r.hz,
        );
    }
    Ok(())
}

struct Row {
    source: String,
    ty: String,
    count: u64,
    hz: f64,
    latched: bool,
    schema: Option<String>,
    fingerprint: Option<String>,
}

// ===========================================================================
// Shared odds and ends
// ===========================================================================

/// The type / source / excluded-type filter. An empty allow list means "everything".
struct Filter {
    types: Vec<String>,
    from: Vec<String>,
    exclude: Vec<String>,
}

impl Filter {
    fn new(types: &[String], from: &[String], exclude: &[String]) -> Self {
        Self {
            types: types.to_vec(),
            from: from.to_vec(),
            exclude: exclude.to_vec(),
        }
    }

    fn accepts(&self, parts: &KeyParts<'_>) -> bool {
        if self.exclude.iter().any(|t| t == parts.ty) {
            return false;
        }
        if !self.types.is_empty() && !self.types.iter().any(|t| t == parts.ty) {
            return false;
        }
        if !self.from.is_empty() && !self.from.iter().any(|s| s == parts.source) {
            return false;
        }
        true
    }
}

fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Unix nanoseconds → `yyyymmdd-HHMMSS` (UTC). For the default file name.
fn utc_stamp(ns: u64) -> String {
    let (y, mo, d, h, mi, s) = civil(ns / 1_000_000_000);
    format!("{y:04}{mo:02}{d:02}-{h:02}{mi:02}{s:02}")
}

/// Unix nanoseconds → `yyyy-mm-dd HH:MM:SS` (UTC). For info's output.
fn utc_full(ns: u64) -> String {
    let (y, mo, d, h, mi, s) = civil(ns / 1_000_000_000);
    format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}")
}

/// Unix seconds → (year, month, day, hour, minute, second) UTC. Howard Hinnant's `civil_from_days`.
/// Fifteen lines to avoid pulling in the `time` crate (only a bag's file name and display need it).
fn civil(secs: u64) -> (i64, u32, u32, u32, u32, u32) {
    let days = (secs / 86_400) as i64;
    let rem = (secs % 86_400) as u32;
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = if mo <= 2 { y + 1 } else { y };
    (y, mo, d, h, mi, s)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod ending_tests {
    use super::{Ending, name_when_late, outfile};

    #[test]
    fn a_file_given_up_on_is_named_only_when_it_can_be_found() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("run.mcap");
        let file = outfile::create(&out).unwrap();
        // A test host under load is slower than any of the recorder's limits.
        let patience = std::time::Duration::from_secs(30);
        let name =
            |file: &std::fs::File| name_when_late(file.try_clone().unwrap(), out.clone(), patience);
        let as_created = format!("the file created as {}", out.display());
        #[cfg(unix)]
        {
            assert_eq!(name(&file), out.display().to_string());
            let _second = outfile::create(&out).unwrap();
            assert_eq!(
                name(&file),
                dir.path().join("run.1.mcap").display().to_string()
            );
            std::fs::remove_file(dir.path().join("run.1.mcap")).unwrap();
        }
        assert_eq!(name(&file), as_created);
    }

    #[test]
    fn the_last_line_says_what_is_missing() {
        let whole = Ending {
            written: 7,
            dropped: 0,
            transport_closed: false,
            moved_away: false,
        };
        assert_eq!(whole.to_string(), "7 messages, 0 dropped");
        assert!(super::ensure_whole(&whole, "a").is_ok());
        for (ending, said) in [
            (
                Ending {
                    dropped: 2,
                    ..whole
                },
                "complete file, 2 samples lost (7 messages written)",
            ),
            (
                Ending {
                    transport_closed: true,
                    ..whole
                },
                "complete file, but the transport closed: what was sent after that is missing \
                 (7 messages written)",
            ),
            (
                Ending {
                    dropped: 2,
                    transport_closed: true,
                    ..whole
                },
                "complete file, 2 samples lost, but the transport closed: what was sent after \
                 that is missing (7 messages written)",
            ),
            (
                Ending {
                    moved_away: true,
                    ..whole
                },
                "moved or removed while recording: the file is not under this name (7 messages \
                 written to it)",
            ),
        ] {
            assert_eq!(ending.to_string(), said);
            assert!(super::ensure_whole(&ending, "a").is_err(), "{said}");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    fn playback_fixture() -> (PlayArgs, reiny::bindings::ModuleBindings, mcap::Summary) {
        use clap::Parser;
        #[derive(Parser)]
        struct Command {
            #[command(flatten)]
            args: PlayArgs,
        }
        let args = Command::parse_from(["play", "recording.mcap"]).args;
        let bindings = serde_yaml::from_str(
            "version: 3\nnamespace: replay\nendpoint_namespace: replay\ninputs: {}\noutputs:\n  left:\n    contract: {type: e2e.Probe}\n  right:\n    contract: {type: e2e.Probe}\n",
        ).unwrap();
        let set = crate::codec::tests::probe_set();
        let fingerprint = schema_fingerprint(&set, "e2e.Probe").unwrap();
        let keys = [
            "reiny/v3/lab/ctrl/@out/left/e2e.Probe",
            "reiny/v3/lab/ctrl/@out/right/e2e.Probe",
        ];
        let mut bytes = std::io::Cursor::new(Vec::new());
        {
            let mut state = RecordChannels {
                writer: mcap::Writer::new(&mut bytes).unwrap(),
                channels: BTreeMap::new(),
                schemas: keys
                    .iter()
                    .map(|key| ((*key).into(), ("e2e.Probe".into(), set.clone())))
                    .collect(),
                fingerprints: keys
                    .iter()
                    .map(|key| ((*key).into(), fingerprint))
                    .collect(),
            };
            for key in keys {
                write_sample(
                    &mut state,
                    key,
                    &[],
                    Some(fingerprint),
                    1,
                    1,
                    false,
                    &Filter::new(&[], &[], &[]),
                )
                .unwrap();
            }
            state.writer.finish().unwrap();
        }
        let summary = mcap::Summary::read(bytes.get_ref()).unwrap().unwrap();
        (args, bindings, summary)
    }

    #[test]
    fn replay_maps_exact_recorded_endpoints_without_type_inference() {
        let (mut args, bindings, summary) = playback_fixture();
        assert!(playback_plan(&args, &bindings, "replay", &summary).is_err());
        args.mappings = vec![
            "reiny/v3/lab/ctrl/@out/left/e2e.Probe=right".into(),
            "reiny/v3/lab/ctrl/@out/right/e2e.Probe=left".into(),
        ];
        let plan = playback_plan(&args, &bindings, "replay", &summary).unwrap();
        for (id, channel) in &summary.channels {
            let expected = if channel.topic.contains("/left/") {
                "right"
            } else {
                "left"
            };
            assert_eq!(plan[id].name, expected);
            assert_eq!(
                plan[id].key,
                format!("reiny/v3/replay/replay/@out/{expected}/e2e.Probe")
            );
            assert_eq!(channel.metadata["reiny.key"], channel.topic);
            assert_eq!(
                channel.metadata["reiny.port"],
                if expected == "right" { "left" } else { "right" }
            );
        }
    }

    #[test]
    fn replay_rejects_duplicate_ambiguous_and_incompatible_mappings() {
        let (mut args, mut bindings, mut summary) = playback_fixture();
        let first = "reiny/v3/lab/ctrl/@out/left/e2e.Probe=left";
        let second = "reiny/v3/lab/ctrl/@out/right/e2e.Probe=right";
        for mappings in [
            vec![first],
            vec![first, first, second],
            vec![first, "reiny/v3/lab/ctrl/@out/right/e2e.Probe=left"],
            vec![first, "reiny/v3/lab/ctrl/@out/unknown/e2e.Probe=right"],
            vec![first, "reiny/v3/lab/ctrl/@out/right/e2e.Probe=unknown"],
        ] {
            args.mappings = mappings.into_iter().map(str::to_string).collect();
            assert!(playback_plan(&args, &bindings, "replay", &summary).is_err());
        }
        args.mappings = vec![first.into(), second.into()];
        bindings.outputs.get_mut("left").unwrap().contract.type_name = "other.Probe".into();
        assert!(playback_plan(&args, &bindings, "replay", &summary).is_err());
        bindings.outputs.get_mut("left").unwrap().contract.type_name = "e2e.Probe".into();
        let duplicate = Arc::clone(summary.channels.values().next().unwrap());
        summary.channels.insert(99, duplicate);
        assert!(playback_plan(&args, &bindings, "replay", &summary).is_err());
        summary.channels.remove(&99);
        let channel = Arc::make_mut(summary.channels.values_mut().next().unwrap());
        channel
            .metadata
            .insert("reiny.schema".into(), "0000000000000000".into());
        assert!(playback_plan(&args, &bindings, "replay", &summary).is_err());
    }

    #[test]
    fn live_samples_and_snapshots_are_not_written_without_matching_schema() {
        let key = "reiny/v3/lab/ctrl/@out/probe/e2e.Probe";
        let set = crate::codec::tests::probe_set();
        let expected = schema_fingerprint(&set, "e2e.Probe").unwrap();
        let mut state = RecordChannels {
            writer: mcap::Writer::new(std::io::Cursor::new(Vec::new())).unwrap(),
            channels: BTreeMap::new(),
            schemas: BTreeMap::from([(key.into(), ("e2e.Probe".into(), set))]),
            fingerprints: BTreeMap::from([(key.into(), expected)]),
        };
        let filter = Filter::new(&[], &[], &[]);
        for latched in [false, true] {
            for fingerprint in [None, Some(expected ^ 1)] {
                assert!(
                    write_sample(&mut state, key, &[], fingerprint, 1, 1, latched, &filter)
                        .is_err()
                );
                assert!(state.channels.is_empty());
            }
        }
        assert!(write_sample(&mut state, key, &[], Some(expected), 1, 1, true, &filter).unwrap());
        state.writer.finish().unwrap();
    }

    #[test]
    fn filter_types_from_exclude() {
        let f = Filter::new(&["A".into()], &["ctrl".into()], &["B".into()]);
        let mk = |src, ty| KeyParts {
            domain: "d",
            source: src,
            port: "out",
            ty,
        };
        assert!(f.accepts(&mk("ctrl", "A")));
        assert!(!f.accepts(&mk("gui", "A")), "the wrong source");
        assert!(!f.accepts(&mk("ctrl", "B")), "an excluded type");
        assert!(!f.accepts(&mk("ctrl", "C")), "not on the allow list");
        // An empty filter passes everything.
        let all = Filter::new(&[], &[], &[]);
        assert!(all.accepts(&mk("any", "Any")));
    }

    #[test]
    fn civil_matches_known_epochs() {
        assert_eq!(civil(0), (1970, 1, 1, 0, 0, 0));
        // 2025-08-27 10:14:02 UTC = 1756289642
        assert_eq!(civil(1_756_289_642), (2025, 8, 27, 10, 14, 2));
        assert_eq!(utc_stamp(1_756_289_642_000_000_000), "20250827-101402");
        // A leap day: 2024-02-29 00:00:00 UTC = 1709164800
        assert_eq!(civil(1_709_164_800), (2024, 2, 29, 0, 0, 0));
    }

    /// When each of the stamps (in ms) is sent, in ms after the start, and how often the clock
    /// was set back.
    fn schedule(stamps: &[u64], rate: f64) -> (Vec<u64>, usize) {
        let mut timeline = Timeline::default();
        let mut jumps = 0;
        let due = stamps.iter().map(|stamp| {
            let (at, set_back) = timeline.due(stamp * 1_000_000);
            jumps += usize::from(set_back);
            u64::try_from(after(at, rate).as_millis()).unwrap()
        });
        (due.collect(), jumps)
    }

    #[test]
    fn what_is_a_little_out_of_order_is_sent_at_once() {
        // A millisecond, then exactly 100 ms, behind the newest one.
        let (due, jumps) = schedule(&[5000, 5100, 5099, 5200, 5100, 5300], 1.0);
        assert_eq!(due, [0, 100, 99, 200, 100, 300]);
        assert_eq!(jumps, 0);
    }

    /// Small steps back add up: each is measured from the newest stamp, not from the one before.
    #[test]
    fn it_is_the_newest_stamp_that_the_next_one_is_measured_from() {
        let (due, jumps) = schedule(&[5000, 6000, 5950, 5890, 5990], 1.0);
        assert_eq!(due, [0, 1000, 950, 1000, 1100]);
        assert_eq!(jumps, 1);
    }

    #[test]
    fn a_clock_set_back_keeps_the_pauses_that_follow() {
        // By 30 s in the middle of a recording, and not below its first stamp.
        let (due, jumps) = schedule(&[100_000, 160_000, 130_000, 130_500, 131_000], 1.0);
        assert_eq!(due, [0, 60_000, 60_000, 60_500, 61_000]);
        assert_eq!(jumps, 1);
        // Below the first stamp.
        let (due, jumps) = schedule(&[100_000, 101_000, 40_000, 42_000], 1.0);
        assert_eq!(due, [0, 1000, 1000, 3000]);
        assert_eq!(jumps, 1);
    }

    #[test]
    fn every_setting_back_counts_and_the_rate_applies_after_it() {
        let stamps = [100_000, 104_000, 50_000, 52_000, 10_000, 9_999, 16_000];
        let (due, jumps) = schedule(&stamps, 2.0);
        assert_eq!(due, [0, 2000, 2000, 3000, 3000, 3000, 6000]);
        assert_eq!(jumps, 2);
    }

    #[test]
    fn a_message_far_ahead_is_waited_for_and_the_clock_then_counts_as_set_back() {
        let (due, jumps) = schedule(&[10_000, 11_000, 1_000_000, 12_000, 13_000], 1.0);
        assert_eq!(due, [0, 1000, 990_000, 990_000, 991_000]);
        assert_eq!(jumps, 1);
    }

    /// A bag with one message per time, in that order.
    fn bag_of(times_ms: &[u64]) -> Vec<u8> {
        let mut bytes = std::io::Cursor::new(Vec::new());
        let mut writer = mcap::Writer::new(&mut bytes).unwrap();
        let channel = writer
            .add_channel(0, "key", "protobuf", &BTreeMap::new())
            .unwrap();
        for (sequence, time) in (0..).zip(times_ms) {
            let header = mcap::records::MessageHeader {
                channel_id: channel,
                sequence,
                log_time: time * 1_000_000,
                publish_time: 0,
            };
            writer.write_to_known_channel(&header, &[]).unwrap();
        }
        writer.finish().unwrap();
        drop(writer);
        bytes.into_inner()
    }

    /// `--start` and `--duration` count the seconds of the replay, not stamps.
    #[test]
    fn start_and_duration_count_along_the_replay() {
        let bag = bag_of(&[100_000, 110_000, 50_000, 52_000, 54_000]);
        let at = |start, duration| -> Vec<u64> {
            let due = replay_order(&bag, start, duration).unwrap();
            due.iter().map(|it| it.at / 1_000_000_000).collect()
        };
        assert_eq!(at(None, None), [0, 10, 10, 12, 14]);
        assert_eq!(at(None, Some(5.0)), [0]);
        assert_eq!(at(Some(10.0), Some(2.0)), [10, 10, 12]);
        assert_eq!(at(Some(11.0), None), [12, 14]);
    }

    /// A message past the end of `--duration` does not end the bag: the next one can be a little
    /// earlier, and within it.
    #[test]
    fn what_is_past_the_duration_does_not_end_the_replay() {
        let due = replay_order(&bag_of(&[0, 1050, 960]), None, Some(1.0)).unwrap();
        let at: Vec<u64> = due.iter().map(|it| it.at / 1_000_000).collect();
        assert_eq!(at, [0, 960]);
    }
}
