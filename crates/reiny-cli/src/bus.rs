//! The bus vocabulary `reiny bag` / `reiny topic` / `reiny node` / `reiny service` share.
//!
//! Named v3 endpoint keys (namespace, direction, port and protobuf type), module controls,
//! building a session by the same path a module does, and collecting the descriptors a
//! running publisher / server announces. Only what cannot be written without knowing reiny's and
//! zenoh's conventions lives here; the statistics and the printing belong to each subcommand.
//!
//! Bus calls are synchronous via zenoh's `.wait()`; deployment and bridge adapters use their own runtimes.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use clap::Args;
use reiny::RuntimeOptions;
use reiny::bindings::{
    EndpointAddress, EndpointContract, MODULE_REPORT_VERSION, ModuleBindings, ModuleReport,
    PortEndpoint, PortKind, PortReport, ReceiveBuffer, Replay,
};
use reiny::engine::EngineSource as _;
use reiny_engine_zenoh::ZenohOptions;
use reiny_engine_zenoh::zenoh::{self, Wait};

/// The key prefix and the side chunk names. Kept in step with reiny proper (verbatim, so `*` never sees them).
pub(crate) const KEY_ROOT: &str = "reiny/v3";
pub(crate) const SCHEMA_CHUNK: &str = "@schema";
pub(crate) const SERVICE_CHUNK: &str = "@service";
pub(crate) const SUB_CHUNK: &str = "@sub";
pub(crate) const LAUNCH_CHUNK: &str = "@launch";

/// The fabric arguments, spelled as a launch spells them. Shared by every subcommand.
#[derive(Args, Clone)]
pub(crate) struct BusArgs {
    /// Runtime identity supplied by the deployment owner.
    #[arg(long = "id", alias = "name", global = true)]
    pub(crate) runtime_id: Option<String>,
    /// Application configuration supplied by the deployment owner.
    #[arg(long, global = true)]
    pub(crate) config: Option<PathBuf>,
    /// Prepared named endpoint contract resolved from main.yaml.
    #[arg(long, global = true)]
    pub(crate) module_bindings: Option<PathBuf>,
    /// The logical namespace (default: `--domain` > `REINY_DOMAIN` > "default").
    #[arg(long, global = true)]
    pub(crate) domain: Option<String>,
    /// A zenoh configuration file (JSON5 / JSON / YAML).
    #[arg(long, global = true)]
    pub(crate) zenoh_config: Option<PathBuf>,
    /// An endpoint to connect to (repeatable, e.g. `tcp/127.0.0.1:7447`).
    #[arg(long, global = true)]
    pub(crate) connect: Vec<String>,
    /// zenoh's mode (`peer` / `client` / `router`).
    #[arg(long, global = true)]
    pub(crate) zenoh_mode: Option<String>,
    /// The engine a deployment configures: these commands run on zenoh and refuse any other.
    #[arg(long, global = true, value_parser = own_engine)]
    #[expect(dead_code, reason = "its parser is the check")]
    engine: Option<String>,
    /// A deployment's settings of its engine: a zenoh configuration file, as `--zenoh-config`.
    #[arg(long, global = true, conflicts_with = "zenoh_config")]
    pub(crate) engine_config: Option<PathBuf>,
}

impl BusArgs {
    /// `conflicts_with` sees one command at a time: of a command with a subcommand, one flag
    /// before it and the other behind it both arrive.
    pub(crate) fn refuse_two_engine_files(&self) {
        if self.zenoh_config.is_some() && self.engine_config.is_some() {
            clap::Error::raw(
                clap::error::ErrorKind::ArgumentConflict,
                "the argument '--engine-config <ENGINE_CONFIG>' cannot be used with \
                 '--zenoh-config <ZENOH_CONFIG>'\n",
            )
            .exit();
        }
    }
}

/// Parsed with the arguments, so that another engine is refused before anything is opened.
fn own_engine(configured: &str) -> Result<String, String> {
    let options = ZenohOptions::default();
    let own = options.engine_id();
    if configured == own {
        Ok(configured.to_owned())
    } else {
        Err(format!(
            "this command runs on the engine `{own}`, the deployment configures `{configured}`"
        ))
    }
}

impl BusArgs {
    pub(crate) fn context(
        &self,
        session: zenoh::Session,
        bindings: ModuleBindings,
    ) -> Result<(
        tokio::runtime::Runtime,
        std::sync::Arc<reiny::ModuleContext>,
    )> {
        let runtime = tokio::runtime::Runtime::new()?;
        let engine = std::sync::Arc::new(reiny_engine_zenoh::Zenoh::from_session(session));
        let options = self
            .runtime_options(&bindings.namespace, engine)
            .with_bindings(bindings);
        let cloudy = runtime.block_on(reiny::ModuleContext::open(options))?;
        Ok((runtime, std::sync::Arc::new(cloudy)))
    }

    /// Data commands never open a session before validating their complete prepared contract.
    pub(crate) fn bindings(&self) -> Result<ModuleBindings> {
        let path = self.module_bindings.as_ref().context(
            "data operations require --module-bindings (a prepared main.yaml endpoint contract)",
        )?;
        let bindings: ModuleBindings = serde_json::from_slice(
            &std::fs::read(path).with_context(|| format!("reading {}", path.display()))?,
        )
        .with_context(|| format!("parsing {}", path.display()))?;
        validate_bindings(&bindings, &self.domain())?;
        ensure!(
            self.runtime_id
                .as_deref()
                .is_none_or(|id| id == bindings.namespace),
            "--id must match the bindings namespace"
        );
        Ok(bindings)
    }

    /// Map the fabric arguments onto the same `RuntimeOptions` a launch uses (so the defaults,
    /// `REINY_DOMAIN` and the json5-ification of `--connect` all take a launch's path). tracing is off:
    pub(crate) fn runtime_options(
        &self,
        id: &str,
        engine: impl Into<reiny::engine::EngineChoice>,
    ) -> RuntimeOptions {
        let mut opts = RuntimeOptions::new(id, engine).without_tracing();
        opts.configure_launch(self.domain.as_deref(), self.config.clone());
        opts
    }

    /// The domain a launch with these arguments would resolve.
    pub(crate) fn domain(&self) -> String {
        self.runtime_options("reiny-cli", self.zenoh_options())
            .domain
    }

    /// The fabric arguments as zenoh options.
    pub(crate) fn zenoh_options(&self) -> ZenohOptions {
        let mut options = ZenohOptions::default();
        options.use_zenoh_file(
            self.zenoh_config
                .clone()
                .or_else(|| self.engine_config.clone()),
        );
        if !self.connect.is_empty() {
            let list = self
                .connect
                .iter()
                .map(|e| format!("\"{e}\""))
                .collect::<Vec<_>>()
                .join(",");
            options.override_zenoh("connect/endpoints", format!("[{list}]"));
        }
        if let Some(m) = &self.zenoh_mode {
            options.override_zenoh("mode", format!("\"{m}\""));
        }
        options
    }

    /// Build a (zenoh session, resolved domain) pair from the fabric arguments.
    pub(crate) fn open(&self) -> Result<(zenoh::Session, String)> {
        let config = self.zenoh_options().zenoh_config()?;
        let session = zenoh::open(config)
            .wait()
            .map_err(anyhow::Error::msg)
            .context("opening zenoh session")?;
        Ok((session, self.domain()))
    }
}

/// Direct dynamic inputs/callers report only ports actually validated and opened by this command.
pub(crate) fn ready_inputs(
    session: &zenoh::Session,
    domain: &str,
    bindings: &ModuleBindings,
    inputs: BTreeMap<String, PortReport>,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<(
    zenoh::liveliness::LivelinessToken,
    zenoh::query::Queryable<()>,
)> {
    ensure!(
        bindings.outputs.is_empty() && inputs.len() == bindings.inputs.len(),
        "CLI command must implement every endpoint in its prepared contract"
    );
    for (name, report) in &inputs {
        ensure!(
            bindings
                .inputs
                .get(name)
                .is_some_and(|input| input.contract == report.contract),
            "runtime report differs from endpoint contract"
        );
    }
    let report = ModuleReport {
        version: MODULE_REPORT_VERSION,
        engine: Some(ZenohOptions::default().engine_id().to_owned()),
        fingerprint_version: reiny::SCHEMA_FINGERPRINT_VERSION,
        namespace: bindings.namespace.clone(),
        endpoint_namespace: bindings.endpoint_namespace.clone(),
        inputs,
        outputs: BTreeMap::new(),
    };
    if let Some(path) = std::env::var_os("REINY_MODULE_REPORT") {
        let path = PathBuf::from(path);
        ensure!(
            path.is_absolute(),
            "REINY_MODULE_REPORT requires an absolute path"
        );
        let temporary = path.with_extension(format!("{}.tmp", std::process::id()));
        std::fs::write(&temporary, serde_json::to_vec(&report)?)?;
        std::fs::rename(temporary, path)?;
    }
    let stop_key = format!(
        "{KEY_ROOT}/{domain}/{}/{}",
        bindings.namespace,
        reiny::engine::STOP_CHUNK
    );
    let reply_key = stop_key.clone();
    let control = session
        .declare_queryable(stop_key)
        .callback(move |query| {
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = query.reply(reply_key.clone(), b"ack".to_vec()).wait();
        })
        .wait()
        .map_err(anyhow::Error::msg)?;
    let token = session
        .liveliness()
        .declare_token(format!(
            "{KEY_ROOT}/{domain}/{}/{}",
            bindings.namespace,
            reiny::engine::READY_CHUNK,
        ))
        .wait()
        .map_err(anyhow::Error::msg)?;
    Ok((token, control))
}

pub(crate) fn stream_report(
    contract: &EndpointContract,
    schema: u64,
    sources: &[EndpointAddress],
) -> PortReport {
    PortReport {
        type_name: contract.type_name.clone(),
        schema,
        contract: contract.clone(),
        response: None,
        endpoint: PortEndpoint::Input {
            sources: sources.to_vec(),
        },
    }
}

fn segment(value: &str) -> bool {
    !value.is_empty()
        && !value.contains(['/', '*', '?', '#', '$', '@'])
        && !value.contains(char::is_whitespace)
}

pub(crate) fn validate_bindings(bindings: &ModuleBindings, domain: &str) -> Result<()> {
    ensure!(segment(domain), "data domain must be one exact key segment");
    bindings.validate()?;
    ensure!(
        bindings.children.is_empty(),
        "CLI bindings cannot delegate endpoints to owned children"
    );
    Ok(())
}

pub(crate) fn topic_type(contract: &EndpointContract) -> &str {
    &contract.type_name
}

pub(crate) fn contract_schema(
    session: &zenoh::Session,
    key: &str,
    contract: &EndpointContract,
) -> Result<(String, Vec<u8>)> {
    let (fqn, set) = collect_schemas(session, key)
        .remove(key)
        .with_context(|| format!("no descriptor for declared endpoint {key}"))?;
    ensure!(
        fqn == contract.type_name,
        "descriptor type differs from endpoint contract for {key}"
    );
    Ok((fqn, set))
}

/// Of each endpoint the FQN of its type and the descriptor set of it.
pub(crate) type Schemas = BTreeMap<String, (String, Vec<u8>)>;

/// How long [`contract_schemas`] goes on asking for a publisher it has not seen.
const SEEN_WITHIN: Duration = Duration::from_secs(5);
/// The pause before it asks again.
const ASK_AGAIN_AFTER: Duration = Duration::from_millis(100);
/// How soon a wait for publishers notices a stop.
const LOOK_AT_STOP: Duration = Duration::from_millis(20);

/// [`contract_schema`] for every endpoint of `contracts`. In zenoh's peer mode a publisher that
/// already runs may not be seen yet, so those without an answer are asked again for up to
/// [`SEEN_WITHIN`]. `None` if `stopped` turned true first.
pub(crate) fn contract_schemas(
    session: &zenoh::Session,
    contracts: &BTreeMap<String, EndpointContract>,
    stopped: &dyn Fn() -> bool,
) -> Result<Option<Schemas>> {
    let deadline = Instant::now() + SEEN_WITHIN;
    let mut found = BTreeMap::new();
    let mut missed = false;
    loop {
        for (key, contract) in contracts {
            if found.contains_key(key) {
                continue;
            }
            // The answer of a first round may take as long as zenoh lets it; once something
            // is missing, no question outlasts the time left.
            let limit = missed.then(|| deadline.saturating_duration_since(Instant::now()));
            if limit == Some(Duration::ZERO) {
                break;
            }
            let Some(mut answered) = ask_schema(session, key, limit, stopped) else {
                return Ok(None);
            };
            match answered.remove(key) {
                Some((fqn, set)) => {
                    ensure!(
                        fqn == contract.type_name,
                        "descriptor type differs from endpoint contract for {key}"
                    );
                    found.insert(key.clone(), (fqn, set));
                }
                None => missed = true,
            }
        }
        if stopped() {
            return Ok(None);
        }
        let Some(key) = contracts.keys().find(|key| !found.contains_key(*key)) else {
            return Ok(Some(found));
        };
        let now = Instant::now();
        ensure!(now < deadline, "no descriptor for declared endpoint {key}");
        let again = deadline.min(now + ASK_AGAIN_AFTER);
        while Instant::now() < again {
            if stopped() {
                return Ok(None);
            }
            std::thread::sleep(LOOK_AT_STOP);
        }
    }
}

/// [`collect_schemas`] of one key, given up as soon as `stopped` turns true.
fn ask_schema(
    session: &zenoh::Session,
    key: &str,
    limit: Option<Duration>,
    stopped: &dyn Fn() -> bool,
) -> Option<BTreeMap<String, (String, Vec<u8>)>> {
    let mut schemas = BTreeMap::new();
    let selector = format!("{key}/{SCHEMA_CHUNK}/*");
    let mut get = session.get(&selector);
    if let Some(limit) = limit {
        get = get.timeout(limit);
    }
    match get.wait() {
        Ok(replies) => loop {
            if stopped() {
                return None;
            }
            match replies.recv_timeout(LOOK_AT_STOP) {
                Ok(Some(reply)) => add_schema(&mut schemas, &reply),
                Ok(None) => {}
                // Every answer is in.
                Err(_) => break,
            }
        },
        Err(error) => tracing::warn!(%error, "schema get failed"),
    }
    Some(own_schemas(schemas))
}

pub(crate) fn schema_fingerprint(set: &[u8], fqn: &str) -> Result<u64> {
    reiny_build::message_fingerprint(set, fqn)?
        .with_context(|| format!("descriptor set lacks the schema fingerprint for {fqn}"))
}

pub(crate) fn verify_fingerprint(expected: u64, received: Option<u64>) -> Result<()> {
    ensure!(
        received == Some(expected),
        "missing or mismatched schema fingerprint"
    );
    Ok(())
}

pub(crate) fn input_policy(contract: &EndpointContract, snapshot: bool) -> Result<()> {
    ensure!(
        contract.buffer == ReceiveBuffer::Fifo,
        "CLI input requires fifo buffering; latest buffering is unsupported"
    );
    ensure!(
        snapshot || contract.replay == Replay::Live,
        "CLI input replay:last is unsupported for this operation"
    );
    Ok(())
}

pub(crate) fn input_keys(
    bindings: &ModuleBindings,
    domain: &str,
    name: &str,
    kind: PortKind,
    source: Option<&str>,
) -> Result<(EndpointContract, Vec<String>)> {
    let port = bindings
        .inputs
        .get(name)
        .with_context(|| format!("undeclared input/uses endpoint {name:?}"))?;
    ensure!(
        port.contract.kind == kind,
        "wrong operation kind for input endpoint {name}"
    );
    ensure!(
        source.is_none_or(|s| port.sources.iter().any(|declared| declared.namespace == s)),
        "source is not declared for endpoint {name}"
    );
    let keys = port
        .sources
        .iter()
        .filter(|s| source.is_none_or(|wanted| wanted == s.namespace))
        .map(|source| {
            let key = reiny::engine::Key::output(
                domain,
                &source.namespace,
                &source.port,
                topic_type(&port.contract),
            );
            key.validate()?;
            Ok(key.to_string())
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((port.contract.clone(), keys))
}

pub(crate) fn output_key(
    bindings: &ModuleBindings,
    domain: &str,
    name: &str,
    kind: PortKind,
    source: Option<&str>,
) -> Result<(EndpointContract, String)> {
    let port = bindings
        .outputs
        .get(name)
        .with_context(|| format!("undeclared output/provides endpoint {name:?}"))?;
    ensure!(
        port.contract.kind == kind,
        "wrong operation kind for output endpoint {name}"
    );
    ensure!(
        source.is_none_or(|s| s == bindings.endpoint_namespace),
        "--as must match the contract endpoint namespace"
    );
    let key = reiny::engine::Key::output(
        domain,
        &bindings.endpoint_namespace,
        name,
        topic_type(&port.contract),
    );
    key.validate()?;
    Ok((port.contract.clone(), key.to_string()))
}

/// The domain, hierarchical source, named port and protobuf type. Side chunks are rejected.
pub(crate) struct KeyParts<'a> {
    pub(crate) domain: &'a str,
    pub(crate) source: &'a str,
    pub(crate) port: &'a str,
    pub(crate) ty: &'a str,
}

impl<'a> KeyParts<'a> {
    pub(crate) fn parse(key: &'a str) -> Option<Self> {
        let parsed = reiny::engine::Key::parse(key)?;
        if parsed.chunk.is_some() || parsed.endpoint.is_none() {
            return None;
        }
        Self::base_parts(key)
    }

    fn base_parts(key: &'a str) -> Option<Self> {
        let rest = key.strip_prefix("reiny/v3/")?;
        let (domain, rest) = rest.split_once('/')?;
        let (source, endpoint) = rest
            .split_once("/@out/")
            .or_else(|| rest.split_once("/@in/"))?;
        let (port, ty) = endpoint.split_once('/')?;
        if !segment(domain)
            || source.split('/').any(|part| !segment(part))
            || !segment(port)
            || !segment(ty)
        {
            return None;
        }
        Some(Self {
            domain,
            source,
            port,
            ty,
        })
    }

    /// A named endpoint key with a validated facet such as `@service` or `@sub`.
    pub(crate) fn parse_with_chunk(key: &'a str, chunk: &str) -> Option<Self> {
        reiny::engine::Key::parse(key)?;
        let base = key.strip_suffix(chunk)?.strip_suffix('/')?;
        Self::base_parts(base)
    }
}

/// Take the complete source namespace from a topic or presence key.
pub(crate) fn key_source(key: &str) -> &str {
    if reiny::engine::Key::parse(key).is_none() {
        return "";
    }
    let Some(rest) = key
        .strip_prefix("reiny/v3/")
        .and_then(|s| s.split_once('/').map(|(_, rest)| rest))
    else {
        return "";
    };
    let Some((source, _)) = rest.split_once("/@") else {
        return "";
    };
    if source.split('/').all(segment) {
        source
    } else {
        ""
    }
}

/// Read a zenoh attachment as reiny's fingerprint (8 bytes LE). `None` when the shape differs.
pub(crate) fn attachment_u64(sample: &zenoh::sample::Sample) -> Option<u64> {
    let bytes = sample.attachment()?.to_bytes();
    <[u8; 8]>::try_from(bytes.as_ref())
        .ok()
        .map(u64::from_le_bytes)
}

/// The keys of the liveliness tokens alive on `key` (sorted, deduplicated).
pub(crate) fn alive_keys(session: &zenoh::Session, key: &str) -> Result<Vec<String>> {
    let replies = session
        .liveliness()
        .get(key)
        .wait()
        .map_err(anyhow::Error::msg)
        .with_context(|| format!("liveliness get {key}"))?;
    let mut keys: Vec<String> = replies
        .iter()
        .filter_map(|r| r.result().ok().map(|s| s.key_expr().as_str().to_string()))
        .collect();
    keys.sort();
    keys.dedup();
    Ok(keys)
}

/// The subset of [`collect_schemas_all`] holding each key's **own type**'s descriptor (the one whose
/// full FQN matches the key's type segment). Enough for a pub/sub type.
pub(crate) fn collect_schemas(
    session: &zenoh::Session,
    pattern: &str,
) -> BTreeMap<String, (String, Vec<u8>)> {
    own_schemas(collect_schemas_all(session, pattern))
}

/// Of each key's descriptors the one of its own type.
fn own_schemas(
    schemas: BTreeMap<String, Vec<(String, Vec<u8>)>>,
) -> BTreeMap<String, (String, Vec<u8>)> {
    schemas
        .into_iter()
        .filter_map(|(base, named)| {
            let ty = KeyParts::base_parts(&base).map(|p| p.ty.to_string());
            let own = named
                .iter()
                .position(|(fqn, _)| Some(fqn.as_str()) == ty.as_deref())?;
            named.into_iter().nth(own).map(|n| (base, n))
        })
        .collect()
}

/// Fire one `@schema` query and collect the descriptor sets running publishers / servers announce.
/// The result is `<base key>` → `[(fqn, the FileDescriptorSet pruned to that message)]` (a service's
/// key announces two: the request and the response).
///
/// Patterns include the explicit `@out` or `@in` slot, which wildcards cannot cross.
pub(crate) fn collect_schemas_all(
    session: &zenoh::Session,
    pattern: &str,
) -> BTreeMap<String, Vec<(String, Vec<u8>)>> {
    let mut schemas: BTreeMap<String, Vec<(String, Vec<u8>)>> = BTreeMap::new();
    let key = format!("{pattern}/{SCHEMA_CHUNK}/*");
    let replies = match session.get(&key).wait() {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(error = %e, "schema get failed");
            return schemas;
        }
    };
    for reply in &replies {
        add_schema(&mut schemas, &reply);
    }
    tracing::debug!(schemas = schemas.len(), "collected schemas");
    schemas
}

/// Add the descriptor a reply to an `@schema` query carries.
fn add_schema(schemas: &mut BTreeMap<String, Vec<(String, Vec<u8>)>>, reply: &zenoh::query::Reply) {
    let Ok(sample) = reply.result() else { return };
    let full = sample.key_expr().as_str();
    if reiny::engine::Key::parse(full).is_none() {
        return;
    }
    // reiny/v3/<domain>/<namespace>/@out/<port>/<TYPE_NAME>/@schema/<fqn>
    let Some((base, fqn)) = full.split_once(&format!("/{SCHEMA_CHUNK}/")) else {
        return;
    };
    let file_set = sample.payload().to_bytes();
    match reiny_build::descriptor_subset(&file_set, fqn) {
        Ok(Some(subset)) => {
            schemas
                .entry(base.to_string())
                .or_default()
                .push((fqn.to_string(), subset));
        }
        Ok(None) => tracing::warn!(fqn, "@schema payload lacks the named message"),
        Err(e) => tracing::warn!(fqn, error = %e, "undecodable @schema payload"),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use reiny::bindings::Retention;

    #[test]
    fn dynamic_samples_require_the_exact_descriptor_fingerprint() {
        assert!(verify_fingerprint(42, None).is_err());
        assert!(verify_fingerprint(42, Some(41)).is_err());
        verify_fingerprint(42, Some(42)).unwrap();
        assert!(schema_fingerprint(b"not a descriptor", "test.Probe").is_err());
    }

    #[test]
    fn unsupported_input_policies_are_refused_explicitly() {
        let mut contract = EndpointContract {
            type_name: "test.Probe".into(),
            ..Default::default()
        };
        input_policy(&contract, false).unwrap();
        contract.buffer = ReceiveBuffer::Latest(1);
        assert!(input_policy(&contract, true).is_err());
        contract.buffer = ReceiveBuffer::Fifo;
        contract.replay = Replay::Last;
        assert!(input_policy(&contract, false).is_err());
        input_policy(&contract, true).unwrap();
    }

    fn bindings() -> ModuleBindings {
        serde_yaml::from_str(
            "version: 3\nnamespace: tools/cli\nendpoint_namespace: tools/cli\ninputs:\n  state:\n    contract: {type: robot.State}\n    sources: [{namespace: robot/control, port: state}, {namespace: robot/simulation, port: state}]\n  calibrate:\n    contract: {type: robot.Calibrate, kind: rpc, response: robot.Result}\n    sources: [{namespace: robot/control, port: calibrate}]\noutputs:\n  command:\n    contract: {type: robot.Command}\n",
        ).unwrap()
    }

    #[test]
    fn named_endpoints_resolve_only_exact_declared_addresses() {
        let bindings = bindings();
        validate_bindings(&bindings, "lab").unwrap();
        let (contract, keys) =
            input_keys(&bindings, "lab", "state", PortKind::Stream, None).unwrap();
        assert_eq!(contract.type_name, "robot.State");
        assert_eq!(
            keys,
            [
                "reiny/v3/lab/robot/control/@out/state/robot.State",
                "reiny/v3/lab/robot/simulation/@out/state/robot.State"
            ]
        );
        let (_, key) = output_key(&bindings, "lab", "command", PortKind::Stream, None).unwrap();
        assert_eq!(key, "reiny/v3/lab/tools/cli/@out/command/robot.Command");
        assert!(input_keys(&bindings, "lab", "State", PortKind::Stream, None).is_err());
        assert!(input_keys(&bindings, "lab", "state", PortKind::Stream, Some("**")).is_err());
        assert!(input_keys(&bindings, "lab", "calibrate", PortKind::Stream, None).is_err());
        assert!(output_key(&bindings, "lab", "state", PortKind::Stream, None).is_err());
        assert!(output_key(&bindings, "lab", "command", PortKind::Stream, Some("other")).is_err());
    }

    #[test]
    fn owned_cli_children_keep_the_declared_host_endpoint_address() {
        let mut bindings = bindings();
        bindings.namespace = "tools/cli/owned/inspector".into();
        validate_bindings(&bindings, "lab").unwrap();
        let (_, key) = output_key(&bindings, "lab", "command", PortKind::Stream, None).unwrap();
        assert_eq!(key, "reiny/v3/lab/tools/cli/@out/command/robot.Command");
    }

    #[test]
    fn invalid_contracts_are_refused_before_transport_operations() {
        for change in 0..10 {
            let mut bindings = bindings();
            match change {
                0 => bindings.version = 1,
                1 => bindings.endpoint_namespace = "other".into(),
                2 => bindings.inputs.get_mut("state").unwrap().sources[0].namespace = "**".into(),
                3 => bindings.inputs.get_mut("state").unwrap().sources.clear(),
                4 => bindings
                    .inputs
                    .get_mut("calibrate")
                    .unwrap()
                    .sources
                    .push(EndpointAddress {
                        namespace: "other".into(),
                        port: "calibrate".into(),
                    }),
                5 => {
                    bindings
                        .outputs
                        .get_mut("command")
                        .unwrap()
                        .contract
                        .type_name = "*".into();
                }
                6 => bindings.inputs.get_mut("state").unwrap().contract.retention = Retention::Last,
                7 => {
                    bindings
                        .inputs
                        .get_mut("calibrate")
                        .unwrap()
                        .contract
                        .response = None;
                }
                8 => bindings.namespace = "tools/../cli".into(),
                _ => {
                    let duplicate = bindings.outputs["command"].clone();
                    bindings.outputs.insert("*".into(), duplicate);
                }
            }
            assert!(
                validate_bindings(&bindings, "lab").is_err(),
                "mutation {change}"
            );
        }
        assert!(validate_bindings(&bindings(), "*").is_err());
    }

    #[test]
    fn key_parts_parse_hierarchical_sources_without_side_chunks() {
        let p = KeyParts::parse("reiny/v3/lab/ctrl/@out/state/RobotState").unwrap();
        assert_eq!(
            (p.domain, p.source, p.port, p.ty),
            ("lab", "ctrl", "state", "RobotState")
        );
        assert!(KeyParts::parse("reiny/lab/ctrl/RobotState").is_none());
        assert!(KeyParts::parse("reiny/lab/ctrl").is_none());
        assert!(KeyParts::parse("reiny/lab/ctrl/RobotState/@schema/hs.RobotState").is_none());
        assert!(KeyParts::parse("other/lab/ctrl/RobotState").is_none());
        let nested = KeyParts::parse("reiny/v3/lab/robot/control/@out/state/RobotState").unwrap();
        assert_eq!(
            (nested.domain, nested.source, nested.ty),
            ("lab", "robot/control", "RobotState")
        );
        assert!(
            KeyParts::parse("reiny/lab/robot/control/RobotState/@schema/hs.RobotState").is_none()
        );
    }

    #[test]
    fn key_parts_with_chunk() {
        let p = KeyParts::parse_with_chunk(
            "reiny/v3/lab/ctrl/@out/calibrate/Calib/@service",
            SERVICE_CHUNK,
        )
        .unwrap();
        assert_eq!((p.source, p.ty), ("ctrl", "Calib"));
        let input =
            KeyParts::parse_with_chunk("reiny/v3/lab/gui/@in/command/e2e.Sum/@sub", SUB_CHUNK)
                .unwrap();
        assert_eq!(
            (input.source, input.port, input.ty),
            ("gui", "command", "e2e.Sum")
        );
        assert!(
            KeyParts::parse_with_chunk("reiny/v3/lab/gui/@out/command/e2e.Sum/@sub", SUB_CHUNK)
                .is_none()
        );
        assert!(KeyParts::parse_with_chunk("reiny/lab/ctrl/Calib", SERVICE_CHUNK).is_none());
    }

    #[test]
    fn key_source_preserves_module_path() {
        assert_eq!(
            key_source("reiny/v3/lab/ctrl/@out/state/RobotState"),
            "ctrl"
        );
        assert_eq!(key_source("reiny/v3/lab/ctrl/@launch"), "ctrl");
        assert_eq!(key_source("reiny"), "");
        assert_eq!(
            key_source("reiny/v3/lab/robot/control/@launch"),
            "robot/control"
        );
        assert_eq!(
            key_source("reiny/v3/lab/robot/control/@out/calibrate/Calib/@service"),
            "robot/control"
        );
    }
}
