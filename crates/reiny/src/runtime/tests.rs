use std::path::Path;
use std::sync::Arc;

use reiny_core::host_protocol::{FailureCode, TransportSettings};

use super::startup::parse_config;
use super::*;
use crate::engine::{BoxFuture, Engine, EngineSource, Local};

/// The configuration [`FakeSource`] hands to owned children.
pub(crate) const CHILD_CONFIG: &str = "fake fabric";

/// An engine source over `Local` whose only flag is `--connect <value>`.
pub(crate) struct FakeSource;

impl EngineSource for FakeSource {
    fn engine_id(&self) -> &'static str {
        "local"
    }

    fn take_arguments(&mut self, args: &mut Vec<String>) -> crate::Result<()> {
        while let Some(at) = args.iter().position(|arg| arg == "--connect") {
            anyhow::ensure!(
                args.get(at + 1)
                    .is_some_and(|value| !value.starts_with("--")),
                "--connect requires a value"
            );
            args.drain(at..at + 2);
        }
        anyhow::ensure!(
            !args.iter().any(|arg| arg == "--fake-broken"),
            "--fake-broken is unusable"
        );
        Ok(())
    }

    fn open(&self) -> BoxFuture<'_, Result<Arc<dyn Engine>>> {
        Box::pin(async {
            let engine: Arc<dyn Engine> = Arc::new(Local::new());
            Ok(engine)
        })
    }

    fn child_config(&self) -> Result<Option<ChildEngineConfig>> {
        Ok(Some(ChildEngineConfig {
            flag: "--fake-config",
            file_name: "fake.conf",
            contents: CHILD_CONFIG.into(),
        }))
    }

    fn open_hosted<'a>(
        &'a self,
        _: &'a TransportSettings,
        _: &'a str,
    ) -> BoxFuture<'a, std::result::Result<Arc<dyn Engine>, FailureCode>> {
        Box::pin(async { Err(FailureCode::ContextOpen) })
    }
}

fn parse_with(engine: impl Into<EngineChoice>, args: &[&str]) -> RuntimeOptions {
    RuntimeOptions::from_arg_list("launch", engine, args.iter().map(|s| (*s).to_string()))
}

fn parse(args: &[&str]) -> RuntimeOptions {
    parse_with(Arc::new(Local::new()), args)
}

/// YAML is the default (any extension but `.toml` / `.json`), and every format lands in the
/// same table. A file in the wrong format is an error (not an empty table).
#[test]
fn config_format_follows_the_extension() {
    let yaml = parse_config(Path::new("c.yaml"), "reply: PONG!\ndelay_ms: 250\n").expect("yaml");
    assert_eq!(yaml["reply"].as_str(), Some("PONG!"));
    assert_eq!(yaml["delay_ms"].as_integer(), Some(250));
    let bare = parse_config(Path::new("pong.config"), "delay_ms: 250\n").expect("no ext");
    assert_eq!(bare["delay_ms"].as_integer(), Some(250));
    let json = parse_config(
        Path::new("c.JSON"),
        r#"{"reply": "PONG!", "delay_ms": 250}"#,
    )
    .expect("json");
    assert_eq!(json["reply"].as_str(), Some("PONG!"));
    assert_eq!(json["delay_ms"].as_integer(), Some(250));
    let toml = parse_config(Path::new("c.toml"), "delay_ms = 250\n").expect("toml");
    assert_eq!(toml["delay_ms"].as_integer(), Some(250));
    assert!(parse_config(Path::new("c.yml"), "delay_ms = 250\n").is_err());
    // A key written twice is not a silent choice of one value.
    for path in ["c.yaml", "c.json"] {
        let error = parse_config(Path::new(path), "{\"limit\": 1, \"limit\": 100}");
        assert!(format!("{error:?}").contains("limit"), "{path}: {error:?}");
    }
}

#[test]
fn known_flags_are_consumed() {
    let o = parse(&[
        "--name",
        "pong-2",
        "--domain",
        "lab",
        "--log-level",
        "debug",
        "--config",
        "g.toml",
    ]);
    assert_eq!(o.id, "pong-2");
    assert_eq!(o.domain, "lab");
    assert_eq!(o.log_level, Level::DEBUG);
    assert_eq!(o.config_path, Some(PathBuf::from("g.toml")));
    assert_eq!(o.extra_args, Vec::<String>::new());
}

#[test]
fn unknown_args_pass_through_in_order() {
    let o = parse(&["--port", "50051", "--name", "ctrl", "--fast"]);
    assert_eq!(o.id, "ctrl");
    assert_eq!(o.extra_args, ["--port", "50051", "--fast"]);
}

#[tokio::test]
async fn managed_flag_without_value_fails_before_engine_startup() {
    // Given a missing bindings value followed by another recognized argument.
    let mut opts = parse(&["--module-bindings", "--name", "deployment/module"]);
    opts.module_report_path = None;
    assert_eq!(opts.id, "deployment/module");

    // When startup resolves managed options, then it cannot become standalone.
    assert!(ModuleContext::open(opts).await.is_err());
}

#[test]
fn managed_binding_flag_is_consumed_without_flattening_namespace() {
    // Given the launcher's named-module arguments.
    let opts = parse(&[
        "--name",
        "deployment/nested/module",
        "--module-bindings",
        "/bindings.json",
    ]);

    // When options are parsed, then the full namespace and contract path survive verbatim.
    assert_eq!(opts.id, "deployment/nested/module");
    assert_eq!(
        opts.module_bindings_path,
        Some(PathBuf::from("/bindings.json"))
    );
    assert_eq!(opts.extra_args, Vec::<String>::new());
}

/// A source takes its flags when the options are built, so a hand-written `main` that reads
/// `extra_args` strictly never sees them. A built engine interprets none.
#[test]
fn transport_flags_go_to_the_engine_source_only() {
    let args = ["--connect", "tcp/1.2.3.4:7447", "--name", "n", "--app"];
    let sourced = parse_with(FakeSource, &args);
    assert_eq!(sourced.id, "n");
    assert_eq!(sourced.extra_args, ["--app"]);
    assert_eq!(
        parse(&args).extra_args,
        ["--connect", "tcp/1.2.3.4:7447", "--app"]
    );
}

/// Integers are i64: one that does not fit is an error naming file and key, never a
/// float that rounds it. Floats stay floats.
#[test]
fn config_integers_outside_i64_are_refused() {
    for (file, text, key) in [
        ("c.json", r#"{"limit": 9223372036854775808}"#, "limit"),
        ("c.json", r#"{"limit": 18446744073709551616}"#, "limit"),
        ("c.json", r#"{"limit": -9223372036854775809}"#, "limit"),
        (
            "c.json",
            r#"{"arm": {"gains": [1, 18446744073709551616]}}"#,
            "arm.gains[1]",
        ),
        ("c.yaml", "limit: 9223372036854775808\n", "limit"),
        ("c.yaml", "limit: -9223372036854775809\n", "limit"),
        ("c.toml", "limit = 18446744073709551616\n", "limit"),
    ] {
        let error = parse_config(Path::new(file), text).expect_err(text);
        let error = format!("{error:#}");
        assert!(
            error.contains(file) && error.contains(key),
            "{text}: {error}"
        );
    }
    let table = parse_config(
        Path::new("c.json"),
        r#"{"most": 9223372036854775807, "least": -9223372036854775808,
            "float": 18446744073709551616.0, "exponent": 1e30, "text": "18446744073709551616"}"#,
    )
    .expect("in range");
    assert_eq!(table["most"].as_integer(), Some(i64::MAX));
    assert_eq!(table["least"].as_integer(), Some(i64::MIN));
    assert!(table["float"].is_float() && table["exponent"].is_float());
    assert!(table["text"].is_str());
}

fn argument_error(args: &[&str]) -> String {
    parse(args)
        .validate_arguments()
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default()
}

/// `--log-level` without a value must not swallow the next flag: a launch would silently join
/// the default domain.
#[test]
fn log_level_without_a_value_is_an_error_and_leaves_the_next_flag_alone() {
    let args = ["--log-level", "--domain", "lab"];
    assert_eq!(parse(&args).domain, "lab");
    assert_eq!(argument_error(&args), "--log-level requires a value");
    assert_eq!(
        argument_error(&["--log-level"]),
        "--log-level requires a value"
    );
}

#[test]
fn an_unreadable_log_level_is_an_error() {
    assert_eq!(
        argument_error(&["--log-level", "loud"]),
        "invalid --log-level value 'loud'"
    );
    assert_eq!(argument_error(&["--log-level", "debug"]), "");
}

/// `off` was silently ignored before; it must neither fail the launch nor log at the default.
#[test]
fn log_level_off_turns_logging_off() {
    let off = parse(&["--log-level", "OFF"]);
    assert!(off.validate_arguments().is_ok());
    assert_eq!(off.max_level(), tracing::level_filters::LevelFilter::OFF);
    let later = parse(&["--log-level", "off", "--log-level", "debug"]);
    assert_eq!(
        later.max_level(),
        tracing::level_filters::LevelFilter::DEBUG
    );
}

#[test]
fn an_error_of_the_engine_source_fails_the_launch() {
    let options = parse_with(FakeSource, &["--fake-broken"]);
    assert_eq!(
        options
            .validate_arguments()
            .err()
            .map(|error| error.to_string()),
        Some("--fake-broken is unusable".to_owned())
    );
}

/// reiny takes its own flags out first; what stood behind one of them must not become the value
/// of the source's flag in front of it.
#[test]
fn a_flag_of_the_source_does_not_take_a_value_from_behind_a_flag_of_reiny() {
    let options = parse_with(FakeSource, &["--connect", "--domain", "lab", "input.txt"]);
    assert_eq!(options.domain, "lab");
    assert_eq!(
        options
            .validate_arguments()
            .err()
            .map(|error| error.to_string()),
        Some("--connect requires a value".to_owned())
    );
    let between = ["first", "--domain", "lab", "second"];
    assert_eq!(parse(&between).extra_args, ["first", "second"]);
    assert_eq!(
        parse_with(FakeSource, &between).extra_args,
        ["first", "second"]
    );
}

#[test]
fn flags_behind_a_double_dash_are_read() {
    let options = parse_with(
        FakeSource,
        &[
            "run",
            "--",
            "--domain",
            "lab",
            "--connect",
            "x",
            "--log-level",
            "debug",
        ],
    );
    assert!(options.validate_arguments().is_ok());
    assert_eq!(options.domain, "lab");
    assert_eq!(options.log_level, Level::DEBUG);
    assert_eq!(options.extra_args, ["run", "--"]);
    assert_eq!(
        argument_error(&["--", "--log-level", "x"]),
        "invalid --log-level value 'x'"
    );
}

/// A source of another engine that must never be opened.
struct Unopened;

#[allow(clippy::panic)] // tests may fail by panicking
impl EngineSource for Unopened {
    fn engine_id(&self) -> &'static str {
        "fake"
    }

    fn take_arguments(&mut self, _: &mut Vec<String>) -> crate::Result<()> {
        Ok(())
    }

    fn open(&self) -> BoxFuture<'_, Result<Arc<dyn Engine>>> {
        panic!("a mismatching launch opened its engine")
    }

    fn child_config(&self) -> Result<Option<ChildEngineConfig>> {
        panic!("a mismatching launch asked its engine for a child configuration")
    }

    fn open_hosted<'a>(
        &'a self,
        _: &'a TransportSettings,
        _: &'a str,
    ) -> BoxFuture<'a, std::result::Result<Arc<dyn Engine>, FailureCode>> {
        Box::pin(async { Err(FailureCode::ContextOpen) })
    }
}

async fn open_error(options: RuntimeOptions) -> String {
    match ModuleContext::open(options).await {
        Ok(_) => String::new(),
        Err(error) => error.to_string(),
    }
}

#[tokio::test]
async fn an_engine_mismatch_is_refused_before_the_engine_opens() {
    // No bindings either: the engine is compared before anything else is read.
    assert_eq!(
        open_error(parse_with(Unopened, &["--engine", "other"])).await,
        "engine mismatch: this binary was built with `fake`, the deployment configures `other`"
    );
    // A built engine is open already, but no port of it is.
    let built = open_error(parse(&["--engine", "other"])).await;
    assert!(
        built.contains("`local`") && built.contains("`other`"),
        "{built}"
    );
    // The launcher appends its flag behind a module's arguments, so the last one counts.
    let same = parse_with(FakeSource, &["--engine", "other", "--engine", "local"]);
    assert_eq!(same.extra_args, Vec::<String>::new());
    let error = open_error(same).await;
    assert!(error.contains("module bindings are required"), "{error}");
}

#[test]
fn engine_flags_without_a_taker_are_errors_only_under_engine() {
    assert_eq!(argument_error(&["--engine"]), "--engine requires a value");
    let flags = ["--engine", "local", "--engine-config", "/e"];
    let error = parse_with(FakeSource, &flags)
        .validate_arguments()
        .err()
        .map(|error| error.to_string());
    assert_eq!(
        error.as_deref(),
        Some("the engine `local` takes no --engine-config")
    );
    // Without --engine a launch behaves as before: the flag is the program's.
    let alone = parse_with(FakeSource, &flags[2..]);
    assert!(alone.validate_arguments().is_ok());
    assert_eq!(alone.extra_args, ["--engine-config", "/e"]);
}
