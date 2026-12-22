use std::path::Path;

use super::startup::parse_config;
use super::*;

fn parse(args: &[&str]) -> RuntimeOptions {
    RuntimeOptions::from_arg_list("launch", args.iter().map(|s| (*s).to_string()))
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
    opts.engine = Some(Arc::new(crate::engine::Local::new()));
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

/// Transport flags are not reiny's: they reach the engine source through `extra_args`.
#[test]
fn transport_flags_are_left_for_the_engine_source() {
    let o = parse(&["--connect", "tcp/1.2.3.4:7447", "--name", "n"]);
    assert_eq!(o.id, "n");
    assert_eq!(o.extra_args, ["--connect", "tcp/1.2.3.4:7447"]);
}
