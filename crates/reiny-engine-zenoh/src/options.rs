//! The zenoh configuration of a launch and how engines are opened from it.

use std::path::PathBuf;
use std::sync::Arc;

use reiny_core::host_protocol::{FailureCode, TransportSettings};
use reiny_engine::{BoxFuture, ChildEngineConfig, Engine, EngineSource, Result};

use crate::Zenoh;

/// Where a zenoh session's configuration comes from.
///
/// reiny **does not wrap** zenoh's configuration schema. Wrapping it would create an obligation to
/// track zenoh's settings, which betrays the premise that thinness is the value.
pub enum ZenohSource {
    /// `zenoh::Config::default()` (as in 0.2).
    Default,
    /// `zenoh::Config::from_env()`.
    Env,
    /// `zenoh::Config::from_file()` (JSON5 / JSON / YAML).
    File(PathBuf),
    /// One the caller assembled.
    Config(Box<zenoh::Config>),
}

impl ZenohSource {
    fn to_config(&self) -> Result<zenoh::Config> {
        match self {
            Self::Default => Ok(zenoh::Config::default()),
            Self::Env => zenoh::Config::from_env().map_err(anyhow::Error::msg),
            Self::File(path) => zenoh::Config::from_file(path)
                .map_err(anyhow::Error::msg)
                .map_err(|e| e.context(format!("loading zenoh config {}", path.display()))),
            Self::Config(config) => Ok((**config).clone()),
        }
    }
}

/// A launch's zenoh options: a configuration source with overrides on top.
///
/// What the program sets here wins over the launcher's flags. A flag's override is applied before
/// the program's, and `--engine-config` or `--zenoh-config` fills `source` only while it is `None`.
#[derive(Default)]
pub struct ZenohOptions {
    /// Where the zenoh session configuration comes from. `None` leaves it to the launcher's
    /// `--engine-config` / `--zenoh-config` (one of the two), and means [`ZenohSource::Default`]
    /// without one.
    pub source: Option<ZenohSource>,
    /// The (key, json5) pairs applied with `Config::insert_json5` after `source` is assembled.
    /// The launcher's `--connect` / `--zenoh-mode` are put in front of the program's.
    pub overrides: Vec<(String, String)>,
}

impl ZenohOptions {
    /// Set the configuration file, retaining the current source for an omitted one.
    pub fn use_zenoh_file(&mut self, path: Option<PathBuf>) {
        if let Some(path) = path {
            self.source = Some(ZenohSource::File(path));
        }
    }

    /// Apply one JSON5 override after the source configuration is read.
    pub fn override_zenoh(&mut self, key: &str, json5: String) {
        self.overrides.push((key.to_owned(), json5));
    }

    /// The configuration: `source` with `overrides` layered on top. The path a launch takes just
    /// before opening a session, for tools that must join the same fabric.
    pub fn zenoh_config(&self) -> Result<zenoh::Config> {
        let source = self.source.as_ref().unwrap_or(&ZenohSource::Default);
        let mut config = source.to_config()?;
        for (key, value) in &self.overrides {
            config
                .insert_json5(key, value)
                .map_err(anyhow::Error::msg)
                .map_err(|e| e.context(format!("applying zenoh override {key}={value}")))?;
        }
        Ok(config)
    }
}

impl EngineSource for ZenohOptions {
    fn engine_id(&self) -> &'static str {
        "zenoh"
    }

    fn take_arguments(&mut self, args: &mut Vec<String>) -> Result<()> {
        let mut rest = Vec::new();
        let mut file = None;
        let mut engine_file = None;
        let mut flags = Vec::new();
        let mut connect: Vec<String> = Vec::new();
        let mut missing = Vec::new();
        let mut incoming = std::mem::take(args).into_iter().peekable();
        while let Some(arg) = incoming.next() {
            if !matches!(
                arg.as_str(),
                "--engine-config" | "--zenoh-config" | "--connect" | "--zenoh-mode"
            ) {
                rest.push(arg);
                continue;
            }
            let Some(value) = incoming.next_if(|value| !value.starts_with("--")) else {
                missing.push(format!("{arg} requires a value"));
                continue;
            };
            match arg.as_str() {
                "--engine-config" => engine_file = Some(PathBuf::from(value)),
                "--zenoh-config" => file = Some(PathBuf::from(value)),
                "--connect" => connect.push(value),
                // The enclosing check limits this arm to --zenoh-mode.
                _ => flags.push(("mode".to_string(), format!("\"{value}\""))),
            }
        }
        *args = rest;
        if file.is_some() && engine_file.is_some() {
            missing.push(
                "--engine-config and --zenoh-config name the same setting: give only one".into(),
            );
        }
        let file = engine_file.or(file);
        if self.source.is_none() {
            self.use_zenoh_file(file);
        }
        if !connect.is_empty() {
            let list = connect
                .iter()
                .map(|e| format!("\"{e}\""))
                .collect::<Vec<_>>()
                .join(",");
            flags.push(("connect/endpoints".to_string(), format!("[{list}]")));
        }
        // A later override wins, so flags go first and what the program set stays in force.
        flags.append(&mut self.overrides);
        self.overrides = flags;
        anyhow::ensure!(missing.is_empty(), "{}", missing.join("; "));
        Ok(())
    }

    fn open(&self) -> BoxFuture<'_, Result<Arc<dyn Engine>>> {
        Box::pin(async move {
            let engine: Arc<dyn Engine> = Arc::new(Zenoh::open(self.zenoh_config()?).await?);
            Ok(engine)
        })
    }

    fn child_config(&self) -> Result<Option<ChildEngineConfig>> {
        Ok(Some(ChildEngineConfig {
            flag: "--zenoh-config",
            file_name: "zenoh.json",
            contents: child_zenoh_config(self.zenoh_config()?)?,
        }))
    }

    fn open_hosted<'a>(
        &'a self,
        transport: &'a TransportSettings,
        host: &'a str,
    ) -> BoxFuture<'a, std::result::Result<Arc<dyn Engine>, FailureCode>> {
        Box::pin(crate::hosted::open(transport, host))
    }
}

/// A child connects to the same fabric but must never reuse the host's listening socket or id.
fn child_zenoh_config(mut config: zenoh::Config) -> Result<String> {
    let json = serde_json::to_value(&config)?;
    let mode = json
        .get("mode")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("peer");
    let endpoints = |section: &str| -> Vec<String> {
        let value = &json[section]["endpoints"];
        let selected = if value.is_object() {
            &value[mode]
        } else {
            value
        };
        selected
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .map(str::to_string)
            .collect()
    };
    let mut connect = endpoints("connect");
    for listener in endpoints("listen") {
        // Port zero is not an address peers can connect to; retain the configured discovery path.
        let address = listener.split(['?', '#']).next().unwrap_or(&listener);
        if address.ends_with(":0") {
            continue;
        }
        let listener = listener
            .replace("/0.0.0.0:", "/127.0.0.1:")
            .replace("/[::]:", "/[::1]:");
        if !connect.contains(&listener) {
            connect.push(listener);
        }
    }
    config
        .insert_json5("listen/endpoints", "[]")
        .map_err(anyhow::Error::msg)?;
    config
        .insert_json5("connect/endpoints", &serde_json::to_string(&connect)?)
        .map_err(anyhow::Error::msg)?;
    config
        .insert_json5("id", "null")
        .map_err(anyhow::Error::msg)?;
    Ok(serde_json::to_string(&config)?)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking
mod tests {
    use std::path::Path;

    use super::*;

    fn parse(args: &[&str]) -> (ZenohOptions, Vec<String>) {
        let mut options = ZenohOptions::default();
        let mut args = args.iter().map(|s| (*s).to_string()).collect();
        options.take_arguments(&mut args).expect("flags");
        (options, args)
    }

    #[test]
    fn engine_config_flag_selects_the_file_and_excludes_zenoh_config() {
        let (options, rest) = parse(&["--engine-config", "e.json5", "--app"]);
        assert!(matches!(&options.source, Some(ZenohSource::File(p)) if p == Path::new("e.json5")));
        assert_eq!(rest, ["--app"]);

        // Two names for one file: neither wins silently, whatever the order or the values.
        for args in [
            ["--engine-config", "a.json5", "--zenoh-config", "b.json5"],
            ["--zenoh-config", "a.json5", "--engine-config", "a.json5"],
        ] {
            let mut args = args.map(String::from).to_vec();
            let error = ZenohOptions::default()
                .take_arguments(&mut args)
                .expect_err("both flags");
            assert_eq!(
                error.to_string(),
                "--engine-config and --zenoh-config name the same setting: give only one"
            );
        }
        let error = ZenohOptions::default()
            .take_arguments(&mut vec!["--engine-config".into()])
            .expect_err("no value");
        assert_eq!(error.to_string(), "--engine-config requires a value");
    }

    #[test]
    fn connect_endpoints_become_one_json5_override() {
        let (o, _) = parse(&[
            "--connect",
            "tcp/1.2.3.4:7447",
            "--connect",
            "tcp/5.6.7.8:7447",
            "--zenoh-mode",
            "client",
        ]);
        assert_eq!(
            o.overrides,
            [
                ("mode".to_string(), "\"client\"".to_string()),
                (
                    "connect/endpoints".to_string(),
                    "[\"tcp/1.2.3.4:7447\",\"tcp/5.6.7.8:7447\"]".to_string()
                ),
            ]
        );
    }

    #[test]
    fn zenoh_config_flag_selects_file_source() {
        let (o, _) = parse(&["--zenoh-config", "z.json5"]);
        assert!(matches!(o.source, Some(ZenohSource::File(p)) if p == *Path::new("z.json5")));
    }

    /// Write a config that would join a robot's bus, for flags to point at.
    fn robot_file(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("reiny-{name}-{}.json5", std::process::id()));
        std::fs::write(
            &path,
            r#"{ mode: "peer", connect: { endpoints: ["tcp/192.0.2.1:7447"] },
                 scouting: { multicast: { enabled: true } } }"#,
        )
        .expect("config file");
        path
    }

    fn resolved(options: &ZenohOptions) -> serde_json::Value {
        serde_json::to_value(options.zenoh_config().expect("zenoh config")).expect("config JSON")
    }

    /// An editor isolates itself from every other bus in code; no launcher flag may undo that.
    #[test]
    fn program_overrides_win_over_flags() {
        let isolation = [
            ("mode", r#""router""#),
            ("listen/endpoints", r#"["tcp/127.0.0.1:45000"]"#),
            ("listen/exit_on_failure", "true"),
            ("listen/timeout_ms", "0"),
            ("connect/endpoints", "[]"),
            ("scouting/multicast/enabled", "false"),
        ];
        let mut options = ZenohOptions::default();
        for (key, value) in isolation {
            options.override_zenoh(key, value.to_string());
        }
        let file = robot_file("isolation");
        let mut args: Vec<String> = [
            "--connect",
            "tcp/192.0.2.2:7447",
            "--zenoh-mode",
            "client",
            "--zenoh-config",
            file.to_str().expect("UTF-8 path"),
        ]
        .map(String::from)
        .to_vec();
        options.take_arguments(&mut args).expect("flags");
        let config = resolved(&options);
        std::fs::remove_file(&file).expect("remove config file");
        for (key, value) in isolation {
            assert_eq!(
                config.pointer(&format!("/{key}")),
                Some(&serde_json::from_str(value).expect("expected JSON")),
                "{key}"
            );
        }
    }

    #[test]
    fn program_file_source_wins_over_the_config_flag() {
        let mut options = ZenohOptions::default();
        options.use_zenoh_file(Some(PathBuf::from("program.json5")));
        let mut args = ["--zenoh-config", "flag.json5"].map(String::from).to_vec();
        options.take_arguments(&mut args).expect("flags");
        assert_eq!(args, Vec::<String>::new());
        assert!(
            matches!(options.source, Some(ZenohSource::File(p)) if p == *Path::new("program.json5"))
        );
    }

    /// Choosing `Default` in code is a choice, not an unset source.
    #[test]
    fn explicit_default_source_wins_over_the_config_flag() {
        let file = robot_file("explicit-default");
        let mut options = ZenohOptions {
            source: Some(ZenohSource::Default),
            ..ZenohOptions::default()
        };
        let mut args = ["--zenoh-config", file.to_str().expect("UTF-8 path")]
            .map(String::from)
            .to_vec();
        options.take_arguments(&mut args).expect("flags");
        let config = resolved(&options);
        std::fs::remove_file(&file).expect("remove config file");
        assert_eq!(
            config["connect"]["endpoints"],
            resolved(&ZenohOptions::default())["connect"]["endpoints"]
        );
    }

    /// With nothing set in code every flag takes effect, and a repeated file flag keeps the last.
    #[test]
    fn flags_apply_when_the_program_set_nothing() {
        let file = robot_file("flags");
        let (options, _) = parse(&[
            "--zenoh-config",
            "missing.json5",
            "--zenoh-config",
            file.to_str().expect("UTF-8 path"),
            "--connect",
            "tcp/192.0.2.2:7447",
            "--zenoh-mode",
            "client",
        ]);
        let config = resolved(&options);
        std::fs::remove_file(&file).expect("remove config file");
        assert_eq!(config["mode"], "client");
        assert_eq!(
            config["connect"]["endpoints"],
            serde_json::json!(["tcp/192.0.2.2:7447"])
        );
        assert_eq!(config["scouting"]["multicast"]["enabled"], true);
    }

    /// A zenoh flag is consumed together with its value; the rest keeps its order.
    #[test]
    fn zenoh_args_never_leak_into_extra_args() {
        let (_, rest) = parse(&[
            "--port",
            "1",
            "--connect",
            "tcp/1.2.3.4:7447",
            "--zenoh-mode",
            "client",
            "--x",
        ]);
        assert_eq!(rest, ["--port", "1", "--x"]);
    }

    /// reiny's own flags fail closed without a value. These must too: a launch meant to be
    /// isolated would otherwise join the default (multicast scouting) fabric.
    #[test]
    fn a_transport_flag_without_a_value_is_an_error() {
        for flag in ["--zenoh-config", "--connect", "--zenoh-mode"] {
            for args in [vec![flag], vec![flag, "--other"]] {
                let mut args: Vec<String> = args.into_iter().map(String::from).collect();
                let kept: Vec<String> = args[1..].to_vec();
                let error = ZenohOptions::default()
                    .take_arguments(&mut args)
                    .err()
                    .map(|error| error.to_string());
                assert_eq!(error, Some(format!("{flag} requires a value")));
                assert_eq!(args, kept, "the next flag is left alone");
            }
        }
    }

    /// Only `--` starts a flag, as with reiny's own flags: a single `-` belongs to the value, and
    /// a value that cannot be used fails the open.
    #[test]
    fn a_value_that_starts_with_a_single_dash_is_a_value() {
        for value in ["-", "-dir/zenoh.json5"] {
            let (options, rest) = parse(&["--zenoh-config", value, "--connect", value]);
            assert_eq!(rest, Vec::<String>::new());
            assert!(matches!(&options.source, Some(ZenohSource::File(p)) if p == Path::new(value)));
            assert_eq!(options.overrides.len(), 1);
        }
    }

    #[test]
    fn every_missing_value_is_named() {
        let mut args = ["--connect", "--zenoh-mode"].map(String::from).to_vec();
        let error = ZenohOptions::default()
            .take_arguments(&mut args)
            .err()
            .map(|error| error.to_string());
        assert_eq!(
            error.as_deref(),
            Some("--connect requires a value; --zenoh-mode requires a value")
        );
    }
}
