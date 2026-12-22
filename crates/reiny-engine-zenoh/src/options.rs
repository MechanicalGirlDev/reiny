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
pub struct ZenohOptions {
    /// Where the zenoh session configuration comes from.
    pub source: ZenohSource,
    /// The (key, json5) pairs applied with `Config::insert_json5` after `source` is assembled.
    /// The launcher's `--connect` / `--zenoh-mode` land here.
    pub overrides: Vec<(String, String)>,
}

impl Default for ZenohOptions {
    fn default() -> Self {
        Self {
            source: ZenohSource::Default,
            overrides: Vec::new(),
        }
    }
}

impl ZenohOptions {
    /// Set the configuration file, retaining the current source for an omitted one.
    pub fn use_zenoh_file(&mut self, path: Option<PathBuf>) {
        if let Some(path) = path {
            self.source = ZenohSource::File(path);
        }
    }

    /// Apply one JSON5 override after the source configuration is read.
    pub fn override_zenoh(&mut self, key: &str, json5: String) {
        self.overrides.push((key.to_owned(), json5));
    }

    /// The configuration: `source` with `overrides` layered on top. The path a launch takes just
    /// before opening a session, for tools that must join the same fabric.
    pub fn zenoh_config(&self) -> Result<zenoh::Config> {
        let mut config = self.source.to_config()?;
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
    fn take_arguments(&mut self, args: &mut Vec<String>) {
        let mut rest = Vec::new();
        let mut connect: Vec<String> = Vec::new();
        let mut incoming = std::mem::take(args).into_iter();
        while let Some(arg) = incoming.next() {
            match arg.as_str() {
                "--zenoh-config" => self.use_zenoh_file(incoming.next().map(PathBuf::from)),
                "--connect" => connect.extend(incoming.next()),
                "--zenoh-mode" => {
                    if let Some(mode) = incoming.next() {
                        self.override_zenoh("mode", format!("\"{mode}\""));
                    }
                }
                _ => rest.push(arg),
            }
        }
        *args = rest;
        if !connect.is_empty() {
            let list = connect
                .iter()
                .map(|e| format!("\"{e}\""))
                .collect::<Vec<_>>()
                .join(",");
            self.override_zenoh("connect/endpoints", format!("[{list}]"));
        }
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
        options.take_arguments(&mut args);
        (options, args)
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
        assert!(matches!(o.source, ZenohSource::File(p) if p == *Path::new("z.json5")));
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
}
